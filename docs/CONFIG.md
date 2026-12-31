<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# The configuration system: precedence, the typed knob table, coupled-set validation, the TOML format, and the named profiles

This is the normative configuration-system specification for IronBus, the
[#14](https://github.com/ELares/IronBus/issues/14) DESIGN deliverable. It freezes
the layered precedence model, enumerates every configuration knob with its type,
default, units, valid range and reload class, specifies the coupled-set
validation rules, justifies the TOML file format, and defines the three named
profiles with their exact values.

IronBus resolves its configuration from `serve` command-line flags, `IRONBUS_*`
environment variables, and a `--config <path>` TOML FILE, on the precedence
`flag > env > FILE > default` (the `data_dir` lifecycle and the env mapping are
specified in [CLI.md](CLI.md)). The TOML config FILE, the named PROFILES, the
strict typed-key + literal-grammar + coupled-set validation, and a reload of the file
in a running broker ([SIGHUP](#what-a-reload-does)) are all IMPLEMENTED (#87, #382, #380).
The remaining residual is the MUTATING wire
`CONFIG SET`/`SAVE` admin verbs, which need the #106 connection-scoped auth
(there is no unauthenticated remote config mutation surface). Each layer is tagged with the issue that owns it, and the
boundary between what ships and what is still specified is drawn explicitly
throughout, so this document never claims an unwired layer exists.

Every knob name, default, and validation rule below is cross-checked against the
real code: the `serve` flags and `DEFAULT_*`/`MIN_*` constants in
[`crates/ironbus-cli/src/main.rs`](../crates/ironbus-cli/src/main.rs), the
`EngineConfig` fields in
[`crates/ironbus-server/src/engine.rs`](../crates/ironbus-server/src/engine.rs),
and the nested `LogConfig` / `LeaseConfig` / `DeliveryConfig` in
[`crates/ironbus-storage/src/log.rs`](../crates/ironbus-storage/src/log.rs),
[`crates/ironbus-core/src/lease.rs`](../crates/ironbus-core/src/lease.rs), and
[`crates/ironbus-core/src/delivery.rs`](../crates/ironbus-core/src/delivery.rs).
Where a knob is named in the #14 design but is NOT a real field yet, it is
labelled **SPECIFIED-NOT-YET-A-FIELD** and points at its owning issue, so the
table never invents a field. The byte-level config-model reference is in
[CONTRACTS.md](CONTRACTS.md); the operator-facing manual-flag runbook is in
[CLI.md](CLI.md) and [EDGE_TUNING.md](EDGE_TUNING.md); this document is the
design-level specification that ties them together and adds the file, profile,
and reload layers #14 owns.

Throughout, MiB = 1024 * 1024 bytes, KiB = 1024 bytes, and a duration in `ms` is
milliseconds.

## Contents

1. [What is SPECIFICATION and what is an IMPLEMENTATION RESIDUAL](#1-what-is-specification-and-what-is-an-implementation-residual)
2. [The precedence model, with a worked multi-layer example](#2-the-precedence-model-with-a-worked-multi-layer-example)
3. [The full typed knob table](#3-the-full-typed-knob-table)
4. [Coupled-set validation rules](#4-coupled-set-validation-rules)
5. [The config-file format decision: TOML](#5-the-config-file-format-decision-toml)
6. [The three named profiles](#6-the-three-named-profiles)
7. [Implementation residuals and their owning issues](#7-implementation-residuals-and-their-owning-issues)

---

## 1. What is SPECIFICATION and what is an IMPLEMENTATION RESIDUAL

Read this first, because it frames every table below.

| Layer / feature | Status | Owner |
| --- | --- | --- |
| Compiled-in defaults (the `DEFAULT_*` constants) | SHIPPED | [CLI.md](CLI.md), `main.rs` |
| Environment-variable mapping (`IRONBUS_<FLAG>`) | SHIPPED (#89) | [CLI.md](CLI.md), `main.rs` |
| Command-line flags (`serve --...`) | SHIPPED | [CLI.md](CLI.md), `main.rs` |
| `flag > env > default` precedence between the shipped layers | SHIPPED (#89) | [CLI.md](CLI.md) |
| `data_dir` create-if-absent + probe-write + fatal-if-unwritable, single-broker lock | SHIPPED (#89) | [CLI.md](CLI.md) |
| The TOML config FILE and its parser (`serve --config <path>`) | SHIPPED (#382) | [#85](https://github.com/ELares/IronBus/issues/85), `config_file.rs` |
| The named PROFILES (`edge-tiny` / `balanced` / `throughput`), the `--profile` flag, and the materialized-config log | SHIPPED (#87) | [#87](https://github.com/ELares/IronBus/issues/87), `main.rs` |
| [A reload](#what-a-reload-does) of the file in a running broker (SIGHUP) | SHIPPED (#380) | [#380](https://github.com/ELares/IronBus/issues/380), `reload.rs` |
| The MUTATING wire admin `CONFIG SET`/`SAVE` verbs (need auth) | **SPECIFIED here, NOT implemented** | [#380](https://github.com/ELares/IronBus/issues/380) (needs auth) |
| Secrets in the configuration | NOT POSSIBLE: a setting only names the file that has the secret, so the log line with all settings has none | [SECRETS.md](SECRETS.md) |
| The typed key table, the literal grammar parser, and coupled-set validation | SHIPPED (#382) | [#86](https://github.com/ELares/IronBus/issues/86), `ironbus-core::config` |

The honest one-line summary: the same knob surface is reachable via flags, env
vars, AND a `--config` TOML FILE on the SHIPPED `flag > env > FILE > default`
precedence; the strict typed-key validation, the shared literal grammar, the
coupled-set validators, and [a reload](#what-a-reload-does) with SIGHUP are wired (#382, #380).
The remaining residual is the MUTATING
wire `CONFIG SET`/`SAVE` admin verbs, which need the #106 connection-scoped auth
(no unauthenticated remote config mutation). [CONTRACTS.md](CONTRACTS.md) records the same boundary from the
byte-model side (the TOML config FILE is IMPLEMENTED, #382, and the mutating
wire `CONFIG SET`/`SAVE` verbs are the deferred residual).

---

## 2. The precedence model, with a worked multi-layer example

### The layered precedence chain

The effective configuration is resolved into ONE immutable struct at startup, by
walking five layers from lowest precedence to highest. The highest layer that
SETS a given key wins; a layer that does not set a key leaves the lower layer's
value untouched. Resolving once at startup means there is no per-message config
lookup on the hot path (an Edge First requirement: the effective config is a
small `EngineConfig` read once, never re-consulted per produce).

```
lowest precedence
  1. compiled-in defaults      the DEFAULT_* constants in main.rs / engine.rs
  2. a named compiled-in profile   profile = "edge-tiny" | "balanced" | "throughput"
  3. the config file (TOML)        --config /etc/ironbus.toml, or IRONBUS_CONFIG_FILE
  4. environment variables         IRONBUS_<FLAG>=...
  5. command-line flags            serve --<flag> ...
highest precedence
```

The two layers in the middle:

- A **named profile** (layer 2) is applied FIRST, on top of the compiled-in
  defaults, then any explicit key OVERRIDES it. A profile is a coherent starting
  point, never a lock: it sets a coherent group of knobs in one move, and any
  file key, env var, or flag still overrides an individual member. This is the
  profile-then-override semantics #14 requires.
- The **config file** (layer 3) sits ABOVE the profile and defaults but BELOW
  env vars and flags, so an operator can ship a reviewed `/etc/ironbus.toml` and
  still override a single key for one run via an env var (the natural container /
  systemd injection point) or a flag (the natural ad-hoc point), without editing
  the file.

A sixth, runtime layer is named in the #14 design (a `CONFIG SET` admin path that
is the highest precedence of all, volatile and in-memory). It is part of the
hot-reload residual owned by [#88](https://github.com/ELares/IronBus/issues/88)
and is described in [section 4](#4-coupled-set-validation-rules) and
[section 7](#7-implementation-residuals-and-their-owning-issues); it is NOT a
shipped layer and is not part of the startup chain above.

### The worked multi-layer example: one knob set at three layers

Take the per-segment size cap, the real field
`LogConfig::max_segment_bytes` / flag `--max-segment-bytes`
(`DEFAULT_MAX_SEGMENT_BYTES` = `67108864`, 64 MiB). Suppose an operator runs an
edge gateway and sets this same knob at three layers:

| Layer | Value set | How |
| --- | --- | --- |
| 1. compiled-in default | `67108864` (64 MiB) | `DEFAULT_MAX_SEGMENT_BYTES` in `main.rs` |
| 2. profile | `8388608` (8 MiB) | `profile = "edge-tiny"` sets `storage.segment_size` |
| 3. config file | `33554432` (32 MiB) | `[storage] segment_size = "32MiB"` in `/etc/ironbus.toml` |
| 4. environment | (not set) | -- |
| 5. command-line flag | `16777216` (16 MiB) | `serve --max-segment-bytes 16777216` |

The resolution walks bottom-up: the default 64 MiB is overwritten by the
profile's 8 MiB, which is overwritten by the file's 32 MiB, which is overwritten
by the flag's 16 MiB. The env layer set nothing, so it is transparent.

**Effective value: `16777216` (16 MiB), from the command-line flag, the highest
layer that set the key.**

If the flag were removed, the file's 32 MiB would win; remove the file key too
and the profile's 8 MiB wins; remove the profile and the compiled-in 64 MiB
default is what `ironbus serve` with no arguments uses. This is the
zero-config-starts-on-`balanced` guarantee from the other direction: with no
profile, no file, no env var, and no flag, every knob takes its compiled-in
default, and that compiled-in default set IS the `balanced` profile (see
[section 6](#6-the-three-named-profiles)).

If a value is not allowed, the broker does not start, and the error names the setting, by
its flag, its environment variable, or its key in the file.

---

## 3. The full typed knob table

Every configuration knob, with its type, default, units, valid range, and a
HOT / COLD / COUPLED reload class. Every SHIPPED knob's name and default is the
real one, cited to its constant; a knob that is named in the #14 design but is
not a field yet is **SPECIFIED-NOT-YET-A-FIELD** with its owning issue.

The last column says what a change of the setting in the file needs:

- **COLD**: a restart.
- **HOT**: a reload. These are the limits for retention, `disk_full_policy` and `log_level`.
- **COUPLED**: its value has to fit the values of others ([section 4](#4-coupled-set-validation-rules)).

#### What a reload does

With SIGHUP (`systemctl reload ironbus`), a running broker finds out what its settings would be if it started
now: with the same flags and environment variables, and with the file as it is. If it would not start with them,
nothing changes, and it says why. Otherwise the HOT ones count at once. It names each of the others that has
changed in the file since the start, because that needs a restart, and those that do not count because a flag or
an environment variable sets the same thing
([#380](https://github.com/ELares/IronBus/issues/380)). Without a file, a reload does nothing. There are no
requests yet that change settings; they need the #106 auth.

#### Settings without a key

These settings of `serve` can only be flags or [environment variables](CLI.md#environment-variable-mapping-and-precedence-89):

- `--storage` and `--ephemeral-loss-ack`, `--insecure-plaintext-wire` and `--insecure-plaintext-peers`. Whoever
  looks at how the broker is started should see that it can lose all messages, or that others can read them on
  their way, and not only find that in the file.
- `--cluster-join`, which is for one start only. It has no variable either.
- `--config` and `--allow-unknown-config`, which are about the file itself.
- `--commit-gather-us` and `--append-shards`, which have no effect.

### Storage (`[storage]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `segment_size` | `--max-segment-bytes` / `IRONBUS_MAX_SEGMENT_BYTES` | u64 | `67108864` (64 MiB, `DEFAULT_MAX_SEGMENT_BYTES`) | bytes | `>= 4096` (`MIN_MAX_SEGMENT_BYTES`) | COLD (coupled with `segment_roll`) |
| `data_dir` | `--data-dir` / `IRONBUS_DATA_DIR` | path | required (no default) | path | a writable directory; created 0700 if absent, probe-write verified (#89) | COLD |
| `max_total_bytes` | `--max-total-bytes` / `IRONBUS_MAX_TOTAL_BYTES` | u64 | `0` = unlimited (`DEFAULT_MAX_TOTAL_BYTES`) | bytes | `0` (off) or any u64 | COLD |
| `min_free_bytes` | `--min-free-bytes` / `IRONBUS_MIN_FREE_BYTES` | u64 | a twentieth of the disk, at most 64 MiB ([below](#min_free_bytes-leaves-some-of-the-disk-free)) | bytes | `0` (off) or any u64 | COLD |
| `tindex_stride_records` | `--tindex-stride-records` / `IRONBUS_TINDEX_STRIDE_RECORDS` | u32 | `1024` (`DEFAULT_TINDEX_STRIDE_RECORDS`) | records | any u32; clamped up to `1` | COLD |
| `io_mode` | `--io-mode` / `IRONBUS_IO_MODE` | enum | `buffered` | -- | `buffered \| direct \| auto` | COLD |
| `damaged_segments` | `--damaged-segments` / `IRONBUS_DAMAGED_SEGMENTS` | enum | `refuse` (`DamagedSegments::default`) | -- | `refuse \| accept` ([RECOVERY.md](RECOVERY.md#36-damage-in-a-finished-segment-when-the-broker-starts-1133)) | COLD |
| `compact` | `--compact` / `IRONBUS_COMPACT` | bool | `false` | -- | `true` keeps only the last message of each key ([COMPACTION.md](COMPACTION.md)) | COLD |
| `mode` | `--storage-mode` / `IRONBUS_STORAGE_MODE` | enum | `per-stream` | -- | `per-stream \| shared-wal`; a data directory keeps its mode | COLD |
| `segment_roll` | SPECIFIED-NOT-YET-A-FIELD | duration | `0` = size-only (specified) | duration (`{ms,s,m,h,d}`) | `0` (off) or a positive duration | COLD (coupled with `segment_size`) |
| (no file key: flag/env ONLY) | `--storage` / `IRONBUS_STORAGE` | enum | `disk` (`DEFAULT_STORAGE`) | -- | `disk \| memory` (#443) | COLD (the backend is an open-time decision) |
| (no file key: flag/env ONLY) | `--ephemeral-loss-ack` / `IRONBUS_EPHEMERAL_LOSS_ACK` | bool | `false` | -- | `true` to permit `--storage memory` | COLD (coupled with the backend) |

The storage BACKEND selector and its ephemeral-loss consent (#443) are deliberately
flag/env ONLY, with no `[storage]` file key: the backend decides whether a data
directory exists at all, and a consent that waives durability should be visible in
the unit file or on the command line, not buried in a config file the unit merely
points at (the same reasoning that keeps the repeatable group flags command-line
only). Under `--storage memory` the `data_dir` row above INVERTS: the key (file,
env, or flag form) must be ABSENT and is refused at boot as a usage error, because
an in-memory broker keeps no on-disk state and a configured path would only LOOK
durable. `memory` also requires `max_total_bytes` above `0` (in RAM the byte cap is
the OOM guard, so `0` = unlimited is refused). There it is one limit for the messages
of all streams together, where it is one for each stream on a disk. What the other keys
do under the memory backend is in [CLI.md](CLI.md).

`segment_roll` is the co-equal TIME roll trigger flagged in the #139 coherence
pass: the merged storage design (#4/#5/WAL.md) has a 1h time-based segment roll
in addition to the size cap, but the locked `[storage]` table and the shipped
`serve` flags expose only `segment_size`. It is added to the locked section list
here (COLD, COUPLED with `segment_size`) so the time roll is representable; the
field and flag are the #4/#87 implementation residual.

#### A log at `max_total_bytes` needs something that makes room

Under the default `drop-new`, only retention does: set one of its [bounds](#retention-retention)
too, for example `max_retained_bytes` to the same value. It never deletes messages that a
consumer still needs. Without any, a full log refuses every message from then on, even if all
others have been read, and the broker warns about that at the start
([coupled set 5](#coupled-set-5-the-disk-full-byte-cap-vs-the-policy)).

Only finished segments can be deleted. With a cap, a segment therefore takes at most a quarter
of it (but at least 4096 bytes), even if `segment_size` is larger.

#### `min_free_bytes` leaves some of the disk free

A completely full disk is a problem for every program that uses it, and also for the broker,
which then cannot create a file for the position of a new consumer group. So a message is
refused with `at capacity` if less than `min_free_bytes` would stay free after it
([WAL.md](WAL.md#when-the-disk-itself-is-full)). Consumers go on, and the broker takes messages
again once there is more space. With `disk_full_policy = "drop-oldest"`, it makes room by
deleting the oldest messages, and refuses new ones only if that does not help.

Without a setting, a twentieth of the disk stays free, but at most 64 MiB. A larger value, for
example `"2GiB"`, leaves more to others. With `0`, messages can use the disk up to the end. The
rest of the broker may use the space that stays free: the positions of consumers, dead letters,
and what became of transactions. Compaction may use half of it.

The setting has no effect with `--storage memory`, and where the file system does not say how
large it is.

#### `max_total_bytes` is a RECORD-region cap, not a disk/RAM budget (#493)

`max_total_bytes` caps ONLY the framed **record region** — the sum, across every
segment, of `valid_end - SEGMENT_HEADER_LEN` (the same quantity recovery sums as
`durable_bytes` and retention reaps against). It deliberately does NOT count the
per-segment framing, the in-memory image, or a disk backend's preallocation, so the
**true resident footprint is always larger than the configured cap**. An operator
sizing a memory or disk budget MUST apply the multiplier below rather than assume
`bytes_resident == max_total_bytes`.

Why the cap basis stays the record region (and is not switched to a physical meter):
retention/reap decrement the record-region total in O(1), so it is the one basis a
reap can relieve. `ironbus_physical_bytes_written` is a write-AMPLIFICATION counter
that **never decreases on a reap**, so capping on it would tighten after every reap
and eventually wedge the writer; and the resident terms below are backend- and
config-specific (the production in-memory image is now 1x the record region after
#492; disk preallocation depends on `segment_size`), so no single basis can honestly
fold them in. The cap basis is therefore left untouched and the overhead is published
here.

Per-backend multiplier (record region → resident bytes):

| Term | Adds | Worst case (tiny records) |
| --- | --- | --- |
| Per-record framing | 44 B/record (36 B header + 8 B trailer) already INSIDE the record region | dominates at small payloads: a 1 B record frames to ~45 B → ~`1.85x` of payload |
| Per-segment header/footer | 64 B/segment + 32 B/sealed segment | small unless `segment_size` is tiny (many segments) |
| In-memory image (`--storage memory`) | **1x** the record region after #492: production `--storage memory` runs the single-`Vec` `EphemeralFile`/`EphemeralFs` backend (no `live`+`durable` copy); the historical **2x** in-RAM copy now exists ONLY in the `InMemoryFile` crash-recovery simulation | ~`1x` of the resident framed bytes (see RAM_BUDGET.md for what the boot RAM guard counts) |
| Per-segment index cache (memory + disk) | a few entries per segment | small |
| Disk preallocation (`--storage disk`) | the ACTIVE segment reserves as much again as the log has already, at least 64 KiB, up to a size of `segment_size` (default 64 MiB), or of a quarter of `max_total_bytes` if that is less | up to that much apparent disk use beyond the resident framed bytes |

**Honest live estimate.** The framed resident bytes (record region + every live
segment's header + every sealed segment's footer, reap-tracked) are exposed
programmatically by `Log::resident_bytes_estimate()`. It excludes the in-memory
image multiplier and disk preallocation on purpose (both are backend/config
specific — add them from the table above). Practical sizing:

- **Disk budget** ≈ `resident_bytes_estimate()` + the active segment's preallocation
  (up to `segment_size` or `max_total_bytes / 4`, whichever is less). To hold `max_total_bytes`
  of record bytes, provision at least that preallocation +
  `max_total_bytes + (segment_count × 96 B framing)`.
- **Memory budget** (`--storage memory`): the messages of all streams together take at most
  `max_total_bytes`, their framing and that of the segments included. The broker needs a
  twentieth of that more (at least 128 KiB, at most 64 MiB), and with compaction one segment.
  The other buffers come on top ([RAM_BUDGET.md](RAM_BUDGET.md)). `max_total_bytes` is REQUIRED
  above `0` for the memory backend precisely because it is the OOM guard.

### Durability (`[durability]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `level` | `--durability-level` / `IRONBUS_DURABILITY_LEVEL` | enum | `sync` (`DEFAULT_DURABILITY_LEVEL`) | -- | `sync \| interval \| async \| none` | COLD (coupled with the flush knobs and `async_loss_ack`) |
| `flush_interval_ms` | `--flush-interval-ms` / `IRONBUS_FLUSH_INTERVAL_MS` | u64 | `1000` (`DEFAULT_FLUSH_INTERVAL_MS`) | ms | `>= 0` (`0` disables the time trigger) | COLD (coupled with `durability_level`) |
| `flush_max_bytes` | `--flush-max-bytes` / `IRONBUS_FLUSH_MAX_BYTES` | size | `1048576` (1 MiB, `DEFAULT_FLUSH_MAX_BYTES`) | bytes | `>= 0` (`0` disables the byte trigger) | COLD (coupled with `durability_level`) |
| (no file key: flag/env ONLY) | `--commit-gather-us` / `IRONBUS_COMMIT_GATHER_US` | u64 | `200` (`DEFAULT_COMMIT_GATHER_US`) | us | `0..=1000000` | **DEPRECATED AND IGNORED** (#1040; was #454, #472). The durable sync tier now pipelines its fdatasync with a SELF-CLOCKING group commit (the in-flight barrier is the batching window), which strictly dominates the retired wall-clock gather. Still parsed and validated so existing configs keep booting; a non-default value logs a one-line startup deprecation. Config compatibility only — wire/format untouched. |
| `sync_max_dirty_bytes` | `--sync-max-dirty-bytes` / `IRONBUS_SYNC_MAX_DIRTY_BYTES` | size | `16777216` (16 MiB, `DEFAULT_SYNC_MAX_DIRTY_BYTES`) | bytes | `>= 0` (`0` disables the bound) | COLD (an actor-spawn snapshot) (#1040). The pipelined sync tier's dirty-byte admission bound: the most unsynced (appended-but-not-yet-fdatasync'd) record bytes the append actor admits before it THROTTLES a producer until the in-flight barrier completes (never a shed). The default stream and all other streams together have such a bound each. Bounds the recovery window and page-cache exposure under a slow disk. Enforced only where an ack waits on a covering fsync (durability `sync` on disk, #1026). |
| `async_loss_ack` | `--async-loss-ack` / `IRONBUS_ASYNC_LOSS_ACK` | bool | `false` | -- | `true` to enable `async` / `none` | COLD (coupled with `durability_level`) |

The durability `durability_level` enum is now IMPLEMENTED (#341, #379). The DEFAULT
is **`sync`** (ack-after-`fdatasync`, invariant I2, ZERO acked loss on a power cut):
an operator who changes nothing keeps the power-loss-safe broker. The relaxed
levels are STRICTLY OPT-IN: `interval` (ack on the page-cache write, bounded loss =
the smaller of `flush_interval_ms` and `flush_max_bytes`), `async` (ack on the
page-cache write, opportunistic fsync only, unbounded until the next sync), and
`none` (no periodic fsync, the largest window). The unbounded-loss levels
(`async`, `none`) REFUSE to boot without `async_loss_ack = true` (the explicit
data-loss acknowledgement, the none/async safety gate); an `interval` with BOTH
flush triggers at `0` is also refused (it would silently degrade to `async`). When
any relaxed level is active the broker logs a loud startup WARN that I2 is waived
and the worst-case loss, and surfaces the level + loss exposure on `/metrics`
(`ironbus_durability_level_info`, `ironbus_durability_power_loss_unsafe`,
`ironbus_durability_unsynced_bytes`). [DURABILITY.md](DURABILITY.md) is the
authority for the per-level ack and loss contract; this document specs the keys.

There is no setting for the group commit. While the disk syncs some messages, the next ones gather by
themselves, and each of them is only confirmed after the sync that covers it ([DURABILITY.md](DURABILITY.md)).

### Backpressure controls (`[backpressure]`, #68 / #69)

These knobs are now IMPLEMENTED (#336). Every one DEFAULTS to its disabling value,
so a broker that changes nothing behaves EXACTLY as today (the byte-cap drop-new /
drop-oldest overflow policy and the per-consumer credit window are the only
backpressure). They are the load-based complement to the byte cap; see
[BACKPRESSURE.md](BACKPRESSURE.md) for the control laws and the proofs-of-intent.

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `codel_target_ms` | `--codel-target-ms` / `IRONBUS_CODEL_TARGET_MS` | u64 | `0` = off (`DEFAULT_CODEL_TARGET_MS`) | ms | `0` (off) or CLAMPED to `[1, 1000]` | COLD |
| `codel_interval_ms` | `--codel-interval-ms` / `IRONBUS_CODEL_INTERVAL_MS` | u64 | `100` (`DEFAULT_CODEL_INTERVAL_MS`) | ms | CLAMPED to `[20, 10000]` | COLD |
| `retry_budget_ratio_per_million` | `--retry-budget-ratio-ppm` / `IRONBUS_RETRY_BUDGET_RATIO_PPM` | u64 | `0` = off | ppm | `0` (off) or `<= 1000000` | COLD |
| `retry_budget_window_ms` | `--retry-budget-window-ms` / `IRONBUS_RETRY_BUDGET_WINDOW_MS` | u64 | `60000` (60 s) | ms | `> 0` | COLD |
| `fire_and_forget_msg_rate` | `--fire-and-forget-msg-rate` / `IRONBUS_FIRE_AND_FORGET_MSG_RATE` | u64 | `0` = off | msg/s | `0` (off) or any u64 | COLD |
| `fire_and_forget_byte_rate` | `--fire-and-forget-byte-rate` / `IRONBUS_FIRE_AND_FORGET_BYTE_RATE` | u64 | `0` = off | bytes/s | `0` (off) or any u64 | COLD |
| `fire_and_forget_refill_ms` | `--fire-and-forget-refill-ms` / `IRONBUS_FIRE_AND_FORGET_REFILL_MS` | u64 | `100` | ms | `> 0` | COLD |
| `egress_limit` | `--egress-limit` / `IRONBUS_EGRESS_LIMIT` | u32 | `0` = off (`DEFAULT_EGRESS_LIMIT`) | messages | between 4 and 128 if it is on | COLD |
| `wal_fsync_headroom_bytes` | `--wal-fsync-headroom-bytes` / `IRONBUS_WAL_FSYNC_HEADROOM_BYTES` | u64 | `0` = OFF (`DEFAULT_WAL_FSYNC_HEADROOM_BYTES`) | bytes | `0` (unbounded) or any byte count | COLD |

A CoDel value outside its clamp is SILENTLY CLAMPED to the nearest bound (never a
startup error), per the "no per-device tuning" and "cannot refuse to start over a
CoDel value" criteria (#14). The CoDel TARGET and INTERVAL ship at the RFC 8289
recommended 5 ms / 100 ms when enabled, but CoDel is OFF by default (`target = 0`),
so an operator opts in. A CoDel shed rejects a NEW produce with a typed "shed under
load" signal and NEVER drops an already-accepted record (I2 holds). The retry
budget and the fire-and-forget bucket are accounting / admission controls that are
off by default, and so is the egress limit. Each control is observable on `/metrics`
(`ironbus_codel_shed_total`, `ironbus_codel_backstop_shed_total`,
`ironbus_codel_interval_resets_total`, `ironbus_retry_shed_total`,
`ironbus_fire_and_forget_shed_total`, `ironbus_egress_shed_total`, and the gauges
`ironbus_codel_sojourn_estimate_ms`, `ironbus_retry_ratio`, `ironbus_egress_limit`).
The fsync-headroom admission credit (`wal_fsync_headroom_bytes`, #378) bounds the
un-fsynced write backlog: under `sync` it throttles the group-commit backlog (a RAM
guard, never loses), under a relaxed durability level it caps the loss window in bytes
by shedding new produces. Off by default; observable as
`ironbus_wal_fsync_headroom_shed_total` and `ironbus_wal_fsync_headroom_bytes`.

> Wire-signal residual (#11): the machine-actionable `retry_after_ms` / `shed`
> fields on the rejection frame are owned by the frozen-protocol extension (#11) and
> are NOT in the protocol yet. Until #11 lands, a CoDel / retry shed rides the
> existing bare `Err` frame (a distinct, self-announcing message), exactly as
> BACKPRESSURE.md specifies; the structured hint is the part that waits on #11.

### Retention (`[retention]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `max_retained_bytes` | `--max-retained-bytes` / `IRONBUS_MAX_RETAINED_BYTES` | u64 | `0` = off (`DEFAULT_MAX_RETAINED_BYTES`) | bytes | `0` (off) or any u64 | HOT |
| `max_age_ms` | `--max-age-ms` / `IRONBUS_MAX_AGE_MS` | u64 | `0` = off (`DEFAULT_MAX_AGE_MS`) | ms | `0` (off) or any u64 | HOT |
| `max_messages` | `--max-messages` / `IRONBUS_MAX_MESSAGES` | u64 | `0` = off (`DEFAULT_MAX_MESSAGES`) | messages | `0` (off) or any u64 | HOT |

The three retention bounds COMPOSE: a sealed segment is reaped if ANY enabled
bound trips, and retention NEVER deletes a segment a consumer still needs (it
protects below the minimum committed offset across every group). All three
default to `0` (off), so an unconfigured broker is unbounded by retention and
bounded only by the free space of the disk. What happens at that limit, or at
`max_total_bytes`, is up to `disk_full_policy`.

### Backpressure / flow control (`[backpressure]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `disk_full_policy` | `--disk-full-policy` / `IRONBUS_DISK_FULL_POLICY` | enum | `drop-new` (`DEFAULT_DISK_FULL_POLICY`) | -- | `drop-new \| drop-oldest` | HOT |
| `consumer_credit` | `--consumer-credit` / `IRONBUS_CONSUMER_CREDIT` | u32 | `2048` (`DEFAULT_CONSUMER_CREDIT`, the auto-tune CEILING) | messages | `>= 1` (`0` floored to 1 at open; the count window auto-tunes from a 64 floor toward this ceiling, RAM-bounded by `consumer_credit_bytes`; `<= 64` pins the historical fixed window) | COLD |
| `consumer_credit_bytes` | `--consumer-credit-bytes` / `IRONBUS_CONSUMER_CREDIT_BYTES` | u64 | `8388608` (8 MiB, `DEFAULT_CONSUMER_CREDIT_BYTES`) | bytes | `0` = unlimited or any u64 | COLD |
| `max_in_flight` | `--max-in-flight` / `IRONBUS_MAX_IN_FLIGHT` | u32 | `1024` (`DEFAULT_MAX_IN_FLIGHT`) | messages | `>= 1` (`0` rejected: `ZeroMaxInFlight`) | COLD |
| `max_connections` | `--max-connections` / `IRONBUS_MAX_CONNECTIONS` | usize | `256` (`DEFAULT_MAX_CONNECTIONS`) | count | `>= 1` | COLD |
| `max_groups` | `--max-groups` / `IRONBUS_MAX_GROUPS` | usize | `1024` (`DEFAULT_MAX_GROUPS`) | count | `0` = unlimited or any usize | COLD |
| `max_streams` | `--max-streams` / `IRONBUS_MAX_STREAMS` | usize | `1024` (`DEFAULT_MAX_STREAMS`) | count | `0` = unlimited or any usize | COLD |
| `max_open_streams` | `--max-open-streams` / `IRONBUS_MAX_OPEN_STREAMS` | usize | `1024` (`DEFAULT_MAX_OPEN_STREAMS`) | count | `0` = as many as there are files for, or any usize ([Open files](#open-files)) | COLD |
| `group_idle_evict_ms` | `--group-idle-evict-ms` / `IRONBUS_GROUP_IDLE_EVICT_MS` | u64 | `0` = disabled (`DEFAULT_GROUP_IDLE_EVICT_MS`) | ms | `0` (off) or any u64 | COLD |
| `group_expiry_ms` | `--group-expiry-ms` / `IRONBUS_GROUP_EXPIRY_MS` | u64 | `0` = never | ms | `0` (never), or at least `300000` (5 min), `visibility_timeout_ms` and `consume_longpoll_ms` | COLD. A group that nobody has used for so long is removed, also from the disk ([USAGE.md](USAGE.md#groups-that-nobody-uses-any-more)) |
| `ram_ceiling_bytes` | `--ram-ceiling-bytes` / `IRONBUS_RAM_CEILING_BYTES` | u64 | `0` = unset (`DEFAULT_RAM_CEILING_BYTES`; `edge-tiny` sets `67108864` = 64 MiB) | bytes | `0` (off) or `>=` the worst-case bounded-buffer footprint | COLD |

`disk_full_policy` says what happens to a message for which there is no room, because
its stream is at `max_total_bytes` or the disk is full. `drop-new` refuses it.
`drop-oldest` deletes the oldest messages of the same stream or partition, a segment at a time,
whether or not they have been read. With `--storage-mode shared-wal`, those are the oldest of all
named streams. A consumer that still needed them is told how many it has missed. When a
transaction is prepared on a full disk, its message counts like one that is published to its
stream. If this has partitions, the largest one makes room.

`max_streams` limits how many named streams there can be; each partition or priority lane
counts as one. `max_open_streams` limits how many streams without partitions are open at the
same time. When another one is needed, the stream that was not used for the longest time is
closed, and it is opened again when somebody uses it. Its consumers do not notice that. Retention
does not delete anything from a stream while it is closed.

#### Open files

A process can only have a certain number of files open. The broker needs one for each connection,
one for each open stream, and one for each partition or priority lane, which always stay open. For
each of these, it is one more if there are dead letters. After a finished segment was read, it stays
open for a while as well, because it will most likely be read again.

At the start, the broker raises its limit as far as the system allows (`ulimit -Hn` shows how far
that is), and shares the files out:

- A quarter is for finished segments.
- `max_connections` are for connections, and 64 for everything else. For each stream that the
  broker [copies itself](LINKS.md#a-broker-that-runs-its-links), it is two more.
- The rest is for open streams, three files for each. This is at least another quarter.

If that is not enough for `max_connections` or `--max-open-streams`, the broker says so on standard
error (`WARN: open files: ...`), and fewer streams stay open. A connection for which there is no
file waits until another one ends, but macOS closes it. The declaration of a stream whose partitions
need too many files is refused.

The packaged systemd unit sets the limit to 524288. Elsewhere, set `LimitNOFILE=` in the unit, or
`ulimit -n` in the shell that starts the broker, or `--ulimit nofile=` for a container.

Besides `disk_full_policy` and the two credits for each consumer, there are the controls
in the table above, which are off by default ([BACKPRESSURE.md](BACKPRESSURE.md)). The
`block` overflow policy from the #14 draft is opt-in-only per the README and is
deliberately NOT a shipped value; only `drop-new` and `drop-oldest` ship (the
`DiskFullPolicy` enum is `#[non_exhaustive]` so a later `block` is additive).

### Delivery and leases (`[delivery]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `max_deliver` | `--max-deliver` / `IRONBUS_MAX_DELIVER` | u32 | `5` (`DEFAULT_MAX_DELIVER`) | attempts | `>= 1` and `< u32::MAX`; `0`/`u32::MAX` (unlimited) only with the opt-in | COLD |
| `allow_unlimited_deliver` | `--allow-unlimited-deliver` / `IRONBUS_ALLOW_UNLIMITED_DELIVER` | bool | `false` | -- | `true`/`1` or `false`/`0` | COLD (coupled with `max_deliver`) |
| `backoff_ms` | `--backoff-ms` / `IRONBUS_BACKOFF_MS` | list[u64] | `100,500,2000,10000,30000` (`DEFAULT_NACK_BACKOFF_NANOS`) | ms list | non-empty list of u64; a single `0` disables backoff | COLD |
| `visibility_timeout_ms` | `--visibility-timeout-ms` / `IRONBUS_VISIBILITY_TIMEOUT_MS` | u64 | `30000` (30 s, `DEFAULT_VISIBILITY_MS`) | ms | `>= 1` | COLD |
| `checkpoint_interval` | `--checkpoint-interval` / `IRONBUS_CHECKPOINT_INTERVAL` | u64 | `1024` (`DEFAULT_CHECKPOINT_INTERVAL`) | messages | any u64 (`0` treated as 1) | COLD |
| `consume_longpoll_ms` | `--consume-longpoll-ms` / `IRONBUS_CONSUME_LONGPOLL_MS` | duration | `0` = off (`DEFAULT_CONSUME_LONGPOLL_MS`) | ms | `0` (off) or any u64 | COLD (#1098) |
| `default_message_ttl_ms` | `--default-message-ttl-ms` / `IRONBUS_DEFAULT_MESSAGE_TTL_MS` | duration | `0` = off | ms | `>= 0` (with `0`, only messages that have a TTL of their own expire) | COLD (#549/#710). How long a message can wait, on every kind of stream. Once `producer timestamp + ttl` has passed (wall clock), no work group gets the message any more. Each group is moved past it, and it is deleted with its segment. A message can have a TTL of its own (the `TTL1` prefix of its headers); the shorter one counts. A streaming consumer still gets expired messages. |
| `max_delay_ms` | `--max-delay-ms` / `IRONBUS_MAX_DELAY_MS` | duration | `259200000` (3 days, `DEFAULT_MAX_DELAY_MS`) | ms | `>= 0` (`0` = unbounded) | COLD (#555). The maximum accepted per-message delivery DELAY: a publish whose `DLY1` headers-prefix delay request exceeds it is rejected fail-closed (`ERR_DELAY_TOO_LONG`), never silently clamped — an un-due record pins its group cursors and thereby the retention reap floor, so an unbounded schedule pins retention. The broker resolves an accepted request against ITS wall clock at append into a stored absolute `DUE1` due-instant (clock-skew-safe); release order among due records is log sequence (FIFO-with-delays). |
| `dead_letter_exchange` | `--dead-letter-exchange` / `IRONBUS_DEAD_LETTER_EXCHANGE` | string (comma list) | empty = none | subdir names | 1..=16 unique names of `[A-Za-z0-9._-]`, at most 64 characters (not `.`/`..`; not a name that the broker uses itself: `streams`, `pstreams`, `prstreams`, `shared-wal`, `quarantine`, `orphans`, `dicts`, `txn`, `metaraft`, `replicas`, `geo`, `leaf`, `leaf-hub`, `federation`, `LOCK`, `.ironbus-write-probe`, `cold-manifest.damaged`, or one that ends in `.ckpt`, `.log`, `.meta` or `.tindex`; upper and lower case count as the same); `dlq` addresses the classic sink | COLD (#551/#710). The dead-letter EXCHANGE: every dead message (max-deliver, TTL-expired with the flag below, `Term` reject) fans out to EVERY listed target, reason-tagged. Empty keeps the fixed `dlq/` sink byte-identical. Named streams route through the same list under `streams/<hex>/`. |
| `dead_letter_expired` | `--dead-letter-expired` / `IRONBUS_DEAD_LETTER_EXPIRED` | bool | `false` | -- | `true`/`false` | COLD (#549/#551/#710). Routes a TTL-expired message to the exchange (reason `ttl-expired`) instead of silent reclamation. Inert without `dead_letter_exchange` (draws a coupled-set warning). |
| `key_shared_groups` | `--key-shared-group` / `IRONBUS_KEY_SHARED_GROUP` | list | none | -- | the names of the groups in which messages with the same key go to the same consumer | COLD |
| `broadcast_groups` | `--broadcast-group` / `IRONBUS_BROADCAST_GROUP` | list | none | -- | the names of the groups with only one consumer, which confirms everything up to a message at once ([CLI.md](CLI.md#cumulative-ack-online-any-platform)) | COLD |
| `dedup_max_ids` | `--dedup-max-ids` / `IRONBUS_DEDUP_MAX_IDS` | usize | `100000` (`edge-tiny`: `256`) | message ids | any | COLD (#33). How many message ids of a producer the broker remembers. It does not store a message with one of them again. |
| `dedup_window_ms` | `--dedup-window-ms` / `IRONBUS_DEDUP_WINDOW_MS` | duration | `120000` (2 min) | ms | any | COLD (#33). For how long it remembers them. |
| `dedup_max_producers` | `--dedup-max-producers` / `IRONBUS_DEDUP_MAX_PRODUCERS` | usize | `4096` (`edge-tiny`: `64`) | producers | any | COLD (#33). How many producers it remembers for each stream, and four times as many for all streams together. |
| `max_prepared` | `--max-prepared` / `IRONBUS_MAX_PREPARED` | usize | `65536` (`edge-tiny`: `2`) | transactions | any (`0` treated as 1) | COLD (#640). How many transactions can be open at the same time. A `TxnPrepare` beyond that is refused with `ERR_TXN`. The broker also remembers what became of as many others, but of at least 1,024 and at most 65,536. So a producer that repeats a request gets the same answer. |
| `max_prepared_bytes` | `--max-prepared-bytes` / `IRONBUS_MAX_PREPARED_BYTES` | u64 | `0` = off | bytes | any | COLD (#958). How much memory the messages of open transactions can take. A `TxnPrepare` beyond that is refused with `ERR_TXN`. |
| `txn_timeout_ms` | `--txn-timeout-ms` / `IRONBUS_TXN_TIMEOUT_MS` | duration | `900000` (15 min, `DEFAULT_TXN_TIMEOUT_MS`) | ms | any (`0` = never) | COLD (#640). A transaction that nobody ends in this time is rolled back ([RECOVERY.md section 9.4](RECOVERY.md)). It must be longer than what the slowest producer needs between `prepare` and `commit`. |

With `consume_longpoll_ms`, a consumer that asks for messages when there are none has to wait so
long for its answer. If there is one before that, because somebody has published it, because it is
due, or because another consumer has not finished it, the consumer gets it at once. This is for
requests that do not say themselves how long they wait, as `fetch_batch` can in the clients: the
broker waits up to 30 s for those, also if this setting is `0`. A streaming consumer only waits if it
says how long (`StreamConsumerConfig::wait`), with the same limit. A consumer that
holds messages has its answer while there is still time to confirm them, because it cannot do that
while it waits. Choose less than the time after which its client gives up. That is 30 s by default
in the synchronous Rust client.

The lease HARD cap is not an independent knob: it is derived as
`max(DEFAULT_HARD_CAP_MS = 300000, visibility_timeout_ms)`
(`LeaseConfig::from_millis(visibility_ms, visibility_ms.max(DEFAULT_HARD_CAP_MS))`
in `main.rs`), so it is never below one redelivery window. The repeatable
`--key-shared-group` and `--broadcast-group` are command-line ONLY (a list with a
per-group meaning does not flatten to one scalar env var), as CLI.md states.

### Network (`[network]`, `[network.tls]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `listen` | `--addr` / `IRONBUS_ADDR` | host:port | `127.0.0.1:7777` (`DEFAULT_ADDR`) | -- | a bindable `host:port` | COLD |
| `health_addr` | `--health-addr` / `IRONBUS_HEALTH_ADDR` | host:port | off (not set) | -- | a `host:port`; non-loopback requires `health_allow_public` (#95) | COLD |
| `health_allow_public` | `--health-allow-public` / `IRONBUS_HEALTH_ALLOW_PUBLIC` | bool | `false` (off) | -- | `true`/`1` or `false`/`0` | COLD |
| `health_liveness_window_ms` | `--health-liveness-window-ms` / `IRONBUS_HEALTH_LIVENESS_WINDOW_MS` | u64 | `10000` (10 s) | ms | `0` = disabled, else any positive window | COLD |
| `actor_watchdog_bound_ms` | `--actor-watchdog-bound-ms` / `IRONBUS_ACTOR_WATCHDOG_BOUND_MS` | duration | `30000` (30 s) | ms | `0` = off, else any time; if one step of the broker's work takes longer, `/healthz` and `/readyz` fail | COLD |
| `enable_admin` | `--enable-admin` / `IRONBUS_ENABLE_ADMIN` | bool | `false` (off) | -- | `true`/`1` or `false`/`0` | COLD |
| `drain_timeout_ms` | `--drain-timeout-ms` / `IRONBUS_DRAIN_TIMEOUT_MS` | duration | `30000` (30 s) | ms | `0` = no limit; how long a broker that was told to stop has for that | COLD |
| `no_zero_copy_sendfile` | `--no-zero-copy-sendfile` / `IRONBUS_NO_ZERO_COPY_SENDFILE` | bool | `false` | -- | `true` if streaming consumers should not get messages directly from the file | COLD |
| `min_splice_bytes` | `--min-splice-bytes` / `IRONBUS_MIN_SPLICE_BYTES` | u64 | `65536` (64 KiB) | bytes | from how many bytes on they do | COLD |

An address that others can reach needs a login and encryption, or the broker does not start
([TRANSPORT.md](TRANSPORT.md#2-the-bind-invariant)). `health_addr` has neither, so for such an address it needs
`health_allow_public`. `enable_admin` turns on the read-only `/admin` endpoint. There are no requests yet that
change the configuration (#88).

The certificate of the broker is in the section `[network.tls]` ([TRANSPORT.md](TRANSPORT.md#1-tls-13-transport)).
Only builds with the feature `tls` can use it, and any other one refuses to start with these keys.

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `cert_file` | `--tls-cert` / `IRONBUS_TLS_CERT` | path | none (no encryption) | -- | a file with the certificate (PEM); needed with `key_file` | COLD |
| `key_file` | `--tls-key` / `IRONBUS_TLS_KEY` | path | none | -- | a file with its private key (PEM), that only its owner has access to | COLD |
| `client_ca_file` | `--tls-client-ca` / `IRONBUS_TLS_CLIENT_CA` | path | none | -- | a file with certificates; then only clients with a certificate from one of these can connect | COLD |

### Who can connect (`[auth]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `config_file` | `--auth-config` / `IRONBUS_AUTH_CONFIG` | path | none (nobody has to log in) | -- | the file with the users and what each of them may do ([AUTHENTICATION.md](AUTHENTICATION.md#the-identity-table)) | COLD |
| `max_preauth_connections` | `--max-preauth-connections` / `IRONBUS_MAX_PREAUTH_CONNECTIONS` | usize | `128` | connections | `0` = no limit | COLD |
| `preauth_rate_per_ip` | `--preauth-rate-per-ip` / `IRONBUS_PREAUTH_RATE_PER_IP` | u32 | `10` | connections/s | `0` = no limit | COLD |
| `failure_lockout` | `--auth-failure-lockout` / `IRONBUS_AUTH_FAILURE_LOCKOUT` | u32 | `5` | failed logins | `0` = never | COLD |
| `audit_log` | `--audit-log` / `IRONBUS_AUDIT_LOG` | string | none | -- | `stderr`, or `@` and the path of a file: who has logged in, who could not, and who was not allowed to do something ([SECRETS.md](SECRETS.md)) | COLD |

Passwords and tokens never stand in this file, only in the one that `config_file` names, and there only as hashes.
The three limits are for clients that have not logged in yet, and only count for an address that others can reach
([TRANSPORT.md](TRANSPORT.md#3-pre-authentication-dos-defenses)).

### At-rest encryption (`[encryption]`)

Encrypts the messages on the disk (#780). [AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md) says how to switch it on, and what
does not work with it yet. Only builds with the feature `encryption` can do it, and any other one refuses to start with these
keys.

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `key_file` | `--encryption-key-file` / `IRONBUS_ENCRYPTION_KEY_FILE` | path | none (no encryption) | -- | a file of exactly 32 bytes that only its owner has access to | COLD |
| `key_id` | `--encryption-key-id` / `IRONBUS_ENCRYPTION_KEY_ID` | u64 | none | -- | any number above 0 that stands for this key; needed with `key_file` | COLD |

### Compression (`[compression]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `codec` | `--compression` / `IRONBUS_COMPRESSION` | enum | `lz4` (`DEFAULT_COMPRESSION`) | -- | `none \| lz4`: how the broker compresses new messages | COLD |

### Observability (`[observability]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `log_level` | `--log-level` / `IRONBUS_LOG_LEVEL` | enum | `info` | -- | `off \| error \| warn \| info \| debug \| trace` | HOT |
| `enable_otlp_export` | `--enable-otlp-export` / `IRONBUS_ENABLE_OTLP_EXPORT` | bool | `false` | -- | `true` sends OpenTelemetry spans; only builds with the feature `otlp` do that, others only warn | COLD |
| `otlp_endpoint` | `--otlp-endpoint` / `IRONBUS_OTLP_ENDPOINT` | URL | `http://127.0.0.1:4317` | -- | where they go | COLD |
| `otlp_sample_ratio` | `--otlp-sample-ratio` / `IRONBUS_OTLP_SAMPLE_RATIO` | number | `1` (all) | -- | from 0 to 1: for how many messages, if they are not part of a trace of their producer | COLD |

A reload of a file that no longer sets `log_level` goes back to the level the broker started with. There is
nothing to set about [the metrics](METRICS.md): they are at the `health_addr`.

### Cluster (`[cluster]`)

A broker is in a [cluster](CLUSTER.md) if it has an `id` here.

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `id` | `--cluster-id` / `IRONBUS_CLUSTER_ID` | u64 | none (no cluster) | -- | from 1 on: the number of this broker | COLD |
| `peers` | `--cluster-peer` / `IRONBUS_CLUSTER_PEER` | list | none | -- | `<id>=<host>:<port>` for each broker, this one included: where the others reach it | COLD |
| `peer_clients` | `--cluster-peer-client` / `IRONBUS_CLUSTER_PEER_CLIENT` | list | the hosts in `peers` | -- | `<id>=<host>:<port>`: where clients reach a broker | COLD |
| `listen` | `--cluster-listen` / `IRONBUS_CLUSTER_LISTEN` | host:port | its own address in `peers` | -- | where this broker listens for the others | COLD |
| `secret_file` | `--cluster-secret-file` / `IRONBUS_CLUSTER_SECRET_FILE` | path | none | -- | a file with the secret that all of them have, and that only its owner has access to | COLD |

```toml
[cluster]
id = 1
peers = ["1=10.0.0.1:7400", "2=10.0.0.2:7400", "3=10.0.0.3:7400"]
secret_file = "/etc/ironbus/cluster.secret"
```

All of them can have the same file, if `IRONBUS_CLUSTER_ID` says the number of each one.

### Links (`[links]`)

| Knob (file key) | Flag / env | Type | Default | Units | Valid range | Reload |
| --- | --- | --- | --- | --- | --- | --- |
| `file` | `--links-file` / `IRONBUS_LINKS_FILE` | path | none | -- | a file that says which streams the broker copies from and to others itself ([LINKS.md](LINKS.md#a-broker-that-runs-its-links)) | COLD |

### Frozen section names (the stability contract)

The top-level TOML sections are FROZEN as a stability contract: `[durability]`,
`[storage]`, `[retention]`, `[backpressure]`, `[network]` (with `[network.tls]`),
`[delivery]`, `[auth]`, `[encryption]`, `[compression]`, `[observability]`, `[cluster]`, and `[links]`. A future rename ships the new name
WITH the old name as a deprecated alias, never a silent break. Unknown top-level
sections and unknown keys are REJECTED fatally by default (with an edit-distance
did-you-mean), because warn-and-ignore is how a typo silently disables durability
or retention; an opt-in `--allow-unknown-config` escape hatch downgrades it to a
warning for staged upgrades. This reject-by-default + frozen-sections rule is the #14
resolved decision; it is IMPLEMENTED (#382) by the #85/#86 parser in
`crates/ironbus-core/src/config.rs` (the did-you-mean uses edit distance) and
`crates/ironbus-cli/src/config_file.rs`.

---

## 4. Coupled-set validation rules

The config layer is the ONLY layer that sees every knob at once, so it OWNS
coupled-set validation, importing pure validator functions from the subsystem
issues (#6 durability, #13 retention, #10 backpressure, #12 compression). The
governing rule, stated once and applied everywhere:

> **The WHOLE effective config is validated as a unit BEFORE any value is
> applied.** A config is read-whole, then validated (per-key range checks AND
> every coupled-set check), then atomically installed (`Arc<Config>` swap). If
> ANY check fails, NOTHING is applied: at startup the broker refuses to start
> (fatal, naming the offending key and constraint); at hot reload the running
> config is left exactly unchanged. The hot path therefore never sees a
> half-applied or partially-validated config.

The per-flag range validation `serve` performs (each a usage error, exit 1, naming
the flag, per CLI.md) still ships: `--max-deliver` in `[1, u32::MAX)` unless opted in,
`--max-in-flight >= 1`, `--max-connections >= 1`, `--consumer-credit >= 1`,
`--max-segment-bytes >= 4096`, `--visibility-timeout-ms >= 1`, `--disk-full-policy` in
`{drop-new, drop-oldest}`. The COUPLED-SET checks below are now IMPLEMENTED (#382) in
the IO-free `crates/ironbus-core/src/config.rs` (`validate_coupled_sets`), run as a UNIT
over the whole resolved config before the broker opens (the durability none/async gate
keeps its shipped CLI-side home in `validate_durability`). The not-yet-a-field rows
(`max_record_bytes`, the compression set) are wired in the validator and fire the moment
their knob lands.

### Coupled set 1: segment size vs the record-size ceiling vs the RAM ceiling

`storage.segment_size` is coupled to the maximum record size and (on the edge) to
the RAM ceiling. A segment must be large enough to hold more than one record, so
a record never spans two segments (an INVARIANTS.md invariant). The SHIPPED check
is the floor `segment_size >= MIN_MAX_SEGMENT_BYTES` (4096 at the CLI layer);
`LogConfig::new` rejects a smaller value. The coupled check the #86 validator adds
is `segment_size >= max_record_bytes + header + footer`.

```
config error: storage.segment_size = 2048 is below the minimum 4096
  (smaller caps fragment the log into one-record segments)
config error: storage.segment_size = 16MiB cannot hold a max-size record:
  it must be at least max_record_bytes (16MiB) + frame overhead
```

### Coupled set 2: the consumer message credit vs the byte budget (RAM ceiling)

`backpressure.consumer_credit` (messages) and `consumer_credit_bytes` (bytes) are
a coupled RAM bound: the effective per-fetch delivery is
`min(message credit, byte budget)` with a hard floor of ONE message (a single
message larger than the whole byte budget is still delivered so it never wedges,
but nothing further is sent until bytes free). On an edge profile, the product
`max_connections * consumer_credit_bytes` is the worst-case in-flight RAM, and is
validated against the configured RAM ceiling (`ram_ceiling_bytes`).

When `ram_ceiling_bytes` is set (the `edge-tiny` profile sets 64 MiB; an operator
may set it on any profile), this is now ENFORCED by a refuse-to-boot guard (#115):
the broker computes the worst-case bounded-buffer footprint from the config and
refuses to start, with a usage error (exit 1) naming the overage, when it provably
exceeds the ceiling.

```
config error: --ram-ceiling-bytes 67108864 is below the worst-case bounded-buffer
  footprint the configured caps imply (over by N bytes): lower max_connections or
  consumer_credit_bytes (0 = unlimited cannot fit a small ceiling), or raise the
  ceiling. See docs/RAM_BUDGET.md for the worst-case formula.
```

(The verdict is PROVABLE from the config, never a boot-time RSS reading: RSS at
boot is near-zero and meaningless as a steady-state predictor. With a ceiling set
the `ironbus_ram_headroom_bytes` gauge also reports a real `ceiling - RSS` value
instead of the `-1` unset sentinel. See [RAM_BUDGET.md](RAM_BUDGET.md).)

The ceiling also limits the publishes that wait for the thread that writes the
log. Together, they take at most a 32nd of it, or 16 MiB if that is less.

### Coupled set 3: durability level vs the none-gate

With the levels `async` and `none`, a power loss can cost any number of confirmed messages. So nobody should
get them by accident: they need `async_loss_ack = true`. The level `interval` has a limit for this loss, and
needs at least one of `flush_interval_ms` and `flush_max_bytes` above 0, which are that limit. Otherwise, the
broker does not start, and says so.

### Coupled set 4: retention policy vs its limits

The retention bounds (`max_retained_bytes`, `max_age_ms`, `max_messages`) compose
(any enabled bound reaps), so the coupled check is that AT LEAST ONE bound is
enabled when a retention policy is requested, and that an enabled bound is
non-degenerate. With all three `0` (the default), retention is simply OFF and that
is valid; the check fires only when the operator asks for retention but leaves
every limit at `0`.

```
config error: retention requested but every limit is 0 (max_retained_bytes,
  max_age_ms, max_messages all disabled); enable at least one bound
```

### Coupled set 5: the disk-full byte cap vs the policy

With a `storage.max_total_bytes`, something has to delete messages. Under `drop-new`, without
retention or compaction, nothing ever would, so the validator WARNS about that. A
`retention.max_retained_bytes` above the cap does not count, because the log is full before it
has that much.

```
config warning: storage.max_total_bytes is set, but nothing is ever deleted: once the log
  is full, every message is refused, even if all others have been read. [...]
```

### Coupled set 6: compression codec vs dictionary id

`compression.dictionary_id` is meaningful only when a codec is selected; a
non-zero dictionary id with `codec = "none"` is a misconfiguration. The codec
RUNTIME and the `serve --compression <none|lz4>` flag shipped (#387, default
`lz4`) and the serve write path is WIRED to the runtime (#430): records with a
compressible payload of 64 bytes or more are stored compressed behind the
`COMPRESSED` record flag, exactly what the materialized-config line echoes.
The key in the file for it is `compression.codec`. There is no `dictionary_id` yet
(#12); the validator is named here for completeness of the coupled-set surface #14
requires.

```
config error: compression.dictionary_id = 7 set but compression.codec = "none"
  (a dictionary id is only valid with a compressing codec)
```

---

## 5. The config-file format decision: TOML

IronBus's config FILE format is TOML. The decision and its rationale:

| Format | Verdict | Why |
| --- | --- | --- |
| **TOML** | **CHOSEN** | Typed scalars (int, bool, string, and the duration/size literal strings the knob surface needs); explicit `[section]` tables map one-to-one to the subsystem grouping; comments are allowed, which matters for an operator-facing file; hand-editable and unambiguous; a single mature pure-Rust parser keeps the static binary self-contained, cross-platform, and minimal-dependency. |
| YAML | rejected | Significant whitespace is a footgun (a mis-indented key silently changes scope); type coercion surprises (`no` becomes the boolean `false`, an unquoted version becomes a float); a heavier parser pulls more dependency surface, against the minimal-dep, single-static-binary posture. |
| JSON | rejected | No comments and no trailing commas make it hostile to a hand-edited operator file; trivial to emit machine-side but the config file is operator-facing first. |
| Flat `key value` (Redis style) | rejected | Dead simple to parse but has no structure for the grouped subsystems (`[durability]`, `[storage]`, ...) and no nesting for `[network.tls]`; the knob surface is naturally sectioned, so a flat format loses the grouping the stability contract freezes. |

The minimal-dependency point is load-bearing for IronBus specifically: the single
static musl binary embeds the parser, so config validation runs entirely
in-process with no network and no external schema service. A freshly flashed edge
device validates its own config offline.

### The frozen section structure (incorporating the #139 resolutions)

The illustrative file below shows the FROZEN section structure, the reconciled
key names, and the durability-literal reconciliation. The parser is now in the tree
(#382): `serve --config <path>` accepts exactly this format (the durability `level`
token is `sync | interval | async | none`, the implemented enum, not the old
`fdatasync` draft name shown in the older comment below).

The file only has some of the keys. [Section 3](#3-the-full-typed-knob-table) has all of them,
and any other one is refused, in every section, with the most similar one as a hint. With
`--allow-unknown-config`, the broker starts and warns about it. The keys that section 3 calls
SPECIFIED-NOT-YET-A-FIELD are refused as well.

```toml
# the ACCEPTED file format (#382): serve --config <path> reads this with the precedence
# flag > env > FILE > default. Durations use {ms,s,m,h,d}; byte sizes the binary
# {B,KiB,MiB,GiB,TiB}; the unit is required (decimal-SI MB/GB is rejected).

profile = "balanced"               # applies a coherent preset, then keys below override it

[durability]
level = "sync"                     # sync (default, ack-after-fdatasync, I2) | interval | async | none;
                                   # async/none require async_loss_ack = true (the loss gate)
flush_interval_ms = "1s"           # the interval-level time trigger (a duration literal)
flush_max_bytes = "1MiB"           # the interval-level unsynced-byte trigger
async_loss_ack = false             # the explicit data-loss acknowledgement for async/none

[storage]
segment_size = "64MiB"             # --max-segment-bytes; COLD (needs a restart)
data_dir = "/var/lib/ironbus"      # --data-dir; created 0700 if absent (#89); COLD
max_total_bytes = "0B"             # 0 = unlimited (a plain integer 0 is also accepted)

# [retention] is OFF by default (every bound 0); enable AT LEAST ONE bound when you add the
# section, else the coupled-set validator rejects "retention requested but every limit is 0".
# Example of an enabled retention policy (uncomment and size for the device):
# [retention]
# max_retained_bytes = "1GiB"        # any one enabled bound reaps; reaping never crosses a consumer

[backpressure]
disk_full_policy = "drop-new"      # drop-new | drop-oldest (block is opt-in-only, not shipped)
consumer_credit = 2048             # per-connection message-credit CEILING (auto-tunes from a 64 floor; <=64 pins a fixed window)
consumer_credit_bytes = "8MiB"     # 8 MiB per-connection byte budget, the firm RAM bound (0 = unlimited)
max_in_flight = 1024               # per-group window
max_connections = 256
max_groups = 1024                  # 0 = unlimited
ram_ceiling_bytes = "0B"           # 0 = off (edge-tiny sets 64 MiB); refuse-to-boot RAM guard (#115)

[delivery]
max_deliver = 5                    # 0/u32::MAX (unlimited) only with allow_unlimited_deliver
allow_unlimited_deliver = false
backoff_ms = [100, 500, 2000, 10000, 30000]
visibility_timeout_ms = "30s"      # a duration literal
checkpoint_interval = 1024

[network]
listen = "127.0.0.1:7777"          # loopback only by default
enable_admin = false

# Without a file with users, nobody has to log in. Uncomment it when you have one (`ironbus passwd` makes it):
# [auth]
# config_file = "/etc/ironbus/auth.toml"

[compression]
codec = "lz4"                      # lz4 | none

[observability]
log_level = "info"                 # off | error | warn | info | debug | trace
```

### The env-var and flag mapping for the same keys

Every key above is also reachable via its `serve` flag and its `IRONBUS_<FLAG>`
env var (the env mapping is SHIPPED, #89): the flag name minus its leading `--`,
uppercased, with each `-` replaced by `_` ([CLI.md](CLI.md#environment-variable-mapping-and-precedence-89)). Arrays (`backoff_ms`) are comma-separated in env/flag form
(`IRONBUS_BACKOFF_MS=100,500,2000`); the literal grammar for durations and sizes
in the FILE is the #86 shared parser (durations `int + {ms,s,m,h,d}`, sizes
`int + binary {B,KiB,MiB,GiB,TiB}`, unit required, decimal SI rejected,
overflow-checked).

---

## 6. The three named profiles

A profile sets a coherent group of knobs in ONE move, then any explicit key
overrides it (applied-first-then-overridden, [section 2](#2-the-precedence-model-with-a-worked-multi-layer-example)).
A profile NEVER sets `data_dir` or TLS material. Profiles are compiled-in and
versioned (a profile's content change is a breaking change, logged via the
materialized-config dump). Profile SELECTION (the `--profile` flag and the
`IRONBUS_PROFILE` env var) is SHIPPED ([#87](https://github.com/ELares/IronBus/issues/87)):
the values below are the compiled-in presets the flag selects, applied first and then
overridden by any explicit env var or flag (precedence profile < env < flag), and the
active profile plus the `profile_schema_version` are emitted in the startup
materialized-config log line. The individual flag/env values are still reachable by hand;
`--profile` stamps a coherent set in one move.

The values below are real, currently-accepted flag values. The `edge-tiny`
column is cross-referenced byte-for-byte against the `tiny` profile table in
[EDGE_CONSTRAINTS.md](EDGE_CONSTRAINTS.md) and the worked budget in
[RAM_BUDGET.md](RAM_BUDGET.md), kept identical so the two docs never drift.

| Knob (flag) | `edge-tiny` | `balanced` (the default) | `throughput` |
| --- | --- | --- | --- |
| `segment_size` (`--max-segment-bytes`) | `8388608` (8 MiB) | `67108864` (64 MiB) | `268435456` (256 MiB) |
| `consumer_credit` (`--consumer-credit`) | `8` | `2048` (the auto-tune ceiling) | `512` |
| `consumer_credit_bytes` (`--consumer-credit-bytes`) | `262144` (256 KiB) | `8388608` (8 MiB) | `67108864` (64 MiB) |
| `max_connections` (`--max-connections`) | `32` | `256` | `1024` |
| `max_groups` (`--max-groups`) | `64` | `1024` | `4096` |
| `--max-streams`, and `--max-open-streams` | `64` | `1024` | `4096` |
| `max_in_flight` (`--max-in-flight`) | `256` | `1024` | `8192` |
| `ram_ceiling_bytes` (`--ram-ceiling-bytes`) | `67108864` (64 MiB) | `0` (off) | `0` (off) |
| `disk_full_policy` (`--disk-full-policy`) | `drop-new` | `drop-new` | `drop-oldest` |
| `checkpoint_interval` (`--checkpoint-interval`) | `1024` | `1024` | `4096` |
| `visibility_timeout_ms` (`--visibility-timeout-ms`) | `30000` | `30000` | `30000` |
| `max_deliver` (`--max-deliver`) | `5` | `5` | `5` |
| `durability.level` (the compiled default; no profile relaxes it, `--durability-level` is the only way, #341/#379) | `fdatasync` (= `sync`) | `fdatasync` (= `sync`) | `fdatasync` (= `sync`) |
| `segment_roll` (SPECIFIED-NOT-YET-A-FIELD) | `1h` | `1h` | `1h` |
| retention (`--max-*`) | enable at least one, device-sized | off by default (`0`) | off by default (`0`) |

One-line rationale each:

- **`edge-tiny`** favors a small RAM ceiling and flash gentleness on an
  unattended, battery-less ARM box: small 8 MiB segments (erase-block-friendly,
  never recycled), tight per-connection credits (8 messages / 256 KiB), few
  connections and groups, and `drop-new` to avoid the extra force-reap writes of
  `drop-oldest`. Its steady-state RAM sums to ~10 MiB, well under the 64 MiB edge
  ceiling (the per-term arithmetic is in [RAM_BUDGET.md](RAM_BUDGET.md) and
  [EDGE_CONSTRAINTS.md](EDGE_CONSTRAINTS.md)). The 8 MiB segment is the
  `EDGE_SEGMENT_BYTES` value. It also sets `ram_ceiling_bytes = 64 MiB`, which arms
  the refuse-to-boot RAM guard (#115): its own caps fit (the worst-case
  bounded-buffer footprint is ~59 MiB), so it boots, but a blown-up cap
  override (e.g. a server-sized `--max-connections`) is provably refused.
- **`balanced`** is THE default, and is exactly the set of compiled-in
  `DEFAULT_*` constants in `main.rs` (64 MiB segments, 2048-message / 8 MiB
  consumer credits — the count is the auto-tune ceiling, the 8 MiB byte budget the
  firm RAM bound it tunes under — 256 connections, 1024 groups, 1024 in-flight,
  `drop-new`, 1024 checkpoint, 30 s visibility, 5 max-deliver). This is what `ironbus serve` with
  no profile, no file, no env var, and no flag runs, which is the
  zero-config-starts-on-`balanced` acceptance guarantee. (RAM_BUDGET.md notes
  these server-sized defaults are NOT edge-safe: 256 conns x 8 MiB is ~2 GiB
  worst case, which is exactly why `edge-tiny` exists.)
- **`throughput`** widens every buffer for a multi-core hub: large 256 MiB
  segments, wide consumer credits (512 messages / 64 MiB) and a wide 8192
  in-flight window, more connections and groups, a deeper checkpoint interval,
  and `drop-oldest` so a burst prefers spill-to-disk-then-reclaim over rejecting
  the producer. Without a `max_total_bytes`, the broker starts to delete the oldest
  messages, read or not, when the disk is full. Set `drop-new` as well if it must never
  delete one that has not been read.

The `balanced` row IS the shipped default set (each value is the real `DEFAULT_*`
constant), so `balanced` is the compiled-in default; selecting `edge-tiny` /
`throughput` by name (the `--profile` flag) is now SHIPPED (#87, the
`EDGE_TINY_PRESET` / `BALANCED_PRESET` / `THROUGHPUT_PRESET` constants in `main.rs`,
carrying `PROFILE_SCHEMA_VERSION`). The `edge-tiny` and `throughput` VALUES are also
reachable by passing the individual flags or `IRONBUS_*` env vars.

---

## 7. Implementation residuals and their owning issues

This document is the schema SPECIFICATION; most of its layers are now IMPLEMENTED.
The implementation status and the issues that own each layer:

- **[#85](https://github.com/ELares/IronBus/issues/85): the precedence resolver
  and the TOML config-file parser. SHIPPED (#382).** `serve --config <path>`
  whole-reads, parses (the pure-Rust `toml` crate), flattens, strictly validates,
  and slots the file between env and default (`flag > env > FILE > default`), in
  `crates/ironbus-cli/src/config_file.rs`. The crash-safe SAVE
  (temp + fsync + rename + dir-fsync, comment-preserving) ties to the mutating
  admin surface and is the remaining #380/#106 residual.
- **[#86](https://github.com/ELares/IronBus/issues/86): the typed key table, the
  literal-grammar parser, and strict validation with coupled-set checks. SHIPPED
  (#382).** The shared duration/size literal grammar (unit-required, decimal-SI
  rejected, overflow-checked), the reject-unknown-key-with-did-you-mean rule (and
  `--allow-unknown-config`), and the coupled-set validators in
  [section 4](#4-coupled-set-validation-rules) live in the IO-free
  `crates/ironbus-core/src/config.rs`; the per-flag range checks still ship too.
- **[#87](https://github.com/ELares/IronBus/issues/87): the compiled-in versioned
  profiles and materialized-config logging. SHIPPED.** The `--profile` /
  `IRONBUS_PROFILE` selector, the `edge-tiny` / `balanced` / `throughput` named
  presets, the `PROFILE_SCHEMA_VERSION` versioning, and the materialized-config
  startup log line are implemented in `main.rs`. A profile content change is a
  documented breaking change (a `PROFILE_SCHEMA_VERSION` bump and a CHANGELOG entry).
- **[#88](https://github.com/ELares/IronBus/issues/88)/[#380](https://github.com/ELares/IronBus/issues/380):
  the reload and the runtime admin `CONFIG` verbs. PARTLY SHIPPED.**
  [The reload](#what-a-reload-does) ships in `reload.rs`, and the read-only
  `/admin` introspection endpoint (`--enable-admin`) ships. The MUTATING
  `CONFIG SET/SAVE` verbs change runtime state and need the
  [#106](https://github.com/ELares/IronBus/issues/106) connection-scoped auth, so
  they are DEFERRED (no unauthenticated remote config mutation surface).
- **[#89](https://github.com/ELares/IronBus/issues/89): the env mapping,
  `data_dir` lifecycle, and secret redaction.** The env mapping and the
  `data_dir` create-if-absent / probe-write / single-broker-lock lifecycle are
  SHIPPED (see [CLI.md](CLI.md)). Secret redaction in config dumps (the redacting
  newtype, the never-leak-a-secret test) is the remaining #89 / #109 residual.

No contradiction with merged docs was found: every shipped default, knob name,
and validation rule above matches `main.rs` / `engine.rs` / `log.rs` /
`lease.rs` / `delivery.rs` and the config-model table in
[CONTRACTS.md](CONTRACTS.md), the `edge-tiny` values match
[EDGE_CONSTRAINTS.md](EDGE_CONSTRAINTS.md) and [RAM_BUDGET.md](RAM_BUDGET.md), and
the durability literal and group-commit key names match
[DURABILITY.md](DURABILITY.md) and the #6/#139 reconciliations.

## Cross-references

- [CLI.md](CLI.md): the SHIPPED `serve` flag-and-default reference, the env-var
  mapping table, the `flag > env > default` precedence, and the `data_dir`
  lifecycle (each default cited to its `main.rs` constant).
- [CONTRACTS.md](CONTRACTS.md): the byte-level config-model reference
  (`EngineConfig` and the nested configs) and the explicit
  no-TOML-document-today boundary.
- [DURABILITY.md](DURABILITY.md): the authority for the one shipped `fdatasync`
  level and the specified-not-wired relaxed levels.
- [EDGE_CONSTRAINTS.md](EDGE_CONSTRAINTS.md) and [RAM_BUDGET.md](RAM_BUDGET.md):
  the `edge-tiny` / `tiny` profile values and the under-64-MiB RAM budget the
  profile realizes.
- [BACKPRESSURE.md](BACKPRESSURE.md): the CoDel and overflow-policy keys.
- [TRANSPORT.md](TRANSPORT.md), [AUTHENTICATION.md](AUTHENTICATION.md),
  [SECRETS.md](SECRETS.md), [AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md): what is
  behind the keys in `[network.tls]`, `[auth]` and `[encryption]`.
- Issues: [#14](https://github.com/ELares/IronBus/issues/14) (this design),
  [#85](https://github.com/ELares/IronBus/issues/85) (parser + resolver),
  [#86](https://github.com/ELares/IronBus/issues/86) (key table + validation),
  [#87](https://github.com/ELares/IronBus/issues/87) (profiles),
  [#88](https://github.com/ELares/IronBus/issues/88) (reload + admin),
  [#89](https://github.com/ELares/IronBus/issues/89) (env mapping + data_dir +
  redaction), and the
  [#139](https://github.com/ELares/IronBus/issues/139) coherence resolutions.
