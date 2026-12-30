// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironbus`, the command-line interface: run a broker and talk to one.
//!
//! The single binary is both the broker and the client tooling (per #136). This initial
//! slice implements three of the frozen command map's verbs:
//! - `serve` starts an on-disk broker (Unix only in v1: storage uses positioned IO that the
//!   Windows path does not yet implement).
//! - `pub` connects to a broker, appends one message, and prints its durable offset.
//! - `sub` fetches up to a credit of messages, prints each, and optionally acks them.
//!
//! `pub` and `sub` are thin wrappers over `ironbus-client`, so they run anywhere. Argument
//! parsing is hand-rolled (no external dependency) for this small surface; the broader
//! command tree and the versioned `--json` contract from #91 are follow-ups. Every failure
//! is a typed [`CliError`] mapped to the frozen exit-code scheme: 0 clean, 1 usage,
//! 5 broker-unreachable, 70 internal (the not-found and corruption codes belong to the
//! offline verbs not yet implemented).

// `serve` and most commands for files are only there on Unix, so much of what belongs to them is unused elsewhere.
#![cfg_attr(not(unix), allow(dead_code))]

/// The `serve` data-directory lifecycle and the single-broker lock (#89). Unix-only, like `serve`
/// itself; the non-Unix `cmd_serve` stub errors out before any of it runs, so the module is gated.
#[cfg(unix)]
mod dirlock;

/// Running a broker once its settings are checked. Unix-only, like `serve` itself.
#[cfg(unix)]
mod running;

/// How many files the broker can have open, and what for. Unix-only, like `serve` itself.
#[cfg(unix)]
mod open_files;

/// The file of `--auth-config`, which `serve` reads and `passwd` changes. Unix-only, like both.
#[cfg(unix)]
mod auth_file;
#[cfg(unix)]
use auth_file::run_passwd;

/// The `bench` load generator's platform-neutral surface (#94): arg parsing, the production-safety
/// and flash-endurance guards, the versioned `--json` schema, payload generation, and percentiles.
/// Cross-platform (and unit-tested on every target) so the guards are exercised everywhere.
mod bench;

/// The `bench` Unix execution path (#94): spin up an isolated in-process broker (or connect to a
/// live one), drive the real #11 client over the real #6 produce path, measure the latency tail and
/// the honest round-trip fsync cost, then auto-delete the synthetic data dir. Unix-only, like
/// `serve` (the on-disk broker is Unix-only in v1); the non-Unix `run_bench` stub errors out.
#[cfg(unix)]
mod bench_run;

/// Atomic in-place upgrade + rollback for the `ironbus` binary (#104). Unix-only (the atomic
/// `rename(2)` swap and the directory fsync are POSIX guarantees); the non-Unix `cmd_upgrade`,
/// `cmd_rollback`, and `cmd_record_start` stubs error out before any of it runs, so the module is
/// gated. The module itself is `#![cfg(unix)]`-gated internally.
#[cfg(unix)]
mod upgrade;

/// The read-only `/admin` introspection client (#15, #99): fetch the broker's `/admin` v1 JSON over
/// HTTP and render the segments / consumers+lag / last-skip-offset views FROM THAT JSON ALONE. Plain
/// HTTP over a TcpStream, so it is cross-platform (no Unix gate); it consumes a remote broker's
/// health server, it does not open the on-disk store.
mod admin;

/// The strictly READ-ONLY `top` status view (#93): a LIVE mode that polls the broker's `/admin` v1
/// JSON (reusing the `admin` client) and an OFFLINE mode that renders only the file-derived panels
/// from the on-disk store (with a mandatory offline banner). Hand-rolled rendering that degrades to
/// plain text off a TTY / under `NO_COLOR` / with `--once` and sleeps between polls (no busy-spin),
/// pulling no new dependency. The live half is cross-platform (an HTTP client); the offline half is
/// Unix-only in v1, like the on-disk store, via a cfg-gated snapshot builder.
mod top;

/// The TOML config-FILE layer (#85, #86, #382): the file IO half of the configuration system
/// (whole-read, parse with the pure-Rust `toml` crate, flatten, strict-validate the key set, and
/// expose the known keys as the FILE override layer the resolver slots between env and default).
/// Cross-platform: the file is read and validated on every target (the same usage/config exit
/// applies everywhere `serve` parses flags); only the on-disk broker run is Unix-only. The PURE
/// grammar and the coupled-set validator live in `ironbus_core::config`; this module is the IO.
mod config_file;

/// Reading the settings again while the broker runs (SIGHUP, #380).
mod reload;

/// The OPT-IN `dict` subcommand group (#357, `docs/DICTIONARY_LIFECYCLE.md`): `dict train` (ZDICT
/// training over a per-type sample corpus, emitting a content-named dictionary and a `--json`
/// summary with the measured before/after ratio), `dict install` (copy a trained dictionary into a
/// data dir's `dicts/` sidecar store), and `dict ls` (list the sidecars in a data dir). Compiled
/// ONLY on a build with the `zstd` feature (the trained-dictionary lifecycle is a zstd capability);
/// absent from the default build, where `dict` is an unknown subcommand. Unix-only, like the rest
/// of the on-disk store path.
#[cfg(all(unix, feature = "zstd"))]
mod dict_cmd;

/// The settings of a broker that is a node of a cluster.
mod cluster;
/// Changes of a running cluster.
mod cluster_cmd;
/// Shell-completion generation from the real command tree, plus the `cheat` sheet (#598).
mod completion;
/// Named connection profiles (server + auth + TLS + data-dir), `kubectl config`-style (#581).
mod context;
/// The commands for dead letters: `dlq`, `dump --dlq`, and `admin dlq-redrive` (#63, #299, #595).
mod dead_letters;
/// The `dev` one-command local quickstart (#796): spawn the SAME `ironbus serve` on an ephemeral
/// temp dir + friendly loopback ports, pre-declare a demo stream + subjects, print a copy-paste
/// produce/consume snippet, and optionally `--seed` synthetic messages. Pure sugar — the broker
/// binary and its data plane are untouched. The module compiles on every target (the parser, help,
/// and snippet builder are cross-platform); the broker orchestration + signal-cleanup is Unix-only,
/// and the non-Unix stub errors cleanly, exactly like `serve` itself.
mod dev;
/// The interactive fuzzy stream/group picker (TTY-only, scriptable-safe) (#583).
mod fuzzy;
/// The commands for work groups: `group`, and `admin consumer-reset` (#299, #586).
mod groups;
mod help;
/// The uniform `--json` envelope + frozen exit-code contract (V2-M6, #579).
mod json_envelope;
/// How a command logs in at a broker (#631).
mod login;
/// A bounded, dependency-free HTTP GET for the health server's text endpoints (#589, #592).
mod metrics_fetch;
/// The files of such a node, for the commands that work without a broker.
#[cfg(unix)]
mod node_dir;
/// A tiny Prometheus text-exposition reader for the `report` views (#589).
mod prom;
/// The `report` operator views over `/metrics` (#589).
mod report;
/// How the offline commands for streams, groups and dead letters are told which stream is meant.
mod selection;
/// The `server` health-probe verbs (Nagios-style `check`, plus info/healthz/ready) (#592).
mod server_check;
/// The commands for streams: `stream` (#586).
mod streams;

use cluster::{ClusterConfig, ClusterFlags};
use ironbus_client::{Client, ClientError, DeliveryTimes};
use ironbus_core::clock::Clock;
use ironbus_proto::message::PubBody;
use ironbus_server::clock::SystemClock;
use ironbus_server::obs::LogLevel;
use login::LoginFlags;
use selection::{Flags, Selection, KEY_FILE};
// Links to other clusters.
#[cfg(unix)]
use ironbus_server::cluster::{
    push_loop, CrossClusterServeConfig, CrossClusterServeRuntime, GeoLink, HubPushReceiver,
    LeafForwarder, LeafLink, LeafPushCursor, MirrorApplier, OriginCursorStore, GEO_POLL,
    LEAF_PUSH_POLL,
};
use ironbus_server::cluster::{
    Domain, DomainRef, DomainResolver, FederatedStream, FederationConfig, GeoConfig, GeoMode,
    GeoOrigin, GeoStreamConfig, LeafBridge, LeafConfig, LeafDirection,
};
use std::io::{self, Read, Write};
use std::path::Path;
use std::process::ExitCode;

use ironbus_storage::admin::ResetTarget;
use ironbus_storage::compaction::{CompactionConfig, CompactionMode, DEFAULT_MAX_KEYS};

#[cfg(all(unix, not(feature = "zstd")))]
use ironbus_core::compress::NoDictionaries;
#[cfg(unix)]
use ironbus_core::compress::{
    decompress_payload, read_descriptor, DecompressError, DictResolver, CODEC_ID_LZ4,
    CODEC_ID_NONE, CODEC_ID_ZSTD, DEFAULT_MAX_DECOMPRESSED_BYTES, DICT_ID_NONE,
};
#[cfg(unix)]
use ironbus_core::delivery::DeliveryConfig;
#[cfg(unix)]
use ironbus_core::lease::LeaseConfig;
#[cfg(unix)]
use ironbus_core::types::RecordFlags;
// `AppendShards` + `resolve_append_shards` (#811) are platform-neutral PURE logic (no Unix
// dependency): the `--append-shards` flag is parsed and validated on EVERY platform inside the
// cross-platform serve-flags parser, exactly like `DurabilityLevelArg`/`StorageModeArg`.
use ironbus_server::actor::{resolve_append_shards, AppendShards};
#[cfg(unix)]
use ironbus_server::engine::{DiskFullPolicy, DurabilityLevel, Engine, EngineConfig};
#[cfg(unix)]
use ironbus_server::replicated::{
    node::RAFT_DIR,
    offline,
    raft_log::{EntryId, RaftLogError},
};
#[cfg(unix)]
use ironbus_storage::admin::{cursors_of, unreadable_cursors, CursorStatus, UnreadableCursor};
#[cfg(unix)]
use ironbus_storage::bindings::BINDINGS_FILE;
#[cfg(unix)]
use ironbus_storage::damage::DamagedRange;
#[cfg(unix)]
use ironbus_storage::dead_letter_tools::DeadLetterPlace;
#[cfg(all(unix, feature = "zstd"))]
use ironbus_storage::dict_store::{CachingDictResolver, DictSidecarStore, DICTS_SUBDIR};
#[cfg(unix)]
use ironbus_storage::fs::{EphemeralFs, Filesystem, StdFs};
#[cfg(unix)]
use ironbus_storage::layout::{check_layout_marker, LayoutMarker, SHARED_WAL_SUBDIR};
#[cfg(unix)]
use ironbus_storage::log::AtRestCrypto;
use ironbus_storage::log::DamagedSegments;
#[cfg(unix)]
use ironbus_storage::log::LogConfig;
#[cfg(unix)]
use ironbus_storage::loss::{LossEvent, LossReport};
#[cfg(unix)]
use ironbus_storage::offline::{find_logs, OfflineReader};
#[cfg(unix)]
use ironbus_storage::replicated::Overlay;
#[cfg(unix)]
use ironbus_storage::segment::{OwnedRecord, StorageError};
#[cfg(unix)]
use ironbus_storage::stream_logs::{LogRange, StreamLog};
// The secure-bind guard (#95) resolves and classifies `--health-addr`; it runs on the Unix serve path
// and in the platform-independent unit tests, so its imports follow the same gate as the helpers.
#[cfg(any(unix, test))]
use std::net::{SocketAddr, ToSocketAddrs};

/// The default broker address: loopback only, so a zero-config broker is never exposed off
/// the host without an explicit choice.
const DEFAULT_ADDR: &str = "127.0.0.1:7777";
/// The default fetch credit for `sub`.
const DEFAULT_FETCH: u32 = 10;
/// The default connection cap for `serve`.
const DEFAULT_MAX_CONNECTIONS: usize = 256;

/// The default of `serve --otlp-sample-ratio`: spans about all messages, if the broker sends spans at all.
const DEFAULT_OTLP_SAMPLE_RATIO: f64 = ironbus_server::obs::DEFAULT_SAMPLE_RATIO;
/// The default RAM ceiling for `serve` (#115, #19): `0` = UNSET (the refuse-to-boot RAM guard is OFF
/// and `ironbus_ram_headroom_bytes` reports the `-1` sentinel). The `balanced` and `throughput`
/// profiles inherit this `0`; only `edge-tiny` opts into a real ceiling ([`EDGE_TINY_RAM_CEILING`]).
const DEFAULT_RAM_CEILING_BYTES: u64 = 0;
/// The `edge-tiny` profile RAM ceiling (#115, #19, #115-residual): the 64 MiB resident budget
/// `docs/RAM_BUDGET.md` and `docs/EDGE_CONSTRAINTS.md` size the tiny edge node against. With the
/// edge-tiny knobs the worst-case bounded-buffer footprint is well under this (~15 MiB), so
/// `--profile edge-tiny` boots; a blown-up `--max-connections` (or another over-cap) override pushes
/// the provable worst case over 64 MiB and the refuse-to-boot guard rejects it.
const EDGE_TINY_RAM_CEILING: u64 = 64 * 1024 * 1024;
/// The default in-flight window for the `serve` engine.
/// The default max-ack-pending window for `serve`.
const DEFAULT_MAX_IN_FLIGHT: u32 = 1024;

/// The default per-CONSUMER (per-connection) in-flight credit for `serve` (#65), aliased to the
/// engine's [`ironbus_server::engine::DEFAULT_CONSUMER_CREDIT`] so the CLI default and the engine
/// default are a single source of truth and cannot drift. It is the most un-acked messages one
/// connection may hold at once, the consumer-side half of credit-based flow control; the effective
/// Flow bound is min(this, the per-group `--max-in-flight` window). Floored to 1 by the engine.
const DEFAULT_CONSUMER_CREDIT: u32 = ironbus_server::engine::DEFAULT_CONSUMER_CREDIT;

/// The default per-CONSUMER (per-connection) in-flight BYTE budget for `serve` (#275), aliased to
/// the engine's [`ironbus_server::engine::DEFAULT_CONSUMER_CREDIT_BYTES`] so the CLI default and the
/// engine default are a single source of truth and cannot drift. It is the most un-acked payload
/// bytes one connection may hold at once, the RAM-side companion to the message-count credit; the
/// effective Flow bound is min(message credit, byte budget) with a hard floor of one message. `0`
/// means unlimited (the byte budget is off, only the message credit binds).
const DEFAULT_CONSUMER_CREDIT_BYTES: u64 = ironbus_server::engine::DEFAULT_CONSUMER_CREDIT_BYTES;

/// The default segment size cap for `serve` (64 MiB, matching the storage default).
const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// The default durable-log total byte cap for `serve` (0 = unlimited, matching the storage
/// default): the spill-by-default behavior is unchanged until an operator opts in to the shed.
const DEFAULT_MAX_TOTAL_BYTES: u64 = 0;

/// The default seek-by-time `.tindex` density for `serve` (#772): one sparse timestamp anchor per
/// this many records. A pure memory/latency trade over the seek accelerator; changing it never
/// affects correctness or durability. A literal (not `LogConfig::DEFAULT_TINDEX_STRIDE_RECORDS`)
/// because the `LogConfig` import is `#[cfg(unix)]`-gated with the rest of the broker run, so a path
/// reference would not resolve on non-unix targets; kept equal to the storage default (asserted in a
/// test) so the two cannot silently drift.
const DEFAULT_TINDEX_STRIDE_RECORDS: u32 = 1024;

/// The default consumer-safe size-retention bound for `serve` (0 = unlimited, retention OFF,
/// matching the engine default): the broker never reaps old sealed segments until an operator
/// opts in, so existing behavior is unchanged.
const DEFAULT_MAX_RETAINED_BYTES: u64 = 0;

/// The default consumer-safe AGE-retention bound for `serve`, in MILLISECONDS (0 = disabled,
/// matching the engine default): the broker never reaps a segment for age until an operator opts
/// in. Milliseconds (not a duration string) so the flag takes a bare integer.
const DEFAULT_MAX_AGE_MS: u64 = 0;

/// The default consumer-safe COUNT-retention bound for `serve`, in messages (0 = disabled,
/// matching the engine default): the broker never reaps a segment for count until an operator
/// opts in.
const DEFAULT_MAX_MESSAGES: u64 = 0;

/// The default cap on the number of live work-groups for `serve` (refs #240, #9, #10), aliased to
/// the engine's [`ironbus_server::engine::DEFAULT_MAX_GROUPS`] so the CLI default and the engine
/// default are a single source of truth and cannot drift. It bounds total consumer-state memory
/// once the wire can name groups, so an unauthenticated client cannot exhaust memory by naming
/// endless groups. `0` = unlimited (the cap is off); the default is non-zero (1024).
const DEFAULT_MAX_GROUPS: usize = ironbus_server::engine::DEFAULT_MAX_GROUPS;

/// The default cap on the number of resident NAMED streams for `serve` (refs #863), aliased to the
/// engine's [`ironbus_server::engine::DEFAULT_MAX_STREAMS`] so the CLI default and the engine default
/// are a single source of truth and cannot drift. Each named stream pins its own log: open file
/// descriptors, an inode/directory entry, and per-stream buffers, so an unauthenticated client that
/// can name streams could otherwise exhaust fds/inodes/RAM and abort the broker by naming endless
/// streams. `0` = unlimited (the cap is off); the default is non-zero (1024). The default stream is
/// never counted against it.
const DEFAULT_MAX_STREAMS: usize = ironbus_server::engine::DEFAULT_MAX_STREAMS;

/// The default cap on the number of OPEN (fd-resident) NAMED streams for `serve` — the
/// `max_open_streams` hot-set LRU (#565), aliased to the engine's
/// [`ironbus_server::engine::DEFAULT_MAX_OPEN_STREAMS`] so the CLI default and the engine default are a
/// single source of truth and cannot drift. Bounds the RESIDENT file descriptors + segment buffers to
/// the hot working set (the least-recently-used stream's log is closed, and reopened from disk on
/// demand), ORTHOGONAL to `DEFAULT_MAX_STREAMS` (which bounds how many streams may EXIST). `0` =
/// unlimited (never evict); the default is non-zero (1024). The default stream is never evicted.
const DEFAULT_MAX_OPEN_STREAMS: usize = ironbus_server::engine::DEFAULT_MAX_OPEN_STREAMS;

// The per-NAMED-stream CONSUMER-METRIC cardinality cap default (#600, the #681 named-stream metrics
// follow-up) is referenced directly as `ironbus_server::engine::DEFAULT_MAX_METRIC_STREAMS` at each
// EngineConfig construction (a single source of truth). No local alias: unlike `DEFAULT_MAX_STREAMS`
// (used in the non-gated presets), the only non-test use is the `#[cfg(unix)]` `open_engine_with`, so a
// local alias would be `dead_code` in the Windows bin build — the engine's `pub const` is never dead.

/// The default idle window after which an idle, fully-caught-up, lease-free NAMED work-group is
/// evicted for `serve` (refs #277, #240), in MILLISECONDS, aliased to the engine's
/// [`ironbus_server::engine::DEFAULT_GROUP_IDLE_EVICT_MS`] so the CLI and engine default are a single
/// source of truth. `0` = DISABLED (never evict), the default: an operator opts in to reclaiming
/// idle named groups. Eviction never deletes a durable checkpoint, so a re-subscribe still resumes.
const DEFAULT_GROUP_IDLE_EVICT_MS: u64 = ironbus_server::engine::DEFAULT_GROUP_IDLE_EVICT_MS;

/// How long a group stays that nobody uses, in milliseconds. 0 means for good: the broker cannot know whether somebody comes
/// back.
const DEFAULT_GROUP_EXPIRY_MS: u64 = 0;

/// The default disk-full overflow policy for `serve` (`drop-new`, matching the engine default):
/// a message for which there is no room is refused, and the older ones are kept. `drop-oldest`
/// opts in to deleting the oldest messages to make room.
const DEFAULT_DISK_FULL_POLICY: &str = "drop-new";

/// The default STORAGE MODE for `serve` (`per-stream`, matching the engine default, #597): every
/// named stream gets its OWN log under `streams/<hex>/` (per-stream resilience isolation, today's
/// behavior byte-for-byte). `shared-wal` opts in to the high-stream-count density fallback where
/// MANY named streams share ONE tagged commit log. The mode is RESTART-ONLY and layout-bound: the
/// engine fail-closed refuses to open a data directory laid out by the other mode.
const DEFAULT_STORAGE_MODE: &str = "per-stream";

/// The default APPEND-SHARD count for `serve` (`1` = a single append shard, #811): today's
/// byte-for-byte single-actor write plane. `auto` resolves to the machine's core count (capped at
/// [`MAX_APPEND_SHARDS`]); an explicit positive integer pins the count. RESTART-ONLY, and in this
/// release INERT — the broker runs one append shard regardless of a resolved `> 1` until append-actor
/// sharding is enabled, so the knob is a validated, reported setting (it never changes runtime
/// behavior yet). Shared-WAL forces `1` and rejects an explicit `> 1`.
const DEFAULT_APPEND_SHARDS: &str = "1";

/// The default durability LEVEL for `serve` (`sync`, matching the engine default, #341, #379): an ack
/// is emitted only after the covering `fdatasync`, so I2 holds and an acknowledged record is never
/// lost on a power cut (ZERO acked loss). A zero-config broker stays power-loss safe; the relaxed
/// levels (`interval`/`async`/`none`) are strictly opt-in and weaken I2 by a documented loss window.
const DEFAULT_DURABILITY_LEVEL: &str = "sync";

/// The default durable-write IO-MODE for `serve` (perf/iomode-direct): `buffered` — today's
/// `StdFile` (buffered `pwrite` + `fdatasync`), so a zero-config broker is byte-and-behavior
/// identical to the historical broker. `direct` is the SAFE T1 `O_DIRECT` tier (data straight to the
/// device over pre-formatted written extents, durability barrier KEPT — ack-implies-durable holds);
/// `auto` enables it only where the substrate probe confirms network-durable block storage. The
/// resolved mode is threaded into `StdFs::with_io_mode` at `open_disk_engine`; it never weakens
/// durability (the barrier is kept in every mode), only the sync MECHANISM differs.
const DEFAULT_IO_MODE: &str = "buffered";

/// The default storage BACKEND for `serve` (#443): `disk`, the durable on-disk store, so a
/// zero-config broker is byte-for-byte the historical durable broker. The `memory` backend runs the
/// SAME engine over the in-memory filesystem (NO files, NO fsync, explicitly NO power-loss or
/// restart durability) and is strictly opt-in behind the explicit `--ephemeral-loss-ack` consent.
const DEFAULT_STORAGE: &str = "disk";

/// The default compression codec for `serve` (#12, #387, wired by #430): `lz4`, the pure-Rust
/// default codec per [ADR-0003](../../../docs/adr/0003-default-compression-lz4-zstd-opt-in.md).
/// The codec runtime, its raw-store / never-expand guards, and its decoder resilience live in
/// `ironbus_core::compress`. The resolved knob is threaded into `EngineConfig::compression`, so
/// the serve WRITE PATH compresses each compressible payload at or over the 64-byte threshold
/// behind `RecordFlags::COMPRESSED`; the materialized-config `compression=` echo matches the
/// bytes on disk. The opt-in `zstd` codec (behind a feature, with its level knob and trained
/// dictionaries) is deferred per ADR-0003 and is not a valid value on the default build.
const DEFAULT_COMPRESSION: &str = "lz4";

/// The default `--flush-interval-ms` for the `interval` durability level (#341), in MILLISECONDS: the
/// most time an acked-but-unsynced record may sit before the background flush forces an `fdatasync`,
/// so the worst-case loss window is bounded. Only consulted under `--durability-level interval`. 1000
/// ms (one second) is a conservative default window; an operator tunes it down for less exposure or up
/// for fewer syncs. The byte trigger ([`DEFAULT_FLUSH_MAX_BYTES`]) bounds it independently.
const DEFAULT_FLUSH_INTERVAL_MS: u64 = 1_000;

/// The default `--flush-max-bytes` for the `interval` durability level (#341): the most UNSYNCED
/// record bytes that may accumulate before the background flush forces an `fdatasync`. Only consulted
/// under `--durability-level interval`. 1 MiB caps the bytes-at-risk independently of the time window,
/// so a burst that fills the budget before the timer fires still bounds the loss. The EFFECTIVE bound
/// is the smaller of the time and byte triggers.
const DEFAULT_FLUSH_MAX_BYTES: u64 = 1024 * 1024;

/// The default `--commit-gather-us`: the bounded group-commit GATHER window (#454, #472) in
/// MICROSECONDS the append actor keeps collecting commands once a drain pass already holds TWO OR
/// MORE produces (evidence of a pipelining / concurrent publisher), so that publisher's whole
/// in-flight set lands under ONE covering `fdatasync` instead of self-sizing slivers (the default
/// drain only sees what arrived during the PREVIOUS batch's fsync, so a concurrent producer was
/// committing only a few records per fsync — the bulk of the ~186x durable-produce gap, #472).
///
/// The default is `200` (microseconds), NOT `0`, so out-of-the-box durable produce batches fsyncs.
/// It is deliberately CONSERVATIVE and cannot weaken durability or change the synchronous `produce`
/// contract:
/// - I2 (ack-implies-durable) is untouched: an ack is still released only AFTER the covering
///   `commit_batch` `fdatasync` (the gather only changes which commands share that one fsync, never
///   the order of ack-vs-fsync).
/// - A SINGLE in-flight producer (send, await each ack) NEVER engages the gather: a drain pass
///   holding fewer than two produces returns immediately, so the unpipelined `produce` path keeps
///   its exact historical ack latency and its one-fsync-per-message accounting.
/// - It is far smaller than one edge-device `fdatasync` (hundreds of microseconds to low
///   milliseconds), so the window closes well before a lone fsync would have completed; it adds at
///   most ~200 us of commit latency to a BURST of concurrent produces in exchange for collapsing
///   their many fsyncs into one. This mirrors the `MySQL` `binlog_group_commit_sync_delay` /
///   `PostgreSQL` `commit_delay` precedent (tens to a few hundred microseconds). An operator may set
///   `0` to restore the byte-identical historical actor, or raise it (bounded to 1 s) for fewer,
///   larger barriers.
///
/// The window engages ONLY where there is an fsync to amortize (#1026): durability `sync` on the
/// disk backend, where an ack waits on the covering `fdatasync`. On `--storage memory` (no-op
/// syncs) or a relaxed `--durability-level` (`interval`/`async`/`none` ack on the page-cache
/// write) the actor runs as if the window were `0` — parking produces there amortizes nothing and
/// only quantizes acks to the window (measured 10x+ throughput loss). The knob itself is
/// unchanged: it configures the sync-on-disk gather.
const DEFAULT_COMMIT_GATHER_US: u64 = 200;

/// The default CoDel TARGET (ms) for `serve` (#68), aliased to the engine's default so the CLI and
/// engine stay one source of truth. `0` = DISABLED (CoDel off, the default), so a zero-config broker
/// is unchanged; an operator opts in by setting a non-zero target.
const DEFAULT_CODEL_TARGET_MS: u64 = ironbus_server::engine::DEFAULT_CODEL_TARGET_MS;
/// The default CoDel INTERVAL (ms) for `serve` (#68), aliased to the engine default. Only consulted
/// when the target is non-zero.
const DEFAULT_CODEL_INTERVAL_MS: u64 = ironbus_server::engine::DEFAULT_CODEL_INTERVAL_MS;
/// The default per-client retry-budget ratio (parts per million) for `serve` (#69), aliased to the
/// engine default. `0` = DISABLED (the default).
const DEFAULT_RETRY_BUDGET_RATIO_PER_MILLION: u64 =
    ironbus_server::engine::DEFAULT_RETRY_BUDGET_RATIO_PER_MILLION;
/// The default per-client retry-budget window (ms) for `serve` (#69), aliased to the engine default.
const DEFAULT_RETRY_BUDGET_WINDOW_MS: u64 = ironbus_server::engine::DEFAULT_RETRY_BUDGET_WINDOW_MS;
/// The default fire-and-forget token-bucket message rate (msg/s) for `serve` (#69), aliased to the
/// engine default. `0` = DISABLED (the un-credited tier is ungoverned, as today).
const DEFAULT_FIRE_AND_FORGET_MSG_RATE: u64 =
    ironbus_server::engine::DEFAULT_FIRE_AND_FORGET_MSG_RATE;
/// The default fire-and-forget token-bucket byte rate (bytes/s) for `serve` (#69), aliased to the
/// engine default. `0` = disabled.
const DEFAULT_FIRE_AND_FORGET_BYTE_RATE: u64 =
    ironbus_server::engine::DEFAULT_FIRE_AND_FORGET_BYTE_RATE;
/// The default fire-and-forget token-bucket refill granularity (ms) for `serve` (#69), aliased to the
/// engine default (100 ms).
const DEFAULT_FIRE_AND_FORGET_REFILL_MS: u64 =
    ironbus_server::engine::DEFAULT_FIRE_AND_FORGET_REFILL_MS;
/// The default `--egress-limit` for `serve` (#69, #402): `0` = the egress AIMD is OFF (inert), so a
/// zero-config broker grants the full configured consumer credit exactly as before the AIMD existed.
/// A NON-ZERO value opts in and seeds the AIMD's starting limit (the engine clamps it to `[4, 128]`;
/// `ironbus_server::engine::DEFAULT_EGRESS_LIMIT` = 16 is only the engine's internal seed when
/// enabled, NOT the CLI default).
const DEFAULT_EGRESS_LIMIT: u32 = 0;

/// The default fsync-headroom admission window in BYTES for `serve` (#378), aliased to the core
/// default (`0` = OFF). A zero-config broker is unchanged; a non-zero value is the opt-in tight RAM /
/// loss-window bound on the un-fsynced write frontier.
const DEFAULT_WAL_FSYNC_HEADROOM_BYTES: u64 =
    ironbus_core::backpressure::DEFAULT_WAL_FSYNC_HEADROOM_BYTES;

/// The default of `--consume-longpoll-ms` for `serve`: a consumer does not wait for messages
/// (`EngineConfig::consume_longpoll_ms`).
const DEFAULT_CONSUME_LONGPOLL_MS: u64 = 0;

/// The default `--default-message-ttl-ms` for `serve` (V2-M4 #549, wired by #710): `0` = OFF (the
/// tunability-safe default), so no record ever expires on read and a zero-config broker is
/// byte-identical. A NON-ZERO value opts every record of the default stream into the per-stream
/// TTL (lower-wins with any per-message `TTL1` headers-prefix TTL a producer attaches).
const DEFAULT_MESSAGE_TTL_MS_OFF: u64 = 0;

/// The default `--max-delay-ms` for `serve` (V2-M4 #555): 3 days, the `RocketMQ` 5.x timer-max
/// parity point. A publish carrying a `DLY1` delayed-delivery request over this bound is REJECTED
/// fail-closed (typed `ERR_DELAY_TOO_LONG`), never silently clamped, because an un-due record pins
/// its group cursors and thereby the retention reap floor — an unbounded schedule would pin
/// retention forever. `0` = UNBOUNDED (no cap), for deployments that accept that pin (tunability:
/// the bound is a config, with a safe default).
const DEFAULT_MAX_DELAY_MS: u64 = 259_200_000;

/// The default COUNT bound on each per-producer dedup window for `serve` (#3, #33), aliased to the
/// engine's [`ironbus_core::dedup::DEFAULT_MAX_IDS`] so the CLI and engine default are one source of
/// truth. Dedup is OFF by default and activates per-producer only when a publish carries a `msg_id`;
/// this only SIZES the window when it does (the most `(msg_id, offset)` entries one producer keeps).
const DEFAULT_DEDUP_MAX_IDS: usize = ironbus_core::dedup::DEFAULT_MAX_IDS;

/// The default TIME bound on each per-producer dedup window for `serve` (#3, #33), in MILLISECONDS:
/// the engine's [`ironbus_core::dedup::DEFAULT_WINDOW_NANOS`] (2 minutes) converted to ms, so the CLI
/// and engine default stay one source of truth. `0` disables the time bound (only the count bound
/// applies). Monotonic time, so an NTP step never mis-expires the window.
const DEFAULT_DEDUP_WINDOW_MS: u64 = ironbus_core::dedup::DEFAULT_WINDOW_NANOS / 1_000_000;

/// The default cap on the NUMBER of distinct per-producer dedup windows for `serve` (#33), aliased to
/// the engine's [`ironbus_core::dedup::DEFAULT_MAX_PRODUCERS`] so the CLI and engine default stay one
/// source of truth. The `producer_id` is wire-supplied, so this caps the TOTAL dedup memory: a fresh
/// `producer_id` over the cap evicts the least-recently-active window. Floored to 1 by the engine.
const DEFAULT_DEDUP_MAX_PRODUCERS: usize = ironbus_core::dedup::DEFAULT_MAX_PRODUCERS;

/// The default cap on concurrently-PREPARED transactional half messages (#909), sourced from the
/// engine's [`ironbus_core::txn::DEFAULT_MAX_PREPARED`] so the CLI and engine default stay one source of
/// truth. The `txn_id` is wire-supplied, so this caps the resident prepared-payload RAM the refuse-to-
/// boot guard charges; `edge-tiny` lowers it (each slot is a maximal frame). Floored to 1 by the engine.
const DEFAULT_MAX_PREPARED: usize = ironbus_core::txn::DEFAULT_MAX_PREPARED;

/// How long a transaction can be open before the broker rolls it back (#640).
const DEFAULT_TXN_TIMEOUT_MS: u64 = ironbus_core::txn::DEFAULT_TXN_TIMEOUT_MS;

/// The disk-full overflow policy parsed from `serve --disk-full-policy` (#82). A platform-neutral,
/// `Copy` mirror of the engine's policy enum, so it lives in the (non-Unix-gated) `ServeConfig` and
/// is validated on every platform; the Unix on-disk path maps it to the engine's `DiskFullPolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DiskFullPolicyArg {
    /// Refuse a message for which there is no room (the default).
    DropNew,
    /// Delete the oldest messages to make room for it.
    DropOldest,
}

impl DiskFullPolicyArg {
    /// Parses the `--disk-full-policy` flag value, accepting `drop-new` or `drop-oldest`.
    fn parse(value: &str) -> Option<DiskFullPolicyArg> {
        match value {
            "drop-new" => Some(DiskFullPolicyArg::DropNew),
            "drop-oldest" => Some(DiskFullPolicyArg::DropOldest),
            _ => None,
        }
    }

    /// The flag/log spelling of this policy, the inverse of [`DiskFullPolicyArg::parse`]. `DropNew`
    /// returns the [`DEFAULT_DISK_FULL_POLICY`] string so the default constant stays the single
    /// source of truth for that name; used to supply a profile's policy as a resolvable default and
    /// to render it in the materialized-config log.
    fn as_str(self) -> &'static str {
        match self {
            DiskFullPolicyArg::DropNew => DEFAULT_DISK_FULL_POLICY,
            DiskFullPolicyArg::DropOldest => "drop-oldest",
        }
    }
}

/// The named-stream STORAGE MODE parsed from `serve --storage-mode` (#597). A platform-neutral,
/// `Copy` mirror of the engine's [`ironbus_storage::shared_wal::StorageMode`], mirroring
/// [`DiskFullPolicyArg`]'s flag-enum pattern.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StorageModeArg {
    /// Every named stream is its OWN log under `streams/<hex>/` (the default, byte-for-byte).
    PerStream,
    /// MANY named streams share ONE tagged commit log under `shared-wal/` (#597): the
    /// high-stream-count density fallback, trading per-stream resilience isolation and per-stream
    /// retention for one segment set + one fsync across all streams. Opt-in; layout-bound
    /// (mode-mismatched data dirs are refused fail-closed at open).
    SharedWal,
}

impl StorageModeArg {
    /// Parses the `--storage-mode` flag value, accepting `per-stream` or `shared-wal`.
    fn parse(value: &str) -> Option<StorageModeArg> {
        match value {
            "per-stream" => Some(StorageModeArg::PerStream),
            "shared-wal" => Some(StorageModeArg::SharedWal),
            _ => None,
        }
    }

    /// The flag/log spelling of this mode, the inverse of [`StorageModeArg::parse`]; `PerStream`
    /// returns [`DEFAULT_STORAGE_MODE`] so the default constant stays the single source of truth.
    fn as_str(self) -> &'static str {
        match self {
            StorageModeArg::PerStream => DEFAULT_STORAGE_MODE,
            StorageModeArg::SharedWal => "shared-wal",
        }
    }

    /// The engine-side [`ironbus_storage::shared_wal::StorageMode`] this flag selects. Platform-neutral
    /// (like `as_str`): the cross-platform serve-flags parser calls it to resolve the append-shard
    /// count against the storage mode (#811, the shared-WAL-cannot-shard guard), and the Unix
    /// engine-open path (`open_engine_with`) calls it too — so it is used on every platform.
    fn to_engine(self) -> ironbus_storage::shared_wal::StorageMode {
        match self {
            StorageModeArg::PerStream => ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
            StorageModeArg::SharedWal => ironbus_storage::shared_wal::StorageMode::SharedWal,
        }
    }
}

/// The durability LEVEL parsed from `serve --durability-level` (#341, #379). A platform-neutral,
/// `Copy` mirror of the engine's [`ironbus_server::engine::DurabilityLevel`], so it lives in the
/// (non-Unix-gated) [`ServeConfig`] and is parsed/validated on EVERY platform; the Unix on-disk path
/// maps it to the engine enum. The default is [`DurabilityLevelArg::Sync`], the only power-loss-safe
/// level (ack-implies-durable, I2, zero acked loss): an operator who passes no `--durability-level`
/// keeps the historical durable broker. The relaxed levels are strictly opt-in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DurabilityLevelArg {
    /// The DEFAULT, power-loss-safe level: ack only after the covering `fdatasync` (I2).
    Sync,
    /// OPT-IN, bounded-loss: ack on page-cache write, forced `fdatasync` on the flush window.
    Interval,
    /// OPT-IN, unbounded-until-next-sync loss: ack on page-cache write, opportunistic fsync only.
    /// Gated behind `--async-loss-ack`.
    Async,
    /// OPT-IN, the largest loss window: like `async` with no periodic fsync. Gated behind
    /// `--async-loss-ack`.
    None,
}

impl DurabilityLevelArg {
    /// Parses the `--durability-level` flag value, accepting `sync`, `interval`, `async`, or `none`.
    fn parse(value: &str) -> Option<DurabilityLevelArg> {
        match value {
            "sync" => Some(DurabilityLevelArg::Sync),
            "interval" => Some(DurabilityLevelArg::Interval),
            "async" => Some(DurabilityLevelArg::Async),
            "none" => Some(DurabilityLevelArg::None),
            _ => None,
        }
    }

    /// The flag/log spelling of this level, the inverse of [`DurabilityLevelArg::parse`]. `Sync`
    /// returns the [`DEFAULT_DURABILITY_LEVEL`] string so the default constant stays the single
    /// source of truth for that name; used as a resolvable default and in the materialized-config log.
    fn as_str(self) -> &'static str {
        match self {
            DurabilityLevelArg::Sync => DEFAULT_DURABILITY_LEVEL,
            DurabilityLevelArg::Interval => "interval",
            DurabilityLevelArg::Async => "async",
            DurabilityLevelArg::None => "none",
        }
    }

    /// Whether this level WAIVES I2 (ack no longer implies durable): true for every relaxed level,
    /// false for `sync`. Drives the loud startup warning and the materialized-config power-loss-safe
    /// flag.
    fn waives_i2(self) -> bool {
        !matches!(self, DurabilityLevelArg::Sync)
    }

    /// Whether selecting this level REQUIRES the explicit `--async-loss-ack` data-loss acknowledgement
    /// to boot (the none/async safety gate, #49/#379): the UNBOUNDED-loss levels `async` and `none`.
    /// `sync` needs no ack; `interval`'s loss is bounded by the operator-chosen window, so it is opt-in
    /// but not gated behind the data-loss flag.
    fn requires_loss_ack(self) -> bool {
        matches!(self, DurabilityLevelArg::Async | DurabilityLevelArg::None)
    }
}

/// The compression CODEC parsed from `serve --compression` (#12, #387, wired by #430). A
/// platform-neutral, `Copy` mirror of [`ironbus_core::compress::Codec`], so it lives in the
/// (non-Unix-gated) [`ServeConfig`] and is parsed/validated on EVERY platform. The default is
/// [`CompressionArg::Lz4`] (the ADR-0003 pure-Rust default codec). The resolved value is threaded
/// into `EngineConfig::compression` by `open_disk_engine`, so the write path stores what the
/// materialized-config line echoes. The opt-in `zstd` codec is deferred per ADR-0003 and is not
/// accepted on the default build.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CompressionArg {
    /// No compression: every record is stored raw, byte-for-byte the historical layout.
    None,
    /// LZ4 block compression via the pure-Rust `lz4_flex` codec (the ADR-0003 default).
    Lz4,
}

impl CompressionArg {
    /// Parses the `--compression` flag value, accepting `none` or `lz4`. `zstd` is intentionally
    /// REJECTED on the default build (it is the opt-in feature, deferred per ADR-0003), so an
    /// operator who asks for it gets a clear usage error rather than a silent fallback.
    fn parse(value: &str) -> Option<CompressionArg> {
        match value {
            "none" => Some(CompressionArg::None),
            "lz4" => Some(CompressionArg::Lz4),
            _ => None,
        }
    }

    /// The flag/log spelling of this codec, the inverse of [`CompressionArg::parse`]. `Lz4` returns
    /// the [`DEFAULT_COMPRESSION`] string so the default constant stays the single source of truth
    /// for that name; used to render it in the materialized-config log.
    fn as_str(self) -> &'static str {
        match self {
            CompressionArg::None => "none",
            CompressionArg::Lz4 => DEFAULT_COMPRESSION,
        }
    }
}

/// The storage BACKEND parsed from `serve --storage` (#443). A platform-neutral `Copy` enum, so it
/// lives in the (non-Unix-gated) [`ServeConfig`] and is parsed/validated on EVERY platform; only the
/// Unix serve path opens an engine over it. The default is [`StorageArg::Disk`], the durable on-disk
/// store: a broker that passes no `--storage` is byte-for-byte the historical broker. `memory` runs
/// the SAME engine and the SAME `EngineConfig` over [`ironbus_storage::fs::EphemeralFs`] (the
/// single-image in-RAM filesystem, #492 — no `durable` shadow, so RSS is ~1x the cap, not ~2x):
/// NO files, NO fsync, and explicitly NO power-loss or restart durability, for hot-path fan-out,
/// spill-to-RAM buffering, and test rigs where flash wear or fsync latency is the binding
/// constraint. It is gated behind the explicit `--ephemeral-loss-ack` consent and a non-zero
/// `--max-total-bytes` (see `validate_storage`), so an ephemeral broker is never reachable by
/// accident. An unknown value is a usage error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StorageArg {
    /// The DEFAULT durable on-disk store rooted at `--data-dir` (byte-for-byte unchanged behavior).
    Disk,
    /// OPT-IN ephemeral in-memory store: the same engine over `EphemeralFs` (#492), no files, no
    /// fsync; a clean stop or crash loses every acked message by contract. Gated behind
    /// `--ephemeral-loss-ack` and an explicit `--max-total-bytes`.
    Memory,
}

impl StorageArg {
    /// Parses the `--storage` flag value, accepting `disk` or `memory`.
    fn parse(value: &str) -> Option<StorageArg> {
        match value {
            "disk" => Some(StorageArg::Disk),
            "memory" => Some(StorageArg::Memory),
            _ => None,
        }
    }

    /// The flag/log spelling of this backend, the inverse of [`StorageArg::parse`]. `Disk` returns
    /// the [`DEFAULT_STORAGE`] string so the default constant stays the single source of truth for
    /// that name; used as a resolvable default and in the materialized-config log (the #443
    /// machine-checkable `storage=` echo: an operator cannot mistake a tmpfs mount for durable
    /// storage, nor an ephemeral broker for a durable one).
    fn as_str(self) -> &'static str {
        match self {
            StorageArg::Disk => DEFAULT_STORAGE,
            StorageArg::Memory => "memory",
        }
    }
}

/// The schema version of the compiled-in named profiles (#87). It is BUMPED whenever any
/// profile's knob VALUES change, so that a profile content change is a visible, versioned event
/// rather than a silent fleet-wide behavior drift across an upgrade. It is recorded in the
/// materialized-config startup log next to the active profile, so an operator can read exactly
/// which profile schema a running broker was compiled against. A bump is a documented
/// breaking-change CHANGELOG entry (the `balanced` row is also the shipped default set, so a
/// change to it is a default change too). Starts at 1: the values frozen in `docs/CONFIG.md`
/// section 6.
const PROFILE_SCHEMA_VERSION: u32 = 1;

/// A compiled-in named tuning profile (#87): a coherent group of knob values applied FIRST, then
/// overridden by any explicit env var or flag (so the effective precedence is profile < env <
/// flag, [`docs/CONFIG.md`](../../../docs/CONFIG.md) section 2). Profiles are baked into the static
/// binary so an offline edge device selects one with no external fetch, and are VERSIONED by
/// [`PROFILE_SCHEMA_VERSION`] so a content change is never silent.
///
/// A profile NEVER sets `data_dir` or any network/TLS key (those are environment-specific): it sets
/// only the storage / backpressure / delivery tuning knobs in [`ProfilePreset`]. `balanced` is the
/// DEFAULT and is exactly the compiled-in `DEFAULT_*` constant set, so `serve` with no `--profile`
/// (and no env/flag override) behaves byte-identically to a broker that predates this flag.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Profile {
    /// Small RAM ceiling and flash gentleness for an unattended, battery-less ARM box (the
    /// `EDGE_SEGMENT_BYTES` 8 MiB segment, tight per-connection credits, few connections/groups,
    /// `drop-new`). Cross-referenced byte-for-byte against the `tiny` table in
    /// `docs/EDGE_CONSTRAINTS.md`; its steady-state RAM sums well under the 64 MiB edge ceiling.
    EdgeTiny,
    /// THE default: exactly the shipped compiled-in `DEFAULT_*` constants, so a zero-config broker
    /// starts on `balanced`. NOT edge-safe (256 conns * 8 MiB is ~2 GiB worst case), which is
    /// precisely why `edge-tiny` exists.
    Balanced,
    /// Wide buffers for a multi-core hub: large 256 MiB segments, wide credits and in-flight window,
    /// more connections/groups, a deeper checkpoint interval, and `drop-oldest` so a burst prefers
    /// spill-then-reclaim over rejecting the producer.
    Throughput,
}

impl Profile {
    /// The DEFAULT profile when no `--profile` (and no `IRONBUS_PROFILE`) is given: `balanced`, the
    /// shipped compiled-in default set, so existing zero-config behavior is unchanged.
    const DEFAULT: Profile = Profile::Balanced;

    /// Parses the `--profile` / `IRONBUS_PROFILE` value into a [`Profile`]. An unknown name returns
    /// `None`; the caller turns that into a usage error (exit 1) naming the accepted values.
    fn parse(value: &str) -> Option<Profile> {
        match value {
            "edge-tiny" => Some(Profile::EdgeTiny),
            "balanced" => Some(Profile::Balanced),
            "throughput" => Some(Profile::Throughput),
            _ => None,
        }
    }

    /// The stable wire/log name of this profile, the inverse of [`Profile::parse`], used in the
    /// materialized-config log so an operator reads back exactly the selectable name.
    fn name(self) -> &'static str {
        match self {
            Profile::EdgeTiny => "edge-tiny",
            Profile::Balanced => "balanced",
            Profile::Throughput => "throughput",
        }
    }

    /// The compiled-in preset (the coherent knob values) for this profile. The values are the
    /// `docs/CONFIG.md` section 6 table, cross-checked against `docs/EDGE_CONSTRAINTS.md` for
    /// `edge-tiny`; a test asserts each field, so a drift between this code and the doc fails CI.
    fn preset(self) -> ProfilePreset {
        match self {
            Profile::EdgeTiny => EDGE_TINY_PRESET,
            Profile::Balanced => BALANCED_PRESET,
            Profile::Throughput => THROUGHPUT_PRESET,
        }
    }
}

/// The coherent group of tuning-knob values a named [`Profile`] sets (#87). Each field is the
/// per-knob DEFAULT that profile contributes; an explicit env var or flag for the same knob still
/// overrides it (profile < env < flag), because the resolver passes the preset value where it would
/// otherwise pass the compiled `DEFAULT_*` constant. A preset NEVER carries `data_dir` or any
/// network/TLS material: those are environment-specific and stay outside the profile surface.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ProfilePreset {
    /// `storage.segment_size` (`--max-segment-bytes`).
    max_segment_bytes: u64,
    /// `backpressure.consumer_credit` (`--consumer-credit`).
    consumer_credit: u32,
    /// `backpressure.consumer_credit_bytes` (`--consumer-credit-bytes`).
    consumer_credit_bytes: u64,
    /// `backpressure.max_connections` (`--max-connections`).
    max_connections: usize,
    /// `backpressure.max_groups` (`--max-groups`).
    max_groups: usize,
    /// `backpressure.max_streams` (`--max-streams`): the cap on resident NAMED streams (#863).
    /// `edge-tiny` LOWERS it (a tiny node should pin few logs); `balanced`/`throughput` mirror their
    /// group budgets. `0` = unlimited.
    max_streams: usize,
    /// `backpressure.max_open_streams` (`--max-open-streams`): the OPEN (fd-resident) NAMED-stream
    /// hot-set LRU cap (#565). Bounds resident fds/buffers to the hot working set, closing + reopening
    /// per-stream logs on demand; ORTHOGONAL to `max_streams` (which bounds how many streams may
    /// EXIST). `edge-tiny` LOWERS it (a tiny node keeps few logs open); `balanced`/`throughput` mirror
    /// their group budgets. `0` = unlimited (never evict).
    max_open_streams: usize,
    /// `backpressure.max_in_flight` (`--max-in-flight`).
    max_in_flight: u32,
    /// `backpressure.disk_full_policy` (`--disk-full-policy`).
    disk_full_policy: DiskFullPolicyArg,
    /// `delivery.checkpoint_interval` (`--checkpoint-interval`).
    checkpoint_interval: u64,
    /// `delivery.visibility_timeout_ms` (`--visibility-timeout-ms`).
    visibility_ms: u64,
    /// `delivery.max_deliver` (`--max-deliver`).
    max_deliver: u32,
    /// `resources.ram_ceiling_bytes` (`--ram-ceiling-bytes`): the refuse-to-boot RAM ceiling (#115).
    /// `0` = UNSET (the guard is off) for `balanced`/`throughput`; `edge-tiny` sets the 64 MiB ceiling.
    ram_ceiling_bytes: u64,
    /// `dedup.max_ids` (`--dedup-max-ids`): the per-producer dedup window depth. `edge-tiny` LOWERS it
    /// (#878) so the charged dedup RAM term fits under its 64 MiB ceiling; `balanced`/`throughput` use
    /// the shipped default.
    dedup_max_ids: usize,
    /// `dedup.max_producers` (`--dedup-max-producers`): the cap on concurrently-tracked dedup windows.
    /// `edge-tiny` LOWERS it (#878) for the same reason.
    dedup_max_producers: usize,
    /// `txn.max_prepared` (`--max-prepared`): the cap on concurrently-PREPARED transactional half
    /// messages (#909). Each prepared half message buffers a full producer-controlled record in RAM,
    /// so `edge-tiny` LOWERS it (each slot is a maximal frame) to a handful so the guard's term-7
    /// charge fits its 64 MiB ceiling; `balanced`/`throughput` use the shipped default.
    max_prepared: usize,
    /// `txn.max_prepared_bytes` (`--max-prepared-bytes`): the OPTIONAL exact resident-byte budget for
    /// prepared half messages (#958). `0` = OFF (only the count cap binds) — every shipped preset leaves
    /// it off, so it is a purely opt-in tightening an operator sets by flag/env.
    max_prepared_bytes: u64,
}

/// The `edge-tiny` preset: `docs/CONFIG.md` section 6, identical to the `tiny` table in
/// `docs/EDGE_CONSTRAINTS.md`. 8 MiB segments, 8 / 256 KiB consumer credits, 32 connections, 64
/// groups, 256 in-flight, `drop-new`, 1024 checkpoint, 30 s visibility, 5 max-deliver.
const EDGE_TINY_PRESET: ProfilePreset = ProfilePreset {
    max_segment_bytes: 8 * 1024 * 1024,
    consumer_credit: 8,
    consumer_credit_bytes: 256 * 1024,
    max_connections: 32,
    max_groups: 64,
    // LOWERED named-stream cap (#863): a tiny edge node should pin only a handful of logs (each a
    // distinct fd/inode/buffer set), so 64 named streams — matching its group budget — is the bound.
    max_streams: 64,
    // LOWERED open-stream hot-set cap (#565): a tiny edge node keeps only a small working set of logs
    // OPEN at once (each an fd + buffers), evicting + reopening the rest on demand. Matching its
    // `max_streams` bound (64) keeps every allowed stream resident while still capping resident fds.
    max_open_streams: 64,
    max_in_flight: 256,
    disk_full_policy: DiskFullPolicyArg::DropNew,
    checkpoint_interval: 1024,
    visibility_ms: 30_000,
    max_deliver: 5,
    // The 64 MiB tiny-edge RAM ceiling (#115): with the edge-tiny knobs above the worst-case
    // bounded-buffer footprint is ~26 MiB (incl. the #878 dedup term below), so the refuse-to-boot
    // guard lets edge-tiny boot, and a blown-up cap override (e.g. a server-sized --max-connections,
    // or restoring the default dedup caps) is provably refused.
    ram_ceiling_bytes: EDGE_TINY_RAM_CEILING,
    // LOWERED dedup caps (#878): the shipped defaults (4096 * 100_000) imply ~269 GiB of worst-case
    // dedup windows (each id stored twice, ~704 B/entry), which the guard now charges and would refuse
    // under 64 MiB. 64 producers * 256 ids is ~11 MiB of dedup RAM — bounded for a tiny edge node,
    // leaving comfortable headroom under the 64 MiB ceiling alongside the ~15 MiB buffers and any store.
    dedup_max_ids: 256,
    dedup_max_producers: 64,
    // LOWERED prepared cap (#909): the shipped default (65_536) implies ~1 TiB of buffered half-message
    // payloads in the worst case (each a maximal ~16 MiB frame), which the guard now charges (term 7) and
    // would refuse under 64 MiB. A tiny edge node runs few concurrent transactions, so 2 prepared slots
    // (~32 MiB) is a bounded ceiling that still leaves headroom under 64 MiB alongside the other terms.
    max_prepared: 2,
    // The exact byte budget is OFF by default (#958): edge-tiny already fits via the lowered count cap
    // above, so the byte budget stays a purely opt-in tightening an operator may add.
    max_prepared_bytes: 0,
};

/// The `balanced` preset: THE default, and EXACTLY the compiled-in `DEFAULT_*` constant set, so a
/// zero-config broker (no profile, env, or flag) is byte-identical to one that predates `--profile`.
/// Each field is written as the `DEFAULT_*` constant so the two cannot drift; a test asserts they
/// are equal. `docs/CONFIG.md` section 6: 64 MiB segments, 64 / 8 MiB credits, 256 connections,
/// 1024 groups, 1024 in-flight, `drop-new`, 1024 checkpoint, 30 s visibility, 5 max-deliver.
const BALANCED_PRESET: ProfilePreset = ProfilePreset {
    max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
    consumer_credit: DEFAULT_CONSUMER_CREDIT,
    consumer_credit_bytes: DEFAULT_CONSUMER_CREDIT_BYTES,
    max_connections: DEFAULT_MAX_CONNECTIONS,
    max_groups: DEFAULT_MAX_GROUPS,
    max_streams: DEFAULT_MAX_STREAMS,
    max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
    max_in_flight: DEFAULT_MAX_IN_FLIGHT,
    disk_full_policy: DiskFullPolicyArg::DropNew,
    checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
    visibility_ms: DEFAULT_VISIBILITY_MS,
    max_deliver: DEFAULT_MAX_DELIVER,
    // `balanced` leaves the RAM guard OFF (server-sized defaults are far over 64 MiB by design), so a
    // zero-config broker is byte-identical to one that predates `--ram-ceiling-bytes`.
    ram_ceiling_bytes: DEFAULT_RAM_CEILING_BYTES,
    // `balanced` IS the default knob set, so its dedup caps are the shipped defaults (with the guard
    // off, their ~269 GiB worst case is not charged against any ceiling).
    dedup_max_ids: DEFAULT_DEDUP_MAX_IDS,
    dedup_max_producers: DEFAULT_DEDUP_MAX_PRODUCERS,
    // `balanced` IS the default knob set, so it keeps the shipped prepared cap (with the guard off, its
    // ~1 TiB worst case is not charged against any ceiling).
    max_prepared: DEFAULT_MAX_PREPARED,
    // Byte budget OFF (#958): `balanced` is the zero-config default, so only the count cap binds.
    max_prepared_bytes: 0,
};

/// The `throughput` preset: `docs/CONFIG.md` section 6, wide buffers for a multi-core hub. 256 MiB
/// segments, 512 / 64 MiB credits, 1024 connections, 4096 groups, 8192 in-flight, `drop-oldest`,
/// 4096 checkpoint, 30 s visibility, 5 max-deliver. CONFIG.md fixes every value here, so no
/// throughput knob had to be chosen freely.
const THROUGHPUT_PRESET: ProfilePreset = ProfilePreset {
    max_segment_bytes: 256 * 1024 * 1024,
    consumer_credit: 512,
    consumer_credit_bytes: 64 * 1024 * 1024,
    max_connections: 1024,
    max_groups: 4096,
    max_streams: 4096,
    max_open_streams: 4096,
    max_in_flight: 8192,
    disk_full_policy: DiskFullPolicyArg::DropOldest,
    checkpoint_interval: 4096,
    visibility_ms: 30_000,
    max_deliver: 5,
    // `throughput` is a multi-core hub, not an edge node, so the RAM guard is OFF: its wide buffers
    // are intentionally over 64 MiB and an operator on a hub sizes RAM out of band.
    ram_ceiling_bytes: DEFAULT_RAM_CEILING_BYTES,
    // A hub sizes RAM out of band (guard off), so it keeps the shipped default dedup caps.
    dedup_max_ids: DEFAULT_DEDUP_MAX_IDS,
    dedup_max_producers: DEFAULT_DEDUP_MAX_PRODUCERS,
    // A hub sizes RAM out of band (guard off), so it keeps the shipped default prepared cap.
    max_prepared: DEFAULT_MAX_PREPARED,
    // Byte budget OFF (#958): a hub sizes RAM out of band, so only the count cap binds.
    max_prepared_bytes: 0,
};

/// The smallest segment size cap `serve` accepts: below this, segments proliferate
/// pathologically (one record each), so reject it as a misconfiguration.
const MIN_MAX_SEGMENT_BYTES: u64 = 4096;

/// The default visibility timeout for `serve` (30 s, matching the lease default).
const DEFAULT_VISIBILITY_MS: u64 = 30_000;

/// The default `/healthz` liveness HYSTERESIS WINDOW for `serve` (#95), in milliseconds: `/healthz`
/// flips to 503 only after the broker's accept loop has gone this long with no progress tick, so a
/// slow-but-progressing fsync never fails liveness and an idle (but ticking) loop stays healthy. `0`
/// DISABLES the watchdog (`/healthz` is then a static 200 while up). 10 s matches the #95 spec.
const DEFAULT_HEALTH_LIVENESS_WINDOW_MS: u64 = 10_000;

/// The default APPEND-ACTOR WEDGE-WATCHDOG bound for `serve` (#862), in milliseconds: a durability
/// `fdatasync` that hangs (a failing eMMC, a stalled overlay/networked FS, brownout-stuck flash) blocks
/// the single append actor forever, and the accept-loop liveness beacon is decoupled (#95) so `/healthz`
/// would stay green while the whole produce path is wedged and `/readyz` would hang behind the stuck
/// fsync. Once an in-flight batch overruns this bound, `/healthz` AND `/readyz` flip to 503 so an
/// orchestrator restarts the node. `0` DISABLES the watchdog. 30 s is far above any legitimate
/// slow-but-progressing fsync, so it never false-trips a merely slow disk.
const DEFAULT_ACTOR_WATCHDOG_BOUND_MS: u64 = 30_000;

/// The default graceful-shutdown DRAIN TIMEOUT for `serve` (#637), in milliseconds: on a SIGTERM the
/// broker flips `/readyz` to 503, then drains in-flight work (flush + checkpoint), and force-exits if
/// the drain has not finished within this window — so an orchestrated stop (k8s `terminationGracePeriod`)
/// never hangs. 30 s sits comfortably under the common 30 s/60 s orchestration grace defaults while
/// giving a busy broker time to flush. `0` waits indefinitely (the historical unbounded drain).
const DEFAULT_DRAIN_TIMEOUT_MS: u64 = 30_000;

/// The default lease hard cap for `serve` (5 minutes). The effective cap is the larger of
/// this and the visibility timeout, so it is never below one redelivery window.
const DEFAULT_HARD_CAP_MS: u64 = 300_000;

/// The default max delivery attempts before a poison message is dead-lettered.
const DEFAULT_MAX_DELIVER: u32 = 5;
/// The default cursor-checkpoint interval for the `serve` engine: at most this many messages
/// are redelivered after an abrupt crash (a clean disconnect flushes the cursor sooner).
const DEFAULT_CHECKPOINT_INTERVAL: u64 = 1024;
/// The default escalating nack backoff schedule (nanoseconds), indexed by delivery attempt and
/// clamped to the last entry: 100 ms, 500 ms, 2 s, 10 s, 30 s. Applied when a nack carries no
/// explicit delay, so a flapping consumer backs off instead of hot-looping a retry.
#[cfg(unix)]
const DEFAULT_NACK_BACKOFF_NANOS: [u64; 5] = [
    100_000_000,
    500_000_000,
    2_000_000_000,
    10_000_000_000,
    30_000_000_000,
];

/// Frozen exit codes (subset in use for these verbs), per issue #91.
const EXIT_USAGE: u8 = 1;
const EXIT_UNREACHABLE: u8 = 5;
const EXIT_INTERNAL: u8 = 70;
/// The data directory (or path) an offline verb was pointed at does not exist.
const EXIT_NOT_FOUND: u8 = 2;
/// Handled corruption / a structured-but-degraded result: an inspection verb (`scrub`, or
/// `repair` reporting what it did) RAN TO COMPLETION and reported one or more real
/// data-loss spans (a corruption skip, reason other than the expected torn tail). The
/// command succeeded at its job; the non-zero code communicates the degraded finding, not a
/// failure. A clean run, AND a run whose only skip is an expected `TornTail` brownout
/// truncation, stays `0`. This is the exit-code-3 gate frozen in `docs/CLI_CONTRACT.md`,
/// reusing the loss report's data-loss-vs-torn-tail boundary (`ReasonCode::is_data_loss`).
const EXIT_HANDLED_CORRUPTION: u8 = 3;
/// An offline verb found the data directory structurally corrupt (a broken segment chain
/// or an undecodable header), distinct from a clean torn tail it can still read past. This
/// is the BLOCKED case (the command could not finish), distinct from exit 3 (the command
/// FINISHED and reported the damage).
const EXIT_CORRUPT: u8 = 4;

/// A command-line failure, mapped to a frozen exit code by [`main`].
#[derive(Debug)]
enum CliError {
    /// Bad or missing arguments (exit 1).
    Usage(String),
    /// The broker could not be reached (exit 5).
    Unreachable(String),
    /// An internal or runtime failure, including an unsupported platform (exit 70).
    Internal(String),
    /// An offline verb's data directory does not exist (exit 2). Constructed only on Unix,
    /// where the offline verbs run; documented in the exit-code scheme on every platform.
    NotFound(String),
    /// An offline verb's data directory is structurally corrupt (exit 4). Constructed only
    /// on Unix, where the offline verbs run; documented on every platform.
    Corrupt(String),
    /// Handled corruption (exit 3): an inspection verb (`scrub`/`repair`) ran to completion
    /// and reported one or more real data-loss spans. The command SUCCEEDED at its job; the
    /// non-zero code is the degraded finding, not a failure. The structured result has already
    /// been written to stdout (human or `--json`) before this is returned; the message is the
    /// informational summary, not an alarm. Constructed only on Unix, where the verbs run;
    /// documented on every platform.
    HandledCorruption(String),
}

impl CliError {
    fn exit_code(&self) -> u8 {
        match self {
            CliError::Usage(_) => EXIT_USAGE,
            CliError::Unreachable(_) => EXIT_UNREACHABLE,
            CliError::Internal(_) => EXIT_INTERNAL,
            CliError::NotFound(_) => EXIT_NOT_FOUND,
            CliError::HandledCorruption(_) => EXIT_HANDLED_CORRUPTION,
            CliError::Corrupt(_) => EXIT_CORRUPT,
        }
    }
}

impl core::fmt::Display for CliError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            CliError::Usage(m)
            | CliError::Unreachable(m)
            | CliError::Internal(m)
            | CliError::NotFound(m)
            | CliError::HandledCorruption(m)
            | CliError::Corrupt(m) => write!(f, "{m}"),
        }
    }
}

impl From<io::Error> for CliError {
    fn from(e: io::Error) -> Self {
        CliError::Internal(format!("io error: {e}"))
    }
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    // Not locked: `serve` runs for the life of the process, and any other thread that printed would
    // wait for that long.
    let mut out = io::stdout();
    // The global `--json` flag (#579): when present, EVERY command emits the single frozen
    // envelope (`ironbus.cli.v1`) instead of its human output, and an error is reported AS the
    // envelope on stdout (so a script reads one stream). When absent the dispatch and output are
    // byte-identical to before — `run` is called exactly as it always was.
    let (rest, json) = json_envelope::strip_global_json(&args);
    if json {
        return main_json(&rest, &mut out);
    }
    let code = match run(&args, &mut out) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            // Not `eprintln!`: `serve` may end while nobody reads its standard error.
            let mut err = ironbus_server::obs::LogWriter::default();
            let _ = writeln!(err, "error: {e}");
            if let CliError::Usage(_) = e {
                let _ = writeln!(err, "{}", help::hint(&args));
            }
            ExitCode::from(e.exit_code())
        }
    };
    ironbus_server::obs::flush_log();
    code
}

/// Runs the dispatch with the global `--json` envelope active: the command's normal human output is
/// captured into a buffer and wrapped in the frozen success envelope, or, on failure, the frozen
/// error envelope (carrying the stable `kind` + `exit_code`) is emitted. Either way exactly one
/// envelope is written to stdout and the frozen exit code is returned. `rest` is `args` with the
/// global `--json` already stripped.
fn main_json(rest: &[String], out: &mut impl Write) -> ExitCode {
    let mut captured: Vec<u8> = Vec::new();
    let outcome = run(rest, &mut captured);
    ironbus_server::obs::flush_log();
    match outcome {
        Ok(()) => {
            let text = String::from_utf8_lossy(&captured);
            let envelope = json_envelope::success_envelope(&text);
            // A write failure to the real stdout is an io error -> internal (70), reported plainly
            // (we cannot emit a clean envelope if stdout itself is broken).
            if let Err(e) = writeln!(out, "{envelope}") {
                eprintln!("error: io error: {e}");
                return ExitCode::from(EXIT_INTERNAL);
            }
            ExitCode::SUCCESS
        }
        Err(e) => {
            let envelope = json_envelope::error_envelope(&e);
            let _ = writeln!(out, "{envelope}");
            ExitCode::from(e.exit_code())
        }
    }
}

/// Parses `args` (without the program name) and dispatches the subcommand, writing normal
/// output to `out`.
///
/// # Errors
/// Returns a [`CliError`] for a usage problem, an unreachable broker, or a runtime failure.
fn run(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let (cmd, rest) = args
        .split_first()
        .ok_or_else(|| CliError::Usage("no command given".to_string()))?;
    if help::is_wanted(rest) {
        if let Some(page) = help::page(cmd) {
            write!(out, "{page}")?;
            return Ok(());
        }
    }
    let completed = context::add_data_dir(cmd, rest)?;
    let rest = completed.as_deref().unwrap_or(rest);
    #[cfg(unix)]
    let of_a_node = node_dir::look_into_files(cmd, rest)?;
    #[cfg(unix)]
    let rest = of_a_node.as_deref().unwrap_or(rest);
    match cmd.as_str() {
        "pub" => run_pub(rest, out),
        "sub" => run_sub(rest, out),
        "cumulative-ack" => run_cumulative_ack(rest, out),
        "cluster" => cluster_cmd::run_cluster(rest, out),
        "serve" => run_serve(rest, out),
        "config" => run_config(rest, out),
        "passwd" => run_passwd(rest, out),
        "admin" => run_admin(rest, out),
        "group" => groups::run_group(rest, out),
        "stream" => streams::run_stream(rest, out),
        "dlq" => dead_letters::run_dlq(rest, out),
        "peek" => run_peek(rest, out),
        "dump" => run_dump(rest, out),
        "scrub" => run_scrub(rest, out),
        "verify" => run_verify(rest, out),
        "repair" => run_repair(rest, out),
        "backup" => run_backup(rest, out),
        "restore" => run_restore(rest, out),
        "top" => top::run_top(rest, out),
        "report" => report::run_report(rest, out),
        "server" => server_check::run_server(rest, out),
        "bench" => run_bench(rest, out),
        "upgrade" => run_upgrade(rest, out),
        "rollback" => run_rollback(rest, out),
        "record-start" => run_record_start(rest, out),
        "migrate" => run_migrate(rest, out),
        "dict" => run_dict(rest, out),
        "context" => context::run_context(rest, out),
        "dev" => dev::run_dev(rest, out),
        "completion" => completion::run_completion(rest, out),
        "cheat" => completion::run_cheat(rest, out),
        "help" | "--help" | "-h" => {
            let text = match rest.first() {
                None => help::overview(),
                Some(command) => help::page(command).ok_or_else(|| unknown_command(command))?,
            };
            write!(out, "{text}")?;
            Ok(())
        }
        // A single deterministic version line. `--version`/`-V`/`version` all print the same
        // `ironbus <version>` and exit 0, so an operator (and the CI cross-build smoke, #100) can
        // identify the build with no broker, no data dir, and no socket. The version is the
        // compile-time `IRONBUS_BUILD_VERSION` if set (the rolling-release workflow stamps the
        // calendar version `YYMM.1DD.1{Build}` there) and otherwise the workspace package version from
        // Cargo's `CARGO_PKG_VERSION` (the normal dev/CI/test case). `option_env!` is read at
        // compile time and leaves `Cargo.lock` untouched, so it never breaks `cargo build
        // --locked` the way a `Cargo.toml` version bump would (the lockfile pins the workspace
        // crates at `0.0.0`).
        "version" | "--version" | "-V" => {
            let version = option_env!("IRONBUS_BUILD_VERSION").unwrap_or(env!("CARGO_PKG_VERSION"));
            writeln!(out, "ironbus {version}")?;
            Ok(())
        }
        other => Err(unknown_command(other)),
    }
}

fn unknown_command(name: &str) -> CliError {
    CliError::Usage(format!("unknown command `{name}`"))
}

/// Returns the value following `flag` at `args[*i]`, advancing `*i` past both tokens.
fn take_value(flag: &str, args: &[String], i: &mut usize) -> Result<String, CliError> {
    let value = args
        .get(*i + 1)
        .ok_or_else(|| CliError::Usage(format!("`{flag}` needs a value")))?
        .clone();
    *i += 2;
    Ok(value)
}

/// Like [`take_value`] but parses the value as a number, mapping a non-numeric value to the same
/// `` `{flag}` needs a number, got `{raw}` `` usage error every numeric `serve` flag returns. This
/// collapses the per-flag parse boilerplate to one call so the flag parser stays compact.
fn take_number<T>(flag: &str, args: &[String], i: &mut usize) -> Result<T, CliError>
where
    T: std::str::FromStr,
{
    let raw = take_value(flag, args, i)?;
    raw.parse::<T>()
        .map_err(|_| CliError::Usage(format!("`{flag}` needs a number, got `{raw}`")))
}

/// Like [`take_number`] but parses a comma-separated LIST of `u64` values (e.g. `100,500,2000`),
/// for the `--backoff-ms` schedule (#63). Whitespace around a value is tolerated; an empty list,
/// an empty element (a stray comma), or a non-numeric element is a usage error, so a typo is
/// caught before the broker opens rather than silently dropping a stage of the schedule.
fn take_number_list(flag: &str, args: &[String], i: &mut usize) -> Result<Vec<u64>, CliError> {
    let raw = take_value(flag, args, i)?;
    // Shared with the env-var path (`IRONBUS_BACKOFF_MS`, #89) via `parse_u64_list`, so the flag and
    // the env var accept exactly the same grammar and emit the same error shape (naming the source).
    parse_u64_list(flag, &raw)
}

/// Classifies a client error against the frozen exit-code scheme. A connection-level failure
/// (the broker is down, or dropped us mid-request, or no node of a cluster leads) is broker-unreachable (5); a broker that
/// answered but spoke a wrong-shape or error frame is an internal/protocol fault (70). Used
/// at every client call site so "broker down" is exit 5 whether it was down before the dial
/// or died one request into the exchange.
fn classify(addr: &str, doing: &str, e: &ClientError) -> CliError {
    let mut message = format!("{doing} broker at {addr}: {e}");
    if login::is_refused(e) {
        message.push_str(": this login may not do that");
    }
    match e {
        ClientError::Io(_) | ClientError::Closed | ClientError::NotLeader { .. } => {
            CliError::Unreachable(message)
        }
        _ => CliError::Internal(message),
    }
}

fn connect(addr: &str, login: &LoginFlags) -> Result<Client, CliError> {
    // The login, and TLS 1.3 when the active context sets `tls_ca` (verify the broker and, with a client cert,
    // present it for mTLS). Without any of that, this is the plaintext default.
    login::connect(addr, &context::resolve_client_config(addr, login)?)
}

fn run_pub(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut addr_flag: Option<String> = None;
    let mut login = LoginFlags::default();
    let mut key = String::new();
    let mut times = DeliveryTimes::default();
    let mut payload_arg: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => addr_flag = Some(take_value("--addr", args, &mut i)?),
            "--token-file" | "--user" | "--password-file" => login.take(args, &mut i)?,
            "--key" => key = take_value("--key", args, &mut i)?,
            flag @ ("--delay-ms" | "--ttl-ms") => {
                let millis = take_number(flag, args, &mut i)?;
                let time = (millis > 0).then(|| std::time::Duration::from_millis(millis));
                if flag == "--delay-ms" {
                    times.delay = time;
                } else {
                    times.ttl = time;
                }
            }
            "--" => {
                // End of options: every remaining token is the payload (at most one), so a
                // payload that begins with `--` can still be published from the argument form.
                i += 1;
                while i < args.len() {
                    if payload_arg.is_some() {
                        return Err(CliError::Usage(
                            "pub takes at most one payload argument".to_string(),
                        ));
                    }
                    payload_arg = Some(args[i].clone());
                    i += 1;
                }
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for pub")))
            }
            _ => {
                if payload_arg.is_some() {
                    return Err(CliError::Usage(
                        "pub takes at most one payload argument".to_string(),
                    ));
                }
                payload_arg = Some(args[i].clone());
                i += 1;
            }
        }
    }
    let login = login.or_from(|name| std::env::var(name).ok());
    // Payload from the argument, or from stdin if the argument is omitted.
    let payload = if let Some(p) = payload_arg {
        p.into_bytes()
    } else if login.takes_stdin() {
        return Err(CliError::Usage(
            "the login and the payload cannot both be read from stdin".to_string(),
        ));
    } else {
        let mut buf = Vec::new();
        io::stdin().read_to_end(&mut buf)?;
        buf
    };
    // Resolve the broker address with the frozen precedence flag > current-context > default (#581).
    // With no context configured this is byte-identical to the historical `DEFAULT_ADDR` behavior.
    let addr = context::resolve_addr(addr_flag.as_deref(), DEFAULT_ADDR)?;
    let headers = times.with_headers(b"");
    cmd_pub(&addr, &login, key.as_bytes(), &headers, &payload, out)
}

fn cmd_pub(
    addr: &str,
    login: &LoginFlags,
    key: &[u8],
    headers: &[u8],
    payload: &[u8],
    out: &mut impl Write,
) -> Result<(), CliError> {
    let mut client = connect(addr, login)?;
    let timestamp_ms = SystemClock::new().now_unix_millis();
    let offset = client
        .produce(&PubBody {
            flags: 0,
            timestamp_ms,
            key,
            headers,
            dedup: None,
            fire_and_forget: false,
            payload,
        })
        .map_err(|e| classify(addr, "publishing to", &e))?;
    writeln!(out, "{offset}")?;
    Ok(())
}

/// What `sub` does with each fetched message.
#[derive(Clone, Copy)]
enum Disposition {
    /// Print only; the message stays in flight and redelivers after the visibility timeout.
    Peek,
    /// Commit each message (`--ack`).
    Ack,
    /// Requeue each message for redelivery; `None` uses the broker's backoff schedule (`--nack`).
    Nack { delay_ms: Option<u64> },
    /// Drop each message without dead-lettering (`--term`).
    Term,
}

/// The chosen `sub` disposition verb (before the nack delay is known). A typed slot keeps the
/// build-the-`Disposition` match exhaustive and compiler-checked, so a verb can never be
/// silently dropped to a peek by a typo.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DispositionKind {
    Ack,
    Nack,
    Term,
}

/// Records a chosen `sub` disposition, rejecting a second one (the three are exclusive).
fn set_dispose(slot: &mut Option<DispositionKind>, kind: DispositionKind) -> Result<(), CliError> {
    if slot.is_some() {
        return Err(CliError::Usage(
            "sub takes at most one of `--ack`, `--nack`, `--term`".to_string(),
        ));
    }
    *slot = Some(kind);
    Ok(())
}

fn run_sub(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut addr_flag: Option<String> = None;
    let mut login = LoginFlags::default();
    let mut group = String::new();
    let mut max = DEFAULT_FETCH;
    let mut dispose: Option<DispositionKind> = None;
    let mut delay_ms: Option<u64> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => addr_flag = Some(take_value("--addr", args, &mut i)?),
            "--token-file" | "--user" | "--password-file" => login.take(args, &mut i)?,
            "--group" => group = take_value("--group", args, &mut i)?,
            "--max" => {
                let raw = take_value("--max", args, &mut i)?;
                max = raw
                    .parse::<u32>()
                    .map_err(|_| CliError::Usage(format!("`--max` needs a number, got `{raw}`")))?;
            }
            "--ack" => {
                set_dispose(&mut dispose, DispositionKind::Ack)?;
                i += 1;
            }
            "--nack" => {
                set_dispose(&mut dispose, DispositionKind::Nack)?;
                i += 1;
            }
            "--term" => {
                set_dispose(&mut dispose, DispositionKind::Term)?;
                i += 1;
            }
            "--delay-ms" => {
                let raw = take_value("--delay-ms", args, &mut i)?;
                delay_ms = Some(raw.parse::<u64>().map_err(|_| {
                    CliError::Usage(format!("`--delay-ms` needs a number, got `{raw}`"))
                })?);
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for sub")))
            }
            other => {
                return Err(CliError::Usage(format!(
                    "sub takes no positional arguments, got `{other}`"
                )))
            }
        }
    }
    if delay_ms.is_some() && dispose != Some(DispositionKind::Nack) {
        return Err(CliError::Usage(
            "`--delay-ms` is only valid with `--nack`".to_string(),
        ));
    }
    let disposition = match dispose {
        Some(DispositionKind::Ack) => Disposition::Ack,
        Some(DispositionKind::Nack) => Disposition::Nack { delay_ms },
        Some(DispositionKind::Term) => Disposition::Term,
        None => Disposition::Peek,
    };
    let addr = context::resolve_addr(addr_flag.as_deref(), DEFAULT_ADDR)?;
    cmd_sub(&addr, &login, &group, max, disposition, out)
}

fn cmd_sub(
    addr: &str,
    login: &LoginFlags,
    group: &str,
    max: u32,
    disposition: Disposition,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let mut client = connect(addr, login)?;
    // Join the named work-group before fetching (#9); an empty name keeps the default group.
    if !group.is_empty() {
        client
            .subscribe(group)
            .map_err(|e| classify(addr, "subscribing to", &e))?;
    }
    // Re-fetch until `max` is reached or a batch comes back empty. The per-consumer credit (#65)
    // caps a single Flow at the in-flight window, so a larger `--max` can only drain when each
    // batch is committed past: Ack and Term advance the cursor, freeing credit so the next fetch
    // serves new records. Peek and Nack do not advance (Peek keeps the records leased, Nack
    // requeues them), so re-fetching would only re-serve the same batch (under Nack, an immediate
    // redelivery storm); for those we take a single window-bounded batch and stop.
    let drains = matches!(disposition, Disposition::Ack | Disposition::Term);
    let mut total: u32 = 0;
    loop {
        let want = max - total;
        if want == 0 {
            break;
        }
        let fetched = client
            .fetch(want)
            .map_err(|e| classify(addr, "fetching from", &e))?;
        let got = u32::try_from(fetched.messages.len()).unwrap_or(u32::MAX);
        for m in &fetched.messages {
            writeln!(
                out,
                "#{} gen={} key={} payload={}",
                m.offset,
                m.generation,
                String::from_utf8_lossy(&m.key),
                String::from_utf8_lossy(&m.payload),
            )?;
            match disposition {
                Disposition::Peek => {}
                Disposition::Ack => {
                    let ok = client
                        .ack(m.offset, m.generation)
                        .map_err(|e| classify(addr, "acking to", &e))?;
                    writeln!(out, "  ack {}", if ok { "committed" } else { "fenced" })?;
                }
                Disposition::Nack { delay_ms } => {
                    let ok = client
                        .nack(m.offset, m.generation, delay_ms)
                        .map_err(|e| classify(addr, "nacking to", &e))?;
                    writeln!(out, "  nack {}", if ok { "requeued" } else { "fenced" })?;
                }
                Disposition::Term => {
                    let ok = client
                        .term(m.offset, m.generation)
                        .map_err(|e| classify(addr, "terminating on", &e))?;
                    writeln!(out, "  term {}", if ok { "dropped" } else { "fenced" })?;
                }
            }
        }
        // Nobody has read these, so they are not acknowledged. They come again when their time is over, and become dead
        // letters after a few attempts.
        for u in &fetched.unreadable {
            let m = &u.message;
            writeln!(
                out,
                "unreadable: #{} gen={} key={}: {}",
                m.offset,
                m.generation,
                String::from_utf8_lossy(&m.key),
                u.reason
            )?;
            if matches!(disposition, Disposition::Term) {
                let ok = client
                    .term(m.offset, m.generation)
                    .map_err(|e| classify(addr, "terminating on", &e))?;
                writeln!(out, "  term {}", if ok { "dropped" } else { "fenced" })?;
            }
        }
        // Surface any in-band dead-letter advisories: offsets the broker dropped as poison
        // (over MaxDeliver) and skipped from delivery (#63), so a consumer is not left silently
        // never seeing them.
        for dl in &fetched.dead_letters {
            let reason = if dl.reason == 0 {
                "max-deliver"
            } else {
                "reserved"
            };
            writeln!(out, "dead-letter offset={} reason={reason}", dl.offset)?;
        }
        // Surface any truncation advisories: the broker reset this cursor below the oldest retained
        // record because the disk-full drop-oldest policy reaped its records (#82, #84), so the
        // consumer learns it lost a span and where delivery resumed rather than silently skipping.
        for t in &fetched.truncations {
            writeln!(
                out,
                "truncated: resumed at offset {}, skipped {} record(s)",
                t.earliest_retained, t.skipped
            )?;
        }
        total = total.saturating_add(got);
        // Notices take places in an answer, too, so there can be messages after an answer that has only notices.
        let is_empty = got == 0
            && fetched.unreadable.is_empty()
            && fetched.dead_letters.is_empty()
            && fetched.truncations.is_empty();
        if is_empty || (got > 0 && !drains) {
            break;
        }
    }
    writeln!(out, "fetched {total} message(s)")?;
    Ok(())
}

/// Parses and runs `cumulative-ack`: send a BROADCAST cumulative ack (ack-all-up-to-offset, #288)
/// for a group, committing its cursor up to the exclusive `--up-to` offset in one move.
///
/// # Errors
/// Returns [`CliError::Usage`] for a bad flag or a missing `--up-to`, [`CliError::Unreachable`] if
/// the broker is down, or [`CliError::Internal`] if the broker rejects the verb (the group is not a
/// broadcast consumer, or `--up-to` is outside the retained window).
fn run_cumulative_ack(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut addr_flag: Option<String> = None;
    let mut login = LoginFlags::default();
    let mut group = String::new();
    let mut up_to: Option<u64> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => addr_flag = Some(take_value("--addr", args, &mut i)?),
            "--token-file" | "--user" | "--password-file" => login.take(args, &mut i)?,
            "--group" => group = take_value("--group", args, &mut i)?,
            "--up-to" => up_to = Some(take_number("--up-to", args, &mut i)?),
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!(
                    "unknown flag `{flag}` for cumulative-ack"
                )))
            }
            other => {
                return Err(CliError::Usage(format!(
                    "cumulative-ack takes no positional arguments, got `{other}`"
                )))
            }
        }
    }
    let up_to = up_to
        .ok_or_else(|| CliError::Usage("cumulative-ack requires `--up-to <offset>`".to_string()))?;
    let addr = context::resolve_addr(addr_flag.as_deref(), DEFAULT_ADDR)?;
    cmd_cumulative_ack(&addr, &login, &group, up_to, out)
}

fn cmd_cumulative_ack(
    addr: &str,
    login: &LoginFlags,
    group: &str,
    up_to: u64,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let mut client = connect(addr, login)?;
    client
        .cumulative_ack(group, up_to)
        .map_err(|e| classify(addr, "cumulative-acking to", &e))?;
    let named = if group.is_empty() {
        "default group".to_string()
    } else {
        format!("group `{group}`")
    };
    writeln!(out, "cumulative ack committed {named} up to offset {up_to}")?;
    Ok(())
}

/// An injectable environment-variable lookup (#89): maps an env-var NAME to its value, or `None`
/// if it is unset. A `serve` setting reads its `IRONBUS_<FLAG>` var through this seam rather than
/// touching `std::env` directly, so a test can drive the env layer deterministically with a fixed
/// map (no global, racy process-environment mutation) while production passes a closure over the
/// real [`std::env::var`]. The precedence is flag > env > default: an explicit CLI flag overrides
/// the env var, which overrides the compiled default.
type EnvFn<'a> = dyn Fn(&str) -> Option<String> + 'a;

/// Reads the `IRONBUS_<flag>` env var for `flag` (e.g. `--data-dir` -> `IRONBUS_DATA_DIR`) through
/// the injected `env` seam, returning the raw string if set. The mapping is the flag name minus its
/// leading `--`, uppercased, with `-` -> `_`, prefixed `IRONBUS_`; documented in `docs/CLI.md`.
fn env_var_name(flag: &str) -> String {
    let base = flag
        .trim_start_matches('-')
        .replace('-', "_")
        .to_uppercase();
    format!("IRONBUS_{base}")
}

/// Resolves a STRING setting with the flag > env > default precedence: the explicit CLI `flag`
/// value if given, else the `IRONBUS_<flag>` env var if set, else `default`.
fn resolve_string(flag: &str, cli: Option<String>, env: &EnvFn<'_>, default: &str) -> String {
    cli.or_else(|| env(&env_var_name(flag)))
        .unwrap_or_else(|| default.to_string())
}

/// Resolves a setting that has a fixed set of values, with the flag > env > default precedence. A value that
/// `parse` does not know is a usage error, which names the flag or the variable that it came from.
fn resolve_choice<T>(
    flag: &str,
    cli: Option<String>,
    env: &EnvFn<'_>,
    default: &str,
    parse: fn(&str) -> Option<T>,
    expected: &str,
) -> Result<T, CliError> {
    let source = if cli.is_some() {
        flag.to_string()
    } else {
        env_var_name(flag)
    };
    let value = resolve_string(flag, cli, env, default);
    parse(&value)
        .ok_or_else(|| CliError::Usage(format!("`{source}` must be {expected}, got `{value}`")))
}

/// Resolves an OPTIONAL string setting (one with no compiled default, e.g. `--data-dir`,
/// `--health-addr`): the explicit CLI value if given, else the env var if set, else `None`.
fn resolve_opt_string(flag: &str, cli: Option<String>, env: &EnvFn<'_>) -> Option<String> {
    cli.or_else(|| env(&env_var_name(flag)))
}

/// Resolves a NUMERIC setting with the flag > env > default precedence. If the CLI flag was given
/// its already-parsed value wins; otherwise the `IRONBUS_<flag>` env var is parsed, and a
/// non-numeric env value is a usage error NAMING THE ENV VAR (e.g. ``IRONBUS_MAX_TOTAL_BYTES needs
/// a number, got `x` ``), exactly as a bad flag value names the flag; absent the env var, `default`.
fn resolve_number<T>(flag: &str, cli: Option<T>, env: &EnvFn<'_>, default: T) -> Result<T, CliError>
where
    T: std::str::FromStr,
{
    Ok(resolve_opt_number(flag, cli, env)?.unwrap_or(default))
}

/// [`resolve_number`] for a setting whose default is not a number: `None` if nobody has set it.
fn resolve_opt_number<T>(flag: &str, cli: Option<T>, env: &EnvFn<'_>) -> Result<Option<T>, CliError>
where
    T: std::str::FromStr,
{
    if cli.is_some() {
        return Ok(cli);
    }
    let name = env_var_name(flag);
    env(&name)
        .map(|raw| {
            raw.parse::<T>()
                .map_err(|_| CliError::Usage(format!("`{name}` needs a number, got `{raw}`")))
        })
        .transpose()
}

/// Resolves a comma-separated `u64` LIST setting (`--backoff-ms`) with flag > env > default. The
/// CLI list wins if given; else the `IRONBUS_BACKOFF_MS` env var is parsed with the same grammar as
/// the flag (comma-separated, whitespace-tolerant), a bad element a usage error naming the env var;
/// absent the env var, the empty list (meaning "use the built-in default schedule").
fn resolve_number_list(
    flag: &str,
    cli: Option<Vec<u64>>,
    env: &EnvFn<'_>,
) -> Result<Vec<u64>, CliError> {
    if let Some(list) = cli {
        return Ok(list);
    }
    let name = env_var_name(flag);
    match env(&name) {
        Some(raw) => parse_u64_list(&name, &raw),
        None => Ok(Vec::new()),
    }
}

/// Parses a comma-separated `u64` list (the shared `--backoff-ms` grammar), naming `source` (a flag
/// or an env var) in the error. Whitespace around an element is tolerated; an empty element (a
/// stray comma) or a non-numeric element is a usage error.
fn parse_u64_list(source: &str, raw: &str) -> Result<Vec<u64>, CliError> {
    let mut values = Vec::new();
    for part in raw.split(',') {
        let value = part.trim().parse::<u64>().map_err(|_| {
            CliError::Usage(format!(
                "`{source}` needs a comma-separated list of numbers, got `{raw}`"
            ))
        })?;
        values.push(value);
    }
    if values.is_empty() {
        return Err(CliError::Usage(format!(
            "`{source}` needs at least one number"
        )));
    }
    Ok(values)
}

/// Resolves a BOOLEAN flag with flag > env > default(false). The flag is set on the command line
/// (no value), else the `IRONBUS_<flag>` env var is read: `1`/`true` (case-insensitive) enables it,
/// `0`/`false` disables it, any other value is a usage error naming the env var; absent, `false`.
fn resolve_bool(flag: &str, cli_set: bool, env: &EnvFn<'_>) -> Result<bool, CliError> {
    if cli_set {
        return Ok(true);
    }
    let name = env_var_name(flag);
    match env(&name) {
        Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" => Ok(true),
            "0" | "false" => Ok(false),
            other => Err(CliError::Usage(format!(
                "`{name}` must be `true`/`1` or `false`/`0`, got `{other}`"
            ))),
        },
        None => Ok(false),
    }
}

/// The fully-parsed `serve` invocation: the assembled tuning config plus the connection-level
/// arguments (the bind address, the optional data dir and health address, the declared
/// `key_shared` groups, and the declared broadcast groups) that are not part of [`ServeConfig`].
#[derive(Debug)]
struct ParsedServe {
    addr: String,
    data_dir: Option<String>,
    config: ServeConfig,
    key_shared_groups: Vec<String>,
    /// The work-group names declared BROADCAST (#288): each is a group-of-one that sees every
    /// record in order, marked broadcast at open so it accepts the cumulative-ack verb. CLI-only
    /// (no env mapping), repeatable like `--key-shared-group`.
    broadcast_groups: Vec<String>,
    health_addr: Option<String>,
    /// Non-fatal config-FILE warnings (#86, #382): unknown keys downgraded by
    /// `--allow-unknown-config`, plus the coupled-set warnings (such as a byte cap with nothing that
    /// makes room again). Surfaced to the log stream by `cmd_serve`; empty with no `--config`.
    config_warnings: Vec<String>,
    /// True when the config FILE explicitly set any retention key (#86, #382): drives the
    /// coupled-set "retention requested but every limit is 0" check, which fires only on an explicit
    /// request. False with no `--config`.
    retention_requested: bool,
    /// What the broker needs to read its settings again, if there is a `--config` file.
    reload: Option<reload::Origin>,
    /// The cluster that this broker is a node of, if it is one.
    cluster: Option<ClusterConfig>,
    /// The validated cross-cluster GEO config (#623, V2-C7-I1), built from `--mirror` / `--source`. EMPTY
    /// (no geo flags) is the non-geo DEFAULT: `cmd_serve` then constructs NO geo plane, so the
    /// produce/consume/storage hot path is byte-for-byte today's broker. A non-empty config opts into the
    /// async cross-cluster mirror/source plane (this PR): the configured read-only mirrors reject client
    /// produces, and a per-origin pull loop replicates each origin into its local stream.
    geo: GeoConfig,
    /// The validated EDGE LEAF-SPOKE config (#625, V2-C7-I3), built from `--leaf-hub` + `--leaf-mirror` /
    /// `--leaf-forward`. EMPTY (no `--leaf-hub`) is the non-leaf DEFAULT: `cmd_serve` constructs NO leaf
    /// plane, so the produce/consume/storage hot path is byte-for-byte today's broker. A non-empty config
    /// opts this node into being a LEAF that dials OUTBOUND to the hub: read-side mirror bridges reject
    /// client produces (read-only) + pull the hub stream, and write-through bridges forward the leaf's
    /// local stream up to the hub.
    leaf: LeafConfig,
    /// The validated GATEWAY / SUPERCLUSTER FEDERATION config (#626, V2-C7-I4), built from
    /// `--gateway-domain` + `--gateway` + `--federate`. EMPTY (no federation flags) is the non-federated
    /// DEFAULT: `cmd_serve` constructs NO federation plane, so the produce/consume/storage hot path is
    /// byte-for-byte today's broker. A non-empty config makes this node a peer in a SYMMETRIC supercluster:
    /// its gateway SERVES its self-originated federated streams to peers AND MIRRORS peer-originated streams
    /// (read-only) FROM them, loop-safe by the origin-domain discipline. Each cluster stays independent.
    federation: FederationConfig,
    /// The leaf-hub receive-stream (#738, follow-up to #732/#734), built from `--leaf-hub-serve`. `None`
    /// (no flag) is the default: NO leaf-hub listener, byte-for-byte today's broker. `Some` makes this node
    /// a leaf HUB that ACCEPTS inbound `LeafPush` connections into the named receive-stream via the leaf
    /// [`HubPushReceiver`](ironbus_server::cluster::HubPushReceiver) — `cmd_serve` then opens the hub
    /// receive-log and starts the cross-cluster serve-accept listener for it (in addition to any federation
    /// served streams).
    leaf_hub_serve: Option<String>,
    /// The transport-security material + auth references + pre-auth `DoS` knobs (#629/#631/#633, V2-M7),
    /// resolved from the `--tls-*` / `--auth-config` / `--*-preauth-*` flags. Carried as one bundle so
    /// the (large) `ServeConfig` and its `Default` stay untouched. `cmd_serve` runs the fail-closed
    /// bind invariant against it (a non-loopback `--addr` requires TLS material AND an auth identity,
    /// validated pre-listen) and loads the identity table from it.
    transport: TransportSecurityFlags,
}

impl ParsedServe {
    /// Checks all that `serve` checks before it does anything, without doing anything.
    fn validate(&self) -> Result<(), CliError> {
        validate_serve_invocation(self, None)?;
        Ok(())
    }

    /// Whether this broker copies messages from or to other clusters.
    fn has_links(&self) -> bool {
        !(self.geo.is_empty() && self.leaf.is_empty() && self.federation.is_empty())
            || self.leaf_hub_serve.is_some()
    }
}

/// The raw transport-security flag references (#629/#631/#633), before the bind guard validates them.
/// These are PATHS and counts, not loaded material — the `StrictModes` check and the identity-table
/// load happen at `cmd_serve` (Unix, file IO), after the bind classification decides whether they are
/// even required.
#[derive(Clone, Debug, Default)]
struct TransportSecurityFlags {
    /// `--tls-cert` PEM path (the server certificate chain), or `None`. A build without the `tls` feature
    /// refuses any `--tls-*` value, because it could not deliver the encryption that such a file promises
    /// (#107).
    tls_cert: Option<String>,
    /// `--tls-key` PEM path (the server private key), or `None`. It goes together with `tls_cert`.
    tls_key: Option<String>,
    /// `--tls-client-ca` PEM path (the mTLS client-CA trust anchor), or `None`. If it is set, every client
    /// needs a certificate that it accepts.
    tls_client_ca: Option<String>,
    /// `--auth-config` path (the credential-bearing identity table), or `None`.
    auth_config: Option<String>,
    /// `--insecure-plaintext-wire` (#629): the EXPLICIT, loud opt-in that ALLOWS a non-loopback bind
    /// WITHOUT TLS but WITH auth, for the legitimate TLS-terminated-upstream pattern (a mesh / proxy /
    /// VPN encrypts the wire and the broker terminates plaintext+auth behind it). The operator thereby
    /// accepts that the BROKER wire is plaintext. It NEVER permits anonymous clients: an auth identity is
    /// still required, and a loud startup WARNING is always emitted. Inert on loopback.
    insecure_plaintext_wire: bool,
    /// `--cluster-secret-file`: a file that all nodes of a cluster have (#1067). They sign what they say to each other with it, and
    /// only take what is signed. It does not encrypt anything, so it does not replace `insecure_plaintext_peers`. It means nothing
    /// without a cluster.
    cluster_secret_file: Option<String>,
    /// `--insecure-plaintext-peers`: opens the port for the other nodes ([`ClusterConfig::check_port`]) and the one for links between
    /// clusters ([`link_bind_decision`]) where others could read what goes through them, or where they would be a way around the login.
    insecure_plaintext_peers: bool,
    /// `--max-preauth-connections`: the half-open (pre-auth) connection cap (default 128).
    max_preauth_connections: usize,
    /// `--preauth-rate-per-ip`: the per-source-IP connection rate, connections/sec (default 10).
    preauth_rate_per_ip: u32,
    /// `--auth-failure-lockout`: the failed-auth lockout threshold (default 5).
    auth_failure_lockout: u32,
}

impl TransportSecurityFlags {
    /// The name of a `--tls-*` flag that was set although this build has no TLS (#107), or `None`. It is a
    /// fail-closed startup REFUSAL, because the file would promise an encryption that this build cannot
    /// deliver. This catches the CLI flag as well as the `IRONBUS_TLS_*` env var, because it looks at the
    /// resolved value.
    // Only the bind-decision path (`wire_bind_decision`, `cmd_serve`) consumes this; both are
    // `#[cfg(any(unix, test))]` / `#[cfg(unix)]` (serve is unix-only via StdFs), so gate the method
    // to match — otherwise it is dead_code on a Windows non-test binary build (-D warnings).
    #[cfg(any(unix, test))]
    // Under `--features tls` every `--tls-*` is honored, so the body is just `None` and `self` is
    // unused — that is correct, not a smell (the non-tls build DOES read `self`).
    #[cfg_attr(feature = "tls", allow(clippy::unused_self))]
    fn reserved_tls_flag(&self) -> Option<&'static str> {
        // On a NON-tls build no `--tls-*` value can be honored (there is no TLS stack), so every one is
        // RESERVED — a fail-closed refusal, since a cert/CA must never imply encryption or mutual auth
        // this build cannot deliver. Behind `--features tls` ALL of `--tls-cert`/`--tls-key` (server
        // TLS) and `--tls-client-ca` (mTLS) are HONORED (loaded at serve), so none is reserved;
        // completeness — a client-CA, or a lone half, still requires the cert+key pair — is enforced by
        // `wire_bind_decision`, not here.
        #[cfg(not(feature = "tls"))]
        {
            if self.tls_cert.is_some() {
                return Some("--tls-cert");
            }
            if self.tls_key.is_some() {
                return Some("--tls-key");
            }
            if self.tls_client_ca.is_some() {
                return Some("--tls-client-ca");
            }
        }
        None
    }

    /// Whether clients have to say who they are (#631): with a login from `--auth-config`, or with a
    /// certificate that `--tls-client-ca` accepts.
    #[cfg(any(unix, test))]
    fn has_auth_identity(&self) -> bool {
        self.auth_config.is_some() || self.tls_client_ca.is_some()
    }
}

/// The safe defaults for the pre-auth `DoS` knobs (#633, `docs/TRANSPORT.md` section 3): conservative
/// because IronBus connections are long-lived and reconnect rarely, so a legitimate client sits far
/// below them. On by default for a non-loopback bind; inert on loopback.
const DEFAULT_MAX_PREAUTH_CONNECTIONS: usize = 128;
const DEFAULT_PREAUTH_RATE_PER_IP: u32 = 10;
const DEFAULT_AUTH_FAILURE_LOCKOUT: u32 = 5;
/// The per-source-IP burst the rate limiter allows above the sustained `--preauth-rate-per-ip` (#633):
/// a small multiple of the rate, so a legitimate client's reconnect storm (e.g. after a broker
/// restart) is absorbed without throttling, while a flood is still capped at the sustained rate.
/// `#[cfg(unix)]`: consumed only by `build_preauth_config`, which is unix-only (`serve` is unix-only),
/// so a non-unix `-D warnings` build would flag it as `never used` — the recurring #288/#99 footgun.
#[cfg(unix)]
const DEFAULT_PREAUTH_BURST_MULT: u32 = 4;
/// The failed-auth lockout WINDOW (#633): the threshold count is over this rolling window. Generous
/// because IronBus connections are long-lived; an honest client never makes this many failed connects.
/// `#[cfg(unix)]` for the same reason as `DEFAULT_PREAUTH_BURST_MULT`.
#[cfg(unix)]
const DEFAULT_LOCKOUT_WINDOW_MS: u64 = 60_000;
/// The failed-auth lockout COOLDOWN (#633): once locked out, a source IP's new connections are refused
/// for this long. Long enough to blunt online guessing, short enough to self-heal a fat-fingered op.
/// `#[cfg(unix)]` for the same reason as `DEFAULT_PREAUTH_BURST_MULT`.
#[cfg(unix)]
const DEFAULT_LOCKOUT_COOLDOWN_MS: u64 = 300_000;

fn run_serve(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    // The `--check-only` directive (#637): validate the serve config + exit WITHOUT binding or serving
    // (the in-process equivalent of `config validate`, on the serve path). It is a serve-MODE flag, not
    // a broker knob, so it is stripped here BEFORE flag resolution rather than living in `ServeConfig`;
    // the remaining args parse and resolve EXACTLY as a real serve, so what is checked is what would
    // run. Stripped wherever it appears so flag order does not matter.
    let (rest, check_only): (Vec<String>, bool) = {
        let mut rest = Vec::with_capacity(args.len());
        let mut seen = false;
        for a in args {
            if a == "--check-only" {
                seen = true;
            } else {
                rest.push(a.clone());
            }
        }
        (rest, seen)
    };
    // Production reads the real process environment through the injected seam; tests drive
    // `parse_serve_flags_with_env` with a fixed map so the env layer is deterministic (#89).
    let env = |name: &str| std::env::var(name).ok();
    let parsed = parse_serve_flags_with_env(&rest, &env)?;
    if check_only {
        // Run the SAME validator `finish_serve` runs before `cmd_serve` (the storage interplay, the
        // data-dir rule, the tuning ranges, and on Unix the fail-closed bind invariant + secret-file
        // StrictModes checks), then report ok and exit 0 — with NO side effect (no listener, no lock,
        // no engine). An invalid config returns the SAME typed `CliError` (nonzero, frozen usage code)
        // a real serve would, so `--check-only` is a faithful dry-run.
        parsed.validate()?;
        writeln!(
            out,
            "ok: serve config is valid (--check-only; broker not started)"
        )?;
        return Ok(());
    }
    finish_serve(&parsed, out)
}

/// Dispatches the `config` verb (#637): today the single sub-verb is `config validate`, which parses
/// and FULLY validates a serve config (from the SAME flags / env / `--config` file `serve` reads) and
/// reports ok/errors WITHOUT starting the broker. It runs the EXACT [`validate_serve_invocation`]
/// validator `serve` runs at startup, so a config `config validate` accepts is one `serve` will not
/// reject (and vice versa). Exit 0 on valid, the frozen nonzero usage code on invalid (the validator
/// returns a typed [`CliError`]). It is the out-of-process twin of `serve --check-only`.
///
/// # Errors
/// [`CliError::Usage`] for a missing/unknown sub-verb, or any config the validator rejects.
fn run_config(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let (sub, rest) = args.split_first().ok_or_else(|| {
        CliError::Usage("`config` needs a sub-verb: `config validate [serve flags...]`".to_string())
    })?;
    match sub.as_str() {
        "validate" => {
            // Parse the serve flags EXACTLY as `serve` does (flag > env > `--config` file > default),
            // so what is validated is what would run. A `--check-only` mixed in is harmless (already a
            // dry run), so tolerate and ignore it.
            let rest: Vec<String> = rest
                .iter()
                .filter(|a| *a != "--check-only")
                .cloned()
                .collect();
            let env = |name: &str| std::env::var(name).ok();
            let parsed = parse_serve_flags_with_env(&rest, &env)?;
            parsed.validate()?;
            writeln!(out, "ok: serve config is valid")?;
            Ok(())
        }
        other => Err(CliError::Usage(format!(
            "unknown `config` sub-verb `{other}` (expected `validate`)"
        ))),
    }
}

/// Parses the `serve` flag list into a [`ParsedServe`]. Split out of [`run_serve`] so the
/// flag-parsing loop is one self-contained concern (and stays under the per-function line bound).
/// The `serve` flags as EXPLICITLY GIVEN on the command line: each settable knob is `Some` only if
/// its flag appeared, `None` otherwise, so the env/default layer ([`parse_serve_flags_with_env`])
/// can fill the unset slots with flag > env > default precedence (#89). The repeatable
/// `--key-shared-group` is a plain `Vec` (CLI-only, no env mapping); the booleans are `true` only if
/// their bare flag appeared.
// Each bool mirrors a distinct bare CLI flag (--allow-unlimited-deliver, --enable-admin,
// --health-allow-public, --async-loss-ack); they are independent knobs, not a state enum, so a
// struct of flag mirrors is the right shape (the same reasoning as ServeConfig below).
#[allow(clippy::struct_excessive_bools)]
#[derive(Default)]
struct ServeFlags {
    addr: Option<String>,
    data_dir: Option<String>,
    /// The `--config <path>` TOML config FILE (#85, #382). `None` = no file, so resolution is the
    /// historical flag > env > default; when set, the file is read/parsed/validated and slots
    /// BETWEEN env and default (flag > env > FILE > default). CLI-only (no `IRONBUS_CONFIG` env, so
    /// the file location is never itself a file-resolved knob).
    config: Option<String>,
    /// The `--allow-unknown-config` escape hatch (#86): downgrade an unknown config-FILE key from a
    /// fatal error to a warning, for a staged upgrade. A bare boolean flag; default OFF (strict
    /// reject-unknown). CLI-only.
    allow_unknown_config: bool,
    /// The compiled-in named profile (#87) selected by `--profile` / `IRONBUS_PROFILE`. `None`
    /// resolves to the default profile (`balanced`). The profile is applied as the per-knob default,
    /// so an explicit env var or flag for any individual knob still overrides it (profile < env <
    /// flag). An unknown name is a usage error.
    profile: Option<String>,
    max_connections: Option<usize>,
    checkpoint_interval: Option<u64>,
    max_deliver: Option<u32>,
    allow_unlimited_deliver: bool,
    backoff_ms: Option<Vec<u64>>,
    max_in_flight: Option<u32>,
    consumer_credit: Option<u32>,
    consumer_credit_bytes: Option<u64>,
    max_segment_bytes: Option<u64>,
    max_total_bytes: Option<u64>,
    min_free_bytes: Option<u64>,
    tindex_stride_records: Option<u32>,
    max_retained_bytes: Option<u64>,
    max_age_ms: Option<u64>,
    max_messages: Option<u64>,
    /// OPT-IN key compaction (#337): `--compact` turns it on (off by default). A bare boolean flag
    /// like `allow_unlimited_deliver`.
    compact: bool,
    max_groups: Option<usize>,
    /// The resident NAMED-stream cap (#863); `None` falls back to the profile preset. `0` = unlimited.
    max_streams: Option<usize>,
    /// The OPEN (fd-resident) NAMED-stream hot-set LRU cap (#565); `None` falls back to the profile
    /// preset. `0` = unlimited (never evict). Bounds resident fds/buffers to the hot working set,
    /// closing + reopening logs on demand; orthogonal to `max_streams` (which bounds EXISTENCE).
    max_open_streams: Option<usize>,
    group_idle_evict_ms: Option<u64>,
    /// How long a group stays that nobody uses, in milliseconds. 0 means for good.
    group_expiry_ms: Option<u64>,
    /// The refuse-to-boot RAM ceiling in bytes (#115); `None` falls back to the profile preset (`0`
    /// = off for `balanced`/`throughput`, 64 MiB for `edge-tiny`). When set, the broker refuses to
    /// start if the worst-case bounded-buffer footprint provably exceeds it.
    ram_ceiling_bytes: Option<u64>,
    /// The COUNT bound on each per-producer dedup window (#33); `None` falls back to the default.
    dedup_max_ids: Option<usize>,
    /// The TIME bound on each per-producer dedup window in ms (#33); `None` falls back to the default.
    dedup_window_ms: Option<u64>,
    /// The cap on the NUMBER of distinct per-producer dedup windows (#33); `None` falls back to the
    /// default. Bounds the TOTAL dedup memory under a flood of distinct `producer_id`s.
    dedup_max_producers: Option<usize>,
    /// The cap on concurrently-PREPARED transactional half messages (#909); `None` falls back to the
    /// profile preset (the shipped default for `balanced`/`throughput`, a lowered handful for
    /// `edge-tiny`). Bounds the resident prepared-half-message RAM the refuse-to-boot guard charges
    /// under a `TxnPrepare` flood of distinct `txn_id`s.
    max_prepared: Option<usize>,
    /// The OPTIONAL exact resident-byte budget for prepared half messages (#909 follow-up, #958);
    /// `None` falls back to the profile preset (`0` = OFF everywhere by default, so only the count cap
    /// `--max-prepared` binds). When set to a non-zero value the engine's per-prepare byte accounting
    /// refuses any prepare that would push the resident sum past it, so the refuse-to-boot guard's
    /// term-7 charge is the exact byte budget rather than the worst-case `max_prepared * maximal frame`.
    max_prepared_bytes: Option<u64>,
    /// How long a transaction can be open before the broker rolls it back (#640). 0 means for good.
    txn_timeout_ms: Option<u64>,
    /// The durability LEVEL (#341, #379) selected by `--durability-level` / `IRONBUS_DURABILITY_LEVEL`.
    /// `None` resolves to the default `sync` (ack-implies-durable, I2, zero acked loss). An unknown
    /// name is a usage error.
    durability_level: Option<String>,
    /// The durable-write IO-MODE (perf/iomode-direct) selected by `--io-mode` / `IRONBUS_IO_MODE`.
    /// `None` resolves to the default `buffered` (today's `StdFile`; byte-and-behavior unchanged).
    /// `direct` forces the SAFE T1 `O_DIRECT`+kept-barrier file, `auto` enables it only on confirmed
    /// network-durable storage. An unknown name is a usage error.
    io_mode: Option<String>,
    /// The compression CODEC (#12, #387) selected by `--compression` / `IRONBUS_COMPRESSION`. `None`
    /// resolves to the default `lz4` (the ADR-0003 pure-Rust default codec). `none` stores every
    /// record raw; `zstd` is rejected on the default build. An unknown name is a usage error.
    compression: Option<String>,
    /// The `interval` level's TIME window in ms (#341); `None` falls back to the default.
    flush_interval_ms: Option<u64>,
    /// The DEPRECATED group-commit gather window in MICROSECONDS (#454, retired by #1040): still
    /// parsed and validated for config compatibility, warned about at startup, and IGNORED. See
    /// the `ServeConfig` field for the contract.
    commit_gather_us: Option<u64>,
    /// The pipelined sync tier's dirty-byte admission bound (#1040); `None` falls back to the
    /// shipped 16 MiB default, explicit `0` disables. See the `ServeConfig` field.
    sync_max_dirty_bytes: Option<u64>,
    /// The `interval` level's unsynced-byte budget (#341); `None` falls back to the default.
    flush_max_bytes: Option<u64>,
    /// The explicit data-loss acknowledgement for `async`/`none` (#49, #379): the `--async-loss-ack`
    /// bare flag. `true` only if it appeared; without it, an `async`/`none` level refuses to boot.
    async_loss_ack: bool,
    /// The storage BACKEND (#443) selected by `--storage` / `IRONBUS_STORAGE`. `None` resolves to
    /// the default `disk` (the durable on-disk store, byte-for-byte unchanged). An unknown name is
    /// a usage error.
    storage: Option<String>,
    /// The explicit EPHEMERAL data-loss consent for `--storage memory` (#443): the
    /// `--ephemeral-loss-ack` bare flag. `true` only if it appeared; without it, `--storage memory`
    /// refuses to boot. A DEDICATED flag (not `--async-loss-ack`) so consenting to a relaxed fsync
    /// schedule is never conflated with consenting to a fully ephemeral broker.
    ephemeral_loss_ack: bool,
    disk_full_policy: Option<String>,
    /// The named-stream STORAGE MODE (#597): `--storage-mode <per-stream|shared-wal>`; `None`
    /// falls back to the `per-stream` default. Restart-only (layout-bound), never reloadable.
    storage_mode: Option<String>,
    /// The APPEND-SHARD count (#811): `--append-shards <auto|N>`; `None` falls back to `1` (a single
    /// append shard, today's byte-for-byte single-actor write plane). Restart-only, and inert in this
    /// release (a resolved `> 1` does not yet spawn K actors — that is the C8 flip).
    append_shards: Option<String>,
    visibility_ms: Option<u64>,
    enable_admin: bool,
    /// Turn ON the OTLP span export (#99, #352): the `--enable-otlp-export` bare flag. OFF by
    /// default. Honored only when the broker is built with the non-default `otlp` feature; on the
    /// default build, setting it logs a clear "built without otlp" diagnostic and export stays off.
    enable_otlp_export: bool,
    /// The Linux `sendfile(2)` zero-copy Tier-S delivery KILL-SWITCH (#1034 / #658): the
    /// `--no-zero-copy-sendfile` bare flag. `true` only if it appeared; without it the zero-copy path is
    /// AUTO-ON where sound (a plaintext, disk-backed, unencrypted window on a Linux build). Setting it
    /// forces the userspace copy path on every connection, with no behavioral or wire change.
    disable_zero_copy_sendfile: bool,
    /// The `sendfile(2)` MIN-SPLICE threshold in BYTES (#1198): `--min-splice-bytes <n>`. A spliceable
    /// run below this is served through the byte-identical copy path (the splice's fixed per-run costs
    /// only pay above it). `None` falls back to the 64 KiB default; `0` splices every non-empty run.
    /// Above 256 KiB, only single long messages are spliced, because a batch has no more than that.
    min_splice_bytes: Option<u64>,
    /// The OTLP collector endpoint (#352): `--otlp-endpoint <url>`, e.g. `http://127.0.0.1:4317`
    /// (plaintext gRPC). `None` falls back to the default endpoint when export is on. Read only when
    /// export is on AND the `otlp` feature is built in.
    otlp_endpoint: Option<String>,
    /// `--otlp-sample-ratio`: see the [`ServeConfig`] field of the same name.
    otlp_sample_ratio: Option<f64>,
    health_addr: Option<String>,
    /// The `/healthz` liveness hysteresis window in ms (#95); `None` falls back to the default.
    health_liveness_window_ms: Option<u64>,
    /// The append-actor wedge-watchdog bound in ms (#862); `None` falls back to the default. `0` disables.
    actor_watchdog_bound_ms: Option<u64>,
    /// The fail-closed acknowledgement for a NON-LOOPBACK `--health-addr` (#95): the metrics/health
    /// surface is unauthenticated and unencrypted (TLS/#107 and auth/#106 are not wired), so a
    /// non-loopback bind refuses to start unless the operator sets this. A bare boolean flag.
    health_allow_public: bool,
    /// The CoDel TARGET in ms (#68); `None` falls back to the default (`0` = CoDel disabled).
    codel_target_ms: Option<u64>,
    /// The CoDel INTERVAL in ms (#68); `None` falls back to the default (100 ms).
    codel_interval_ms: Option<u64>,
    /// The per-client retry-budget ratio in parts-per-million (#69); `None` -> default (`0` = off).
    retry_budget_ratio_per_million: Option<u64>,
    /// The per-client retry-budget window in ms (#69); `None` -> default (60 s).
    retry_budget_window_ms: Option<u64>,
    /// The fire-and-forget token-bucket message rate in msg/s (#69); `None` -> default (`0` = off).
    fire_and_forget_msg_rate: Option<u64>,
    /// The fire-and-forget token-bucket byte rate in bytes/s (#69); `None` -> default (`0` = off).
    fire_and_forget_byte_rate: Option<u64>,
    /// The fire-and-forget token-bucket refill granularity in ms (#69); `None` -> default (100 ms).
    fire_and_forget_refill_ms: Option<u64>,
    /// The starting / static-floor egress concurrency limit (#69); `None` -> default (16).
    egress_limit: Option<u32>,
    /// How long a consumer waits for messages, in milliseconds; `None` -> default (`0` = not at all).
    consume_longpoll_ms: Option<u64>,
    /// The per-stream DEFAULT message TTL in MILLISECONDS (V2-M4 #549, wired by #710); `None` ->
    /// default (`0` = off, records never expire on read — byte-identical).
    default_message_ttl_ms: Option<u64>,
    /// The maximum accepted per-message delivery DELAY in MILLISECONDS (V2-M4 #555); `None` ->
    /// default (3 days, `DEFAULT_MAX_DELAY_MS`). `0` = unbounded. A `DLY1` request over the bound
    /// is rejected fail-closed at produce.
    max_delay_ms: Option<u64>,
    /// The dead-letter EXCHANGE target list (V2-M4 #551, wired by #710): a comma-separated list of
    /// data-dir subdir names a dead message fans out to; `None` -> default (no exchange, the fixed
    /// `dlq/` sink byte-identical). The classic sink is addressable as the target named `dlq`.
    dead_letter_exchange: Option<String>,
    /// Whether a TTL-EXPIRED message is dead-lettered to the exchange (reason `ttl-expired`)
    /// instead of being reclaimed by retention (#549/#551); bare flag, inert without an exchange.
    dead_letter_expired: bool,
    /// The fsync-headroom admission window in BYTES (#378); `None` -> default (`0` = off).
    wal_fsync_headroom_bytes: Option<u64>,
    /// The graceful-shutdown drain timeout in MILLISECONDS (#637); `None` -> default (30 s). `0` waits
    /// indefinitely for the drain.
    drain_timeout_ms: Option<u64>,
    /// The security audit-event sink (#635): `stderr` or `@<path>`; `None` -> off (no audit stream).
    /// A reference, never an inline secret.
    audit_log: Option<String>,
    /// The least severe events to log; `None` -> default (`info`).
    log_level: Option<String>,
    /// What to do about damaged records in finished segments; `None` -> default (`refuse`).
    damaged_segments: Option<String>,
    key_shared_groups: Vec<String>,
    broadcast_groups: Vec<String>,
    /// `--cluster-id` and the flags that need it, which make this broker a node of a cluster.
    cluster: ClusterFlags,
    /// Repeatable cross-cluster MIRROR specs (#623, V2-C7-I1): each `--mirror <local>=<origin-addr>/<origin-stream>`
    /// declares a local READ-ONLY stream that asynchronously pulls ONE remote origin stream. Raw
    /// `local=addr/stream` strings, parsed into a [`ironbus_server::cluster::GeoConfig`] after collection
    /// (a malformed spec is a typed usage error there). Empty (no `--mirror`) = the non-geo default.
    /// CLI-only and repeatable, exactly like `--cluster-peer`.
    mirrors: Vec<String>,
    /// Repeatable cross-cluster SOURCE specs (#623): each
    /// `--source <local>=<addr1>/<stream1>,<addr2>/<stream2>,...` declares a local stream that FANS IN one
    /// or more remote origin streams. Raw strings parsed after collection. Empty = the non-geo default.
    sources: Vec<String>,
    /// This cluster's stable cross-cluster DOMAIN / cluster-id (#624, V2-C7-I2), from
    /// `--cluster-domain <id>`. `None` (no flag) = the non-namespaced default: a `@domain/stream`
    /// reference cannot be a self-reference (there is no own domain), and behavior is exactly today's.
    /// Validated into a [`ironbus_server::cluster::Domain`] after collection (a malformed id is a typed
    /// usage error). CLI-only and singular.
    cluster_domain: Option<String>,
    /// Repeatable remote-domain LINK specs (#624): each `--cluster-link <domain>=<addr>` maps a remote
    /// cluster's domain to its geo-pull endpoint address, the ONLY way a `@domain/stream` origin resolves
    /// to a dial address (no auto-discovery). Raw `domain=addr` strings, validated after collection. Empty
    /// = no remote domains configured. CLI-only and repeatable, like `--cluster-peer`.
    cluster_links: Vec<String>,
    /// The HUB this node is a LEAF of (#625, V2-C7-I3), from `--leaf-hub <domain-or-addr>`. Declares this
    /// broker an EDGE LEAF that dials OUTBOUND to the hub (the hub never dials the leaf). `None` (no flag)
    /// = the non-leaf DEFAULT: NO leaf plane, byte-for-byte today's broker. A `@domain` value resolves
    /// through the SAME `--cluster-link` table the geo plane uses; a raw `host:port` is used directly.
    /// CLI-only and singular.
    leaf_hub: Option<String>,
    /// Repeatable read-side LEAF MIRROR bridges (#625): each `--leaf-mirror <local>=<hub-stream>` declares
    /// a local READ-ONLY stream that mirrors a hub stream (the DOWN direction — a geo mirror of the hub).
    /// Raw `local=hub-stream` strings, parsed after collection. Requires `--leaf-hub`. Empty = no read
    /// bridges. CLI-only and repeatable.
    leaf_mirrors: Vec<String>,
    /// Repeatable write-through LEAF FORWARD bridges (#625): each `--leaf-forward <local>=<hub-stream>`
    /// declares that the leaf forwards its LOCAL stream's produces UP to a hub stream (the UP direction —
    /// write-through). Raw `local=hub-stream` strings, parsed after collection. Requires `--leaf-hub`. A
    /// forward local stream MUST differ from every mirror local (the loop-safety guard). Empty = no
    /// write-through. CLI-only and repeatable.
    leaf_forwards: Vec<String>,
    /// ENABLE this node as a LEAF HUB (#738, follow-up to #732/#734), from `--leaf-hub-serve
    /// <receive-stream>`. Declares that the node ACCEPTS inbound `LeafPush` (wire tag 41) connections into
    /// the named RECEIVE-STREAM via the leaf [`HubPushReceiver`](ironbus_server::cluster::HubPushReceiver),
    /// making a leaf-spoke HUB configurable. Distinct from `--leaf-hub` (which makes this node a leaf SPOKE
    /// that dials OUTBOUND to a hub): `--leaf-hub-serve` makes it the HUB that receives. `None` (no flag) is
    /// the default: NO leaf-hub listener, byte-for-byte today's broker. The receive-stream name is the
    /// validated stream the hub appends pushed records to (its OWN single-writer log). CLI-only and singular.
    leaf_hub_serve: Option<String>,
    /// Repeatable PEER GATEWAY endpoints (#626, V2-C7-I4): each `--gateway <domain>=<addr>` maps a PEER
    /// cluster's domain to its gateway dial address — the symmetric supercluster peering, the ONLY source
    /// of a peer's address (no auto-discovery). Raw `domain=addr` strings, validated after collection.
    /// Empty = no peers. CLI-only and repeatable, like `--cluster-link`.
    gateways: Vec<String>,
    /// Repeatable FEDERATED stream declarations (#626): each `--federate <local>=@<origin-domain>/<stream>`
    /// declares a stream that crosses the cluster boundary. If `<origin-domain>` is THIS cluster's own
    /// (`--gateway-domain`), the gateway SERVES `<local>` to peers (it is self-originated); if it is a PEER
    /// domain (named by a `--gateway`), the gateway MIRRORS the peer-origin stream into the read-only local
    /// `<local>`. Raw strings, parsed after collection. Requires `--gateway-domain`. Empty = no federation.
    federates: Vec<String>,
    /// This cluster's OWN federation DOMAIN (#626), from `--gateway-domain <id>`. `None` (no flag) = the
    /// non-federated default: NO federation plane, byte-for-byte today's broker. Distinct from
    /// `--cluster-domain` (the geo-namespace own-domain) so the federation identity is explicit; falls back
    /// to `--cluster-domain` when only the latter is set. Validated into a `Domain` after collection.
    gateway_domain: Option<String>,
    /// The TLS server certificate chain file (#629, V2-M7): a PEM path. RESERVED, NOT YET HONORED
    /// (#107): the TLS 1.3 handshake (rustls) is not wired (no allowed crypto provider), so a set value
    /// is a fail-closed startup REFUSAL rather than an accepted cert that would imply encryption this
    /// build cannot deliver. Kept so the flag/env surface is stable; re-enabled when the TLS layer lands.
    tls_cert: Option<String>,
    /// The TLS server PRIVATE KEY file (#629): a PEM path. RESERVED, NOT YET HONORED (#107): see
    /// `tls_cert`; a set value is a fail-closed startup refusal until the TLS handshake is wired.
    tls_key: Option<String>,
    /// The TLS CLIENT-CA trust anchor file for mTLS (#629/#631): a PEM path. RESERVED, NOT YET HONORED
    /// (#107): mTLS identity-mapping needs the (unwired) TLS layer to supply a verified peer
    /// certificate, so a set value is a fail-closed startup refusal until the TLS layer lands.
    tls_client_ca: Option<String>,
    /// The file with the key for encryption at rest (#780).
    encryption_key_file: Option<String>,
    /// The number of this key.
    encryption_key_id: Option<String>,
    /// The EXPLICIT, loud opt-in for a plaintext non-loopback wire (#629): the `--insecure-plaintext-wire`
    /// bare flag. ALLOWS a non-loopback bind WITHOUT TLS but WITH auth, for the legitimate
    /// TLS-terminated-upstream pattern (a mesh / proxy / VPN encrypts the wire; the broker terminates
    /// plaintext+auth behind it). It NEVER allows anonymous clients (an auth identity is still required)
    /// and always emits a loud startup warning. Inert on loopback. A bare boolean flag.
    insecure_plaintext_wire: bool,
    /// `--cluster-secret-file`, see [`TransportSecurityFlags`].
    cluster_secret_file: Option<String>,
    /// `--insecure-plaintext-peers`, see [`TransportSecurityFlags`].
    insecure_plaintext_peers: bool,
    /// The connection-scoped AUTH IDENTITY-TABLE file (#631): a path to the credential-bearing config
    /// (bearer-token digests, Argon2id PHC strings, accepted mTLS SAN identities, each with a scope
    /// set). Sourced by reference and subject to the `StrictModes` permission check (it carries secret
    /// hashes). When set (or when `--tls-client-ca` is set), "an auth identity is configured" holds.
    auth_config: Option<String>,
    /// The half-open (pre-auth) connection cap (#633): the maximum connections accepted but not yet
    /// authenticated at any instant. `None` -> the safe default (128). On by default for a
    /// non-loopback bind; inert on loopback. Bounds a handshake-flood pile-up independently of the
    /// (larger) global connection cap.
    max_preauth_connections: Option<usize>,
    /// The per-source-IP new-connection rate limit (#633), connections/sec, token-bucket. `None` ->
    /// the safe default (10/s). The per-source control the global cap lacks; on by default for a
    /// non-loopback bind, inert on loopback.
    preauth_rate_per_ip: Option<u32>,
    /// The failed-auth lockout threshold (#633): after N failed authentication attempts from a source
    /// the broker applies an escalating accept-time delay. `None` -> the safe default (5). On by
    /// default for a non-loopback bind, inert on loopback.
    auth_failure_lockout: Option<u32>,
}

/// Collects the `serve` arg list into [`ServeFlags`], each knob `Some` only if its flag appeared.
/// The env/default resolution is a separate pass so the precedence (flag > env > default) lives in
/// one place and the parse error for a bad FLAG value still names the flag (#89).
// One flat arm per `serve` flag: a single linear concern (the arg loop) that reads better unbroken
// than split across helpers, so the line count is allowed past the default ceiling.
#[allow(clippy::too_many_lines)]
fn collect_serve_flags(args: &[String]) -> Result<ServeFlags, CliError> {
    let mut f = ServeFlags::default();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--addr" => f.addr = Some(take_value("--addr", args, &mut i)?),
            "--data-dir" => f.data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--config" => f.config = Some(take_value("--config", args, &mut i)?),
            // A bare boolean flag (no value): advance ONE token, not two, or the loop spins.
            "--allow-unknown-config" => {
                f.allow_unknown_config = true;
                i += 1;
            }
            "--profile" => f.profile = Some(take_value("--profile", args, &mut i)?),
            "--max-connections" => {
                f.max_connections = Some(take_number("--max-connections", args, &mut i)?);
            }
            "--checkpoint-interval" => {
                f.checkpoint_interval = Some(take_number("--checkpoint-interval", args, &mut i)?);
            }
            "--max-deliver" => f.max_deliver = Some(take_number("--max-deliver", args, &mut i)?),
            // A bare boolean flag (no value): advance ONE token, not two, or the loop spins.
            "--allow-unlimited-deliver" => {
                f.allow_unlimited_deliver = true;
                i += 1;
            }
            // OPT-IN key compaction (#337), off by default: a bare boolean flag.
            "--compact" => {
                f.compact = true;
                i += 1;
            }
            "--backoff-ms" => {
                f.backoff_ms = Some(take_number_list("--backoff-ms", args, &mut i)?);
            }
            "--max-in-flight" => {
                f.max_in_flight = Some(take_number("--max-in-flight", args, &mut i)?);
            }
            "--consumer-credit" => {
                f.consumer_credit = Some(take_number("--consumer-credit", args, &mut i)?);
            }
            "--consumer-credit-bytes" => {
                f.consumer_credit_bytes =
                    Some(take_number("--consumer-credit-bytes", args, &mut i)?);
            }
            "--max-segment-bytes" => {
                f.max_segment_bytes = Some(take_number("--max-segment-bytes", args, &mut i)?);
            }
            "--max-total-bytes" => {
                f.max_total_bytes = Some(take_number("--max-total-bytes", args, &mut i)?);
            }
            "--min-free-bytes" => {
                f.min_free_bytes = Some(take_number("--min-free-bytes", args, &mut i)?);
            }
            "--tindex-stride-records" => {
                f.tindex_stride_records =
                    Some(take_number("--tindex-stride-records", args, &mut i)?);
            }
            "--max-retained-bytes" => {
                f.max_retained_bytes = Some(take_number("--max-retained-bytes", args, &mut i)?);
            }
            "--max-age-ms" => f.max_age_ms = Some(take_number("--max-age-ms", args, &mut i)?),
            "--max-messages" => {
                f.max_messages = Some(take_number("--max-messages", args, &mut i)?);
            }
            "--max-groups" => f.max_groups = Some(take_number("--max-groups", args, &mut i)?),
            "--max-streams" => f.max_streams = Some(take_number("--max-streams", args, &mut i)?),
            "--max-open-streams" => {
                f.max_open_streams = Some(take_number("--max-open-streams", args, &mut i)?);
            }
            "--group-idle-evict-ms" => {
                f.group_idle_evict_ms = Some(take_number("--group-idle-evict-ms", args, &mut i)?);
            }
            "--group-expiry-ms" => {
                f.group_expiry_ms = Some(take_number("--group-expiry-ms", args, &mut i)?);
            }
            "--ram-ceiling-bytes" => {
                f.ram_ceiling_bytes = Some(take_number("--ram-ceiling-bytes", args, &mut i)?);
            }
            "--dedup-max-ids" => {
                f.dedup_max_ids = Some(take_number("--dedup-max-ids", args, &mut i)?);
            }
            "--dedup-window-ms" => {
                f.dedup_window_ms = Some(take_number("--dedup-window-ms", args, &mut i)?);
            }
            "--dedup-max-producers" => {
                f.dedup_max_producers = Some(take_number("--dedup-max-producers", args, &mut i)?);
            }
            "--max-prepared" => {
                f.max_prepared = Some(take_number("--max-prepared", args, &mut i)?);
            }
            "--max-prepared-bytes" => {
                f.max_prepared_bytes = Some(take_number("--max-prepared-bytes", args, &mut i)?);
            }
            "--txn-timeout-ms" => {
                f.txn_timeout_ms = Some(take_number("--txn-timeout-ms", args, &mut i)?);
            }
            "--disk-full-policy" => {
                f.disk_full_policy = Some(take_value("--disk-full-policy", args, &mut i)?);
            }
            "--storage-mode" => {
                f.storage_mode = Some(take_value("--storage-mode", args, &mut i)?);
            }
            "--append-shards" => {
                f.append_shards = Some(take_value("--append-shards", args, &mut i)?);
            }
            "--durability-level" => {
                f.durability_level = Some(take_value("--durability-level", args, &mut i)?);
            }
            "--io-mode" => {
                f.io_mode = Some(take_value("--io-mode", args, &mut i)?);
            }
            "--compression" => {
                f.compression = Some(take_value("--compression", args, &mut i)?);
            }
            "--flush-interval-ms" => {
                f.flush_interval_ms = Some(take_number("--flush-interval-ms", args, &mut i)?);
            }
            "--commit-gather-us" => {
                f.commit_gather_us = Some(take_number("--commit-gather-us", args, &mut i)?);
            }
            "--sync-max-dirty-bytes" => {
                f.sync_max_dirty_bytes = Some(take_number("--sync-max-dirty-bytes", args, &mut i)?);
            }
            "--flush-max-bytes" => {
                f.flush_max_bytes = Some(take_number("--flush-max-bytes", args, &mut i)?);
            }
            // The backpressure controls (#68, #69). Each is opt-in: the resolver supplies the
            // disabling default when the flag is absent.
            "--codel-target-ms" => {
                f.codel_target_ms = Some(take_number("--codel-target-ms", args, &mut i)?);
            }
            "--codel-interval-ms" => {
                f.codel_interval_ms = Some(take_number("--codel-interval-ms", args, &mut i)?);
            }
            "--retry-budget-ratio-ppm" => {
                f.retry_budget_ratio_per_million =
                    Some(take_number("--retry-budget-ratio-ppm", args, &mut i)?);
            }
            "--retry-budget-window-ms" => {
                f.retry_budget_window_ms =
                    Some(take_number("--retry-budget-window-ms", args, &mut i)?);
            }
            "--fire-and-forget-msg-rate" => {
                f.fire_and_forget_msg_rate =
                    Some(take_number("--fire-and-forget-msg-rate", args, &mut i)?);
            }
            "--fire-and-forget-byte-rate" => {
                f.fire_and_forget_byte_rate =
                    Some(take_number("--fire-and-forget-byte-rate", args, &mut i)?);
            }
            "--fire-and-forget-refill-ms" => {
                f.fire_and_forget_refill_ms =
                    Some(take_number("--fire-and-forget-refill-ms", args, &mut i)?);
            }
            "--egress-limit" => {
                f.egress_limit = Some(take_number("--egress-limit", args, &mut i)?);
            }
            "--consume-longpoll-ms" => {
                f.consume_longpoll_ms = Some(take_number("--consume-longpoll-ms", args, &mut i)?);
            }
            // V2-M4 routing richness (#549/#551), the #710 serve surface: the per-stream default
            // message TTL, the dead-letter exchange target list, and the expired-routing flag.
            "--default-message-ttl-ms" => {
                f.default_message_ttl_ms =
                    Some(take_number("--default-message-ttl-ms", args, &mut i)?);
            }
            // The maximum accepted per-message delivery delay (V2-M4 #555); `0` = unbounded.
            "--max-delay-ms" => {
                f.max_delay_ms = Some(take_number("--max-delay-ms", args, &mut i)?);
            }
            "--dead-letter-exchange" => {
                f.dead_letter_exchange = Some(take_value("--dead-letter-exchange", args, &mut i)?);
            }
            // A bare boolean flag: advance ONE token. Inert without a dead-letter exchange.
            "--dead-letter-expired" => {
                f.dead_letter_expired = true;
                i += 1;
            }
            "--wal-fsync-headroom-bytes" => {
                f.wal_fsync_headroom_bytes =
                    Some(take_number("--wal-fsync-headroom-bytes", args, &mut i)?);
            }
            // The graceful-shutdown drain timeout (#637), in ms. `0` waits indefinitely.
            "--drain-timeout-ms" => {
                f.drain_timeout_ms = Some(take_number("--drain-timeout-ms", args, &mut i)?);
            }
            // The security audit-event sink (#635): `stderr` or `@<path>`. A reference, never an
            // inline secret.
            "--audit-log" => {
                f.audit_log = Some(take_value("--audit-log", args, &mut i)?);
            }
            "--log-level" => {
                f.log_level = Some(take_value("--log-level", args, &mut i)?);
            }
            "--damaged-segments" => {
                f.damaged_segments = Some(take_value("--damaged-segments", args, &mut i)?);
            }
            // A bare boolean flag (no value): advance ONE token, not two, or the loop spins. The
            // explicit data-loss acknowledgement that gates the unbounded-loss durability levels.
            "--async-loss-ack" => {
                f.async_loss_ack = true;
                i += 1;
            }
            // The storage BACKEND (#443): `disk` (the default) or the opt-in ephemeral `memory`.
            "--storage" => {
                f.storage = Some(take_value("--storage", args, &mut i)?);
            }
            // A bare boolean flag (no value): advance ONE token, not two, or the loop spins. The
            // explicit EPHEMERAL data-loss consent that gates `--storage memory` (#443).
            "--ephemeral-loss-ack" => {
                f.ephemeral_loss_ack = true;
                i += 1;
            }
            // A bare boolean flag (advance ONE token): the zero-copy `sendfile(2)` KILL-SWITCH (#1034).
            // Its presence forces the userspace copy path; absence keeps the AUTO-ON default.
            "--no-zero-copy-sendfile" => {
                f.disable_zero_copy_sendfile = true;
                i += 1;
            }
            // The `sendfile(2)` min-splice threshold in bytes (#1198): runs below it copy, at or
            // above it splice. `0` splices every non-empty run.
            "--min-splice-bytes" => {
                f.min_splice_bytes = Some(take_number("--min-splice-bytes", args, &mut i)?);
            }
            "--key-shared-group" => {
                f.key_shared_groups
                    .push(take_value("--key-shared-group", args, &mut i)?);
            }
            "--broadcast-group" => {
                f.broadcast_groups
                    .push(take_value("--broadcast-group", args, &mut i)?);
            }
            // What these four say about a cluster is checked when all of them are there.
            "--cluster-id" => {
                f.cluster.node = Some(take_number("--cluster-id", args, &mut i)?);
            }
            "--cluster-peer" => {
                let peer = take_value("--cluster-peer", args, &mut i)?;
                f.cluster.peers.push(peer);
            }
            "--cluster-peer-client" => {
                let address = take_value("--cluster-peer-client", args, &mut i)?;
                f.cluster.peer_clients.push(address);
            }
            "--cluster-join" => {
                f.cluster.joins = true;
                i += 1;
            }
            // Repeatable cross-cluster geo specs (#623), parsed into a GeoConfig after collection (a
            // malformed spec is a typed usage error there), like `--cluster-peer`. `--mirror` is a
            // read-only single-origin replica; `--source` is a fan-in of one or more origins.
            "--mirror" => f.mirrors.push(take_value("--mirror", args, &mut i)?),
            "--source" => f.sources.push(take_value("--source", args, &mut i)?),
            // The cross-cluster NAMESPACE (#624): this cluster's own domain + the remote-domain link
            // table, so a `--mirror`/`--source` origin can be a stable `@<domain>/<stream>` reference, not
            // only a raw `host:port` address. Validated after collection (a malformed domain/link is a
            // typed usage error). `--cluster-domain` is singular; `--cluster-link` is repeatable like
            // `--cluster-peer`. NOTE: distinct from the numeric `--cluster-id` (the number of this broker).
            "--cluster-domain" => {
                f.cluster_domain = Some(take_value("--cluster-domain", args, &mut i)?);
            }
            "--cluster-link" => {
                f.cluster_links
                    .push(take_value("--cluster-link", args, &mut i)?);
            }
            // The EDGE LEAF-SPOKE topology (#625): this node is a LEAF that dials OUTBOUND to the hub.
            // `--leaf-hub` is singular (the one hub a leaf links to); `--leaf-mirror` / `--leaf-forward`
            // are repeatable per-stream bridge directions, parsed into a LeafConfig after collection (a
            // malformed spec / missing hub is a typed usage error there).
            "--leaf-hub" => {
                f.leaf_hub = Some(take_value("--leaf-hub", args, &mut i)?);
            }
            "--leaf-mirror" => f
                .leaf_mirrors
                .push(take_value("--leaf-mirror", args, &mut i)?),
            "--leaf-forward" => f
                .leaf_forwards
                .push(take_value("--leaf-forward", args, &mut i)?),
            // ENABLE a LEAF HUB (#738, follow-up to #732/#734): this node ACCEPTS inbound `LeafPush`
            // connections into the named receive-stream. Singular (one hub receive-stream this slice); the
            // value is validated after collection (a malformed / empty stream name is a typed usage error
            // there). Distinct from `--leaf-hub` (a leaf SPOKE that dials OUTBOUND): this is the HUB side.
            "--leaf-hub-serve" => {
                f.leaf_hub_serve = Some(take_value("--leaf-hub-serve", args, &mut i)?);
            }
            // The GATEWAY / SUPERCLUSTER FEDERATION topology (#626): a SYMMETRIC set of peer clusters.
            // `--gateway-domain` is this cluster's own federation identity; `--gateway <domain>=<addr>` are
            // the peer gateway endpoints (repeatable); `--federate <local>=@<origin>/<stream>` declares a
            // federated stream (repeatable), parsed into a FederationConfig after collection (a malformed
            // spec / missing domain is a typed usage error there).
            "--gateway-domain" => {
                f.gateway_domain = Some(take_value("--gateway-domain", args, &mut i)?);
            }
            "--gateway" => f.gateways.push(take_value("--gateway", args, &mut i)?),
            "--federate" => f.federates.push(take_value("--federate", args, &mut i)?),
            "--visibility-timeout-ms" => {
                f.visibility_ms = Some(take_number("--visibility-timeout-ms", args, &mut i)?);
            }
            "--health-addr" => f.health_addr = Some(take_value("--health-addr", args, &mut i)?),
            "--health-liveness-window-ms" => {
                f.health_liveness_window_ms =
                    Some(take_number("--health-liveness-window-ms", args, &mut i)?);
            }
            "--actor-watchdog-bound-ms" => {
                f.actor_watchdog_bound_ms =
                    Some(take_number("--actor-watchdog-bound-ms", args, &mut i)?);
            }
            // A bare boolean flag (no value): advance ONE token, not two, or the loop spins.
            "--health-allow-public" => {
                f.health_allow_public = true;
                i += 1;
            }
            // A bare boolean flag (no value): advance ONE token, not two, or the loop spins.
            "--enable-admin" => {
                f.enable_admin = true;
                i += 1;
            }
            // A bare boolean flag (no value): advance ONE token, not two, or the loop spins. Turns on
            // OTLP span export (#352); honored only on an `otlp`-featured build.
            "--enable-otlp-export" => {
                f.enable_otlp_export = true;
                i += 1;
            }
            "--otlp-endpoint" => {
                f.otlp_endpoint = Some(take_value("--otlp-endpoint", args, &mut i)?);
            }
            "--otlp-sample-ratio" => {
                f.otlp_sample_ratio = Some(take_number("--otlp-sample-ratio", args, &mut i)?);
            }
            // Transport-security material + auth + pre-auth DoS knobs (#629/#631/#633, V2-M7).
            // `--tls-cert` / `--tls-key`: HONORED behind `--features tls` (ADR-0004, #766), where the value
            // is stored and loaded into a rustls `ServerConfig` at serve. On a NON-tls build they stay
            // RESERVED (#107): a cert can never encrypt without the TLS stack, so accepting one would
            // imply encryption this build cannot deliver. That is a typed usage error at parse time (the
            // value is still consumed so the message names the flag, not a stray positional). `cmd_serve`
            // refuses the RESOLVED value again, which also catches the `IRONBUS_TLS_*` env path.
            "--tls-cert" => {
                let value = take_value("--tls-cert", args, &mut i)?;
                #[cfg(feature = "tls")]
                {
                    f.tls_cert = Some(value);
                }
                #[cfg(not(feature = "tls"))]
                {
                    let _ = value;
                    return Err(reserved_tls_flag_refusal("--tls-cert"));
                }
            }
            "--tls-key" => {
                let value = take_value("--tls-key", args, &mut i)?;
                #[cfg(feature = "tls")]
                {
                    f.tls_key = Some(value);
                }
                #[cfg(not(feature = "tls"))]
                {
                    let _ = value;
                    return Err(reserved_tls_flag_refusal("--tls-key"));
                }
            }
            // `--tls-client-ca` (the mTLS client-CA trust anchor): HONORED behind `--features tls`
            // (ADR-0004 increment 3) — stored and loaded into the mTLS server config at serve, requiring
            // a verified client certificate. On a NON-tls build it stays RESERVED (no TLS stack).
            "--tls-client-ca" => {
                let value = take_value("--tls-client-ca", args, &mut i)?;
                #[cfg(feature = "tls")]
                {
                    f.tls_client_ca = Some(value);
                }
                #[cfg(not(feature = "tls"))]
                {
                    let _ = value;
                    return Err(reserved_tls_flag_refusal("--tls-client-ca"));
                }
            }
            "--encryption-key-file" => {
                f.encryption_key_file = Some(take_value("--encryption-key-file", args, &mut i)?);
            }
            "--encryption-key-id" => {
                f.encryption_key_id = Some(take_value("--encryption-key-id", args, &mut i)?);
            }
            "--auth-config" => f.auth_config = Some(take_value("--auth-config", args, &mut i)?),
            // The EXPLICIT, loud plaintext-wire opt-in (#629). A bare boolean flag (no value): advance
            // ONE token, not two, or the loop spins.
            "--insecure-plaintext-wire" => {
                f.insecure_plaintext_wire = true;
                i += 1;
            }
            "--cluster-secret-file" => {
                f.cluster_secret_file = Some(take_value("--cluster-secret-file", args, &mut i)?);
            }
            // It has no value, so this goes on by one.
            "--insecure-plaintext-peers" => {
                f.insecure_plaintext_peers = true;
                i += 1;
            }
            "--max-preauth-connections" => {
                f.max_preauth_connections =
                    Some(take_number("--max-preauth-connections", args, &mut i)?);
            }
            "--preauth-rate-per-ip" => {
                f.preauth_rate_per_ip = Some(take_number("--preauth-rate-per-ip", args, &mut i)?);
            }
            "--auth-failure-lockout" => {
                f.auth_failure_lockout = Some(take_number("--auth-failure-lockout", args, &mut i)?);
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for serve")))
            }
            other => {
                return Err(CliError::Usage(format!(
                    "serve takes no positional arguments, got `{other}`"
                )))
            }
        }
    }
    Ok(f)
}

/// Parses the `serve` flag list with NO env layer, resolving every unset knob to its compiled
/// default. The convenience entry for unit tests that assert flag parsing and defaults; production
/// goes through [`parse_serve_flags_with_env`] with the real process environment (#89).
#[cfg(test)]
fn parse_serve_flags(args: &[String]) -> Result<ParsedServe, CliError> {
    parse_serve_flags_with_env(args, &|_| None)
}

/// The whole-file reader the production `serve` path uses to load `--config`: a plain
/// read-to-string. Mapped to a typed reader-error string so the file layer's
/// [`config_file::ConfigFileError::Read`] names the path and the IO failure. Tests inject an
/// in-memory reader instead, so the file-precedence and strict-validation tests are deterministic.
fn fs_config_reader(path: &str) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|e| e.to_string())
}

/// Parses the `serve` flag list into a [`ParsedServe`], resolving each knob with the
/// `flag > env > FILE > default` precedence (#85, #89, #382): an explicit CLI flag wins, else the
/// `IRONBUS_<flag>` env var, else the `--config` TOML FILE value, else the compiled default. Reads
/// the config file (when `--config` is set) through the real filesystem; the
/// [`parse_serve_flags_with_env_and_reader`] variant takes an injected reader for deterministic
/// tests of the file layer.
///
/// # Errors
/// A [`CliError::Usage`] for a bad flag/env value, a broken/invalid config file, or a coupled-set
/// violation.
fn parse_serve_flags_with_env(args: &[String], env: &EnvFn<'_>) -> Result<ParsedServe, CliError> {
    parse_serve_flags_with_env_and_reader(args, env, &fs_config_reader)
}

/// Parses the `serve` flag list with an injected config-file reader, resolving each knob with the
/// flag > env > FILE > default precedence (#85, #89, #382): an explicit CLI flag wins, else the
/// `IRONBUS_<flag>` env var read through the injected `env` seam, else the `--config` TOML FILE
/// value (read through `read`), else the compiled default. A bad value at any layer is a usage
/// error NAMING ITS SOURCE, exactly like a bad flag. Split into a flag-collection pass
/// ([`collect_serve_flags`]) and this resolution pass so the precedence lives in one place.
///
/// The FILE layer is inserted by COMPOSING the env seam: a combined `env-then-file` closure returns
/// the env value if set, else the file value, so the existing `flag > env > default` resolvers gain
/// the file layer with NO change to their relative order (a flag still beats env, env still beats
/// the file, the file still beats the default). With no `--config`, no file is read and the
/// resolution is byte-for-byte the historical flag > env > default.
///
/// # Errors
/// A [`CliError::Usage`] for a bad flag/env value, a broken/invalid config file (with path +
/// line/column), an unknown config key (unless `--allow-unknown-config`), or a coupled-set violation.
// One `resolve_*` call per knob: a single linear concern (resolve every flag against env/file/
// default) that reads better as one flat block than split across helpers, so the line count is
// allowed past the default ceiling, like `collect_serve_flags`.
#[allow(clippy::too_many_lines)]
fn parse_serve_flags_with_env_and_reader(
    args: &[String],
    env: &EnvFn<'_>,
    read: &dyn Fn(&str) -> Result<String, String>,
) -> Result<ParsedServe, CliError> {
    let f = collect_serve_flags(args)?;
    // Load the `--config` FILE layer (#85, #382), if any. It is read, parsed, and strictly
    // validated BEFORE any knob resolves; a broken/invalid file is a fatal usage error here, so the
    // broker never half-applies a config. With no `--config`, `file_layer` is `None` and the
    // resolution below is the historical flag > env > default, byte-for-byte.
    let file_layer = match &f.config {
        Some(path) => Some(
            config_file::load_config_file(path, f.allow_unknown_config, read)
                .map_err(|e| CliError::Usage(e.to_string()))?,
        ),
        None => None,
    };
    let reload = f
        .config
        .as_ref()
        .zip(file_layer.as_ref())
        .map(|(path, file)| reload::Origin {
            path: path.clone(),
            args: args.to_vec(),
            file: file.clone(),
        });
    // The combined env-then-file seam: env BEATS the file (env is the higher layer), so look env up
    // first and fall back to the file value. The existing `resolve_*` helpers consult THIS, so the
    // precedence becomes flag > env > FILE > default with no change to their internal logic.
    let combined = |name: &str| -> Option<String> {
        env(name).or_else(|| file_layer.as_ref().and_then(|fl| fl.lookup_env_name(name)))
    };
    let env: &EnvFn<'_> = &combined;
    // The named profile (#87) is resolved FIRST (flag > env), then its preset supplies the per-knob
    // DEFAULT for every knob below, so an explicit env var or flag for any knob still wins: the
    // effective precedence is profile < env < flag. No `--profile` (and no `IRONBUS_PROFILE`)
    // resolves to `balanced`, whose preset IS the compiled `DEFAULT_*` set, so zero-config behavior
    // is byte-identical to a broker that predates this flag. An unknown name is a usage error naming
    // its source and the accepted values.
    let profile_from_flag = f.profile.is_some();
    let profile = match resolve_opt_string("--profile", f.profile, env) {
        Some(raw) => Profile::parse(&raw).ok_or_else(|| {
            let source = if profile_from_flag {
                "--profile".to_string()
            } else {
                env_var_name("--profile")
            };
            CliError::Usage(format!(
                "`{source}` must be `edge-tiny`, `balanced`, or `throughput`, got `{raw}`"
            ))
        })?,
        None => Profile::DEFAULT,
    };
    let preset = profile.preset();
    // The disk-full policy is an enum string, so it resolves like a string but is then parsed: name
    // the source (the flag if it was explicit, else the env var) in a bad-value error so the
    // operator knows where it came from. The profile preset supplies the DEFAULT when neither flag
    // nor env set it, so e.g. `throughput` defaults to `drop-oldest` (still overridable).
    let policy_from_flag = f.disk_full_policy.is_some();
    let disk_full_policy_arg = resolve_string(
        "--disk-full-policy",
        f.disk_full_policy,
        env,
        preset.disk_full_policy.as_str(),
    );
    let disk_full_policy = DiskFullPolicyArg::parse(&disk_full_policy_arg).ok_or_else(|| {
        let source = if policy_from_flag {
            "--disk-full-policy".to_string()
        } else {
            env_var_name("--disk-full-policy")
        };
        CliError::Usage(format!(
            "`{source}` must be `drop-new` or `drop-oldest`, got `{disk_full_policy_arg}`"
        ))
    })?;
    // The named-stream STORAGE MODE (#597) resolves like the disk-full policy: an enum string with
    // flag > env > default (`per-stream`) precedence, parsed after resolution so a bad value names
    // its source. Not a profile preset (the mode is a data-dir layout choice, not a tuning knob),
    // and RESTART-ONLY: it is deliberately absent from the SIGHUP-reloadable subset, and the engine
    // fail-closed refuses a data dir laid out by the other mode anyway.
    let mode_from_flag = f.storage_mode.is_some();
    let storage_mode_arg =
        resolve_string("--storage-mode", f.storage_mode, env, DEFAULT_STORAGE_MODE);
    let storage_mode = StorageModeArg::parse(&storage_mode_arg).ok_or_else(|| {
        let source = if mode_from_flag {
            "--storage-mode".to_string()
        } else {
            env_var_name("--storage-mode")
        };
        CliError::Usage(format!(
            "`{source}` must be `per-stream` or `shared-wal`, got `{storage_mode_arg}`"
        ))
    })?;
    // The APPEND-SHARD count (#811): flag > env > default (`1`), parsed like the other enum-ish flags,
    // then RESOLVED against the storage mode in the one shared policy (`resolve_append_shards`): `auto`
    // -> core count (capped at `MAX_APPEND_SHARDS`); an explicit count is honored (clamped to the cap);
    // shared-WAL forces `1` and fail-closed REJECTS an explicit `> 1` (it shares one physical commit
    // log across all named streams and cannot shard the append plane). RESTART-ONLY and, in this
    // release, INERT: a resolved `> 1` does NOT yet spawn K actors (that is the owner-gated C8 flip), so
    // the broker runs a single append shard (K=1) regardless — the resolved count is a validated,
    // reported setting only.
    let shards_from_flag = f.append_shards.is_some();
    let append_shards_arg = resolve_string(
        "--append-shards",
        f.append_shards,
        env,
        DEFAULT_APPEND_SHARDS,
    );
    let append_shards_request = AppendShards::parse(&append_shards_arg).ok_or_else(|| {
        let source = if shards_from_flag {
            "--append-shards".to_string()
        } else {
            env_var_name("--append-shards")
        };
        CliError::Usage(format!(
            "`{source}` must be `auto` or a positive integer, got `{append_shards_arg}`"
        ))
    })?;
    let append_shards = resolve_append_shards(append_shards_request, storage_mode.to_engine())
        .map_err(|_shared_wal_cannot_shard| {
            let source = if shards_from_flag {
                "--append-shards".to_string()
            } else {
                env_var_name("--append-shards")
            };
            CliError::Usage(format!(
                "`{source} = {append_shards_arg}` cannot be combined with `--storage-mode shared-wal`: \
                 a shared-WAL broker shares one physical commit log across all named streams and cannot \
                 shard the append plane (use `auto`, which resolves to 1 under shared-WAL, or select \
                 `--storage-mode per-stream`)"
            ))
        })?;
    // The durability LEVEL (#341, #379) resolves like the disk-full policy: an enum string with
    // flag > env > default (`sync`) precedence, parsed after resolution so a bad value names its
    // source (the flag if explicit, else the env var). The default `sync` keeps the historical
    // power-loss-safe broker; the relaxed levels are strictly opt-in.
    let level_from_flag = f.durability_level.is_some();
    let durability_level_arg = resolve_string(
        "--durability-level",
        f.durability_level,
        env,
        DEFAULT_DURABILITY_LEVEL,
    );
    let durability_level = DurabilityLevelArg::parse(&durability_level_arg).ok_or_else(|| {
        let source = if level_from_flag {
            "--durability-level".to_string()
        } else {
            env_var_name("--durability-level")
        };
        CliError::Usage(format!(
            "`{source}` must be `sync`, `interval`, `async`, or `none`, got `{durability_level_arg}`"
        ))
    })?;
    // The durable-write IO-MODE (perf/iomode-direct) resolves the same way: flag > env > default
    // (`buffered`), parsed after resolution so a bad value names its source. The default keeps the
    // buffered `StdFile`; `direct`/`auto` request the SAFE T1 O_DIRECT tier (barrier kept). The
    // requested mode is resolved to a concrete strategy at boot, once the data dir exists
    // (`open_disk_engine`), where the substrate probe runs.
    let io_mode_from_flag = f.io_mode.is_some();
    let io_mode_arg = resolve_string("--io-mode", f.io_mode, env, DEFAULT_IO_MODE);
    let io_mode = ironbus_storage::substrate::IoMode::parse(&io_mode_arg).ok_or_else(|| {
        let source = if io_mode_from_flag {
            "--io-mode".to_string()
        } else {
            env_var_name("--io-mode")
        };
        CliError::Usage(format!(
            "`{source}` must be `buffered`, `direct`, or `auto`, got `{io_mode_arg}`"
        ))
    })?;
    // The log level and what to do about damaged segments resolve the same way.
    let log_level = resolve_choice(
        "--log-level",
        f.log_level.clone(),
        env,
        LogLevel::default().as_str(),
        LogLevel::parse,
        "`off`, `error`, `warn`, `info`, `debug` or `trace`",
    )?;
    let damaged_segments = resolve_choice(
        "--damaged-segments",
        f.damaged_segments,
        env,
        DamagedSegments::default().as_str(),
        DamagedSegments::parse,
        "`refuse` or `accept`",
    )?;
    // The compression CODEC (#12, #387) resolves like the disk-full policy: an enum string with
    // flag > env > default (`lz4`) precedence, parsed after resolution so a bad value names its
    // source (the flag if explicit, else the env var). `zstd` is rejected here on the default build
    // (it is the deferred opt-in feature), so an operator asking for it gets a clear usage error.
    let compression_from_flag = f.compression.is_some();
    let compression_arg = resolve_string("--compression", f.compression, env, DEFAULT_COMPRESSION);
    let compression = CompressionArg::parse(&compression_arg).ok_or_else(|| {
        let source = if compression_from_flag {
            "--compression".to_string()
        } else {
            env_var_name("--compression")
        };
        CliError::Usage(format!(
            "`{source}` must be `none` or `lz4` (zstd is a deferred opt-in feature, not available \
             on this build), got `{compression_arg}`"
        ))
    })?;
    // The storage BACKEND (#443) resolves like the disk-full policy: an enum string with
    // flag > env (`IRONBUS_STORAGE`, the IRONBUS_<FLAG> grammar) > default (`disk`) precedence,
    // parsed after resolution so a bad value names its source (the flag if explicit, else the env
    // var). The default `disk` keeps the historical durable broker byte-for-byte; the ephemeral
    // `memory` backend is strictly opt-in and further gated in `validate_storage`.
    let storage_from_flag = f.storage.is_some();
    let storage_arg = resolve_string("--storage", f.storage, env, DEFAULT_STORAGE);
    let storage = StorageArg::parse(&storage_arg).ok_or_else(|| {
        let source = if storage_from_flag {
            "--storage".to_string()
        } else {
            env_var_name("--storage")
        };
        CliError::Usage(format!(
            "`{source}` must be `disk` or `memory`, got `{storage_arg}`"
        ))
    })?;
    // The dead-letter EXCHANGE target list (V2-M4 #551, wired by #710): flag > env > FILE > default
    // (none), a comma-separated list of data-dir subdir names. Validated HERE by the exact rule the
    // engine enforces ([`ironbus_storage::dlq::DeadLetterExchange::new`]) so a bad target (invalid
    // chars, a reserved layout name like `streams`, a duplicate, or more than the bounded maximum)
    // is a typed USAGE error naming its source at parse time — caught by `--check-only` and
    // `config validate` — never a failed boot.
    let dlx_from_flag = f.dead_letter_exchange.is_some();
    let dead_letter_exchange: Vec<String> = match resolve_opt_string(
        "--dead-letter-exchange",
        f.dead_letter_exchange.clone(),
        env,
    ) {
        Some(raw) => {
            let targets: Vec<String> = raw
                .split(',')
                .map(|t| t.trim().to_string())
                .filter(|t| !t.is_empty())
                .collect();
            let source = if dlx_from_flag {
                "--dead-letter-exchange".to_string()
            } else {
                env_var_name("--dead-letter-exchange")
            };
            if let Err(e) = ironbus_storage::dlq::DeadLetterExchange::new(targets.clone()) {
                return Err(CliError::Usage(format!("`{source}`: {e}")));
            }
            targets
        }
        None => Vec::new(),
    };
    let encryption_key = resolve_encryption_key(f.encryption_key_file, f.encryption_key_id, env)?;
    let mut parsed = ParsedServe {
        addr: resolve_string("--addr", f.addr, env, DEFAULT_ADDR),
        // An empty value means none. A container image or a systemd unit sets the variable, and whoever uses it
        // cannot unset it there, only set it to something else.
        data_dir: resolve_opt_string("--data-dir", f.data_dir, env).filter(|dir| !dir.is_empty()),
        config: ServeConfig {
            // The active profile and its schema version are carried into the materialized config so
            // `cmd_serve` can log them; the per-knob values below take the PRESET as their default,
            // overridable by env/flag (profile < env < flag).
            profile,
            profile_schema_version: PROFILE_SCHEMA_VERSION,
            max_connections: resolve_number(
                "--max-connections",
                f.max_connections,
                env,
                preset.max_connections,
            )?,
            checkpoint_interval: resolve_number(
                "--checkpoint-interval",
                f.checkpoint_interval,
                env,
                preset.checkpoint_interval,
            )?,
            max_deliver: resolve_number("--max-deliver", f.max_deliver, env, preset.max_deliver)?,
            allow_unlimited_deliver: resolve_bool(
                "--allow-unlimited-deliver",
                f.allow_unlimited_deliver,
                env,
            )?,
            backoff_ms: resolve_number_list("--backoff-ms", f.backoff_ms, env)?,
            max_in_flight: resolve_number(
                "--max-in-flight",
                f.max_in_flight,
                env,
                preset.max_in_flight,
            )?,
            consumer_credit: resolve_number(
                "--consumer-credit",
                f.consumer_credit,
                env,
                preset.consumer_credit,
            )?,
            consumer_credit_bytes: resolve_number(
                "--consumer-credit-bytes",
                f.consumer_credit_bytes,
                env,
                preset.consumer_credit_bytes,
            )?,
            max_segment_bytes: resolve_number(
                "--max-segment-bytes",
                f.max_segment_bytes,
                env,
                preset.max_segment_bytes,
            )?,
            max_total_bytes: resolve_number(
                "--max-total-bytes",
                f.max_total_bytes,
                env,
                DEFAULT_MAX_TOTAL_BYTES,
            )?,
            min_free_bytes: resolve_opt_number("--min-free-bytes", f.min_free_bytes, env)?,
            tindex_stride_records: resolve_number(
                "--tindex-stride-records",
                f.tindex_stride_records,
                env,
                DEFAULT_TINDEX_STRIDE_RECORDS,
            )?,
            max_retained_bytes: resolve_number(
                "--max-retained-bytes",
                f.max_retained_bytes,
                env,
                DEFAULT_MAX_RETAINED_BYTES,
            )?,
            max_age_ms: resolve_number("--max-age-ms", f.max_age_ms, env, DEFAULT_MAX_AGE_MS)?,
            max_messages: resolve_number(
                "--max-messages",
                f.max_messages,
                env,
                DEFAULT_MAX_MESSAGES,
            )?,
            // OPT-IN key compaction (#337), OFF by default: not a profile preset (it is a per-topic
            // changelog policy), so it resolves from the `--compact` flag / `IRONBUS_COMPACT` env only.
            compact: resolve_bool("--compact", f.compact, env)?,
            max_groups: resolve_number("--max-groups", f.max_groups, env, preset.max_groups)?,
            shares_keys: !f.key_shared_groups.is_empty(),
            max_streams: resolve_number("--max-streams", f.max_streams, env, preset.max_streams)?,
            max_open_streams: resolve_number(
                "--max-open-streams",
                f.max_open_streams,
                env,
                preset.max_open_streams,
            )?,
            group_idle_evict_ms: resolve_number(
                "--group-idle-evict-ms",
                f.group_idle_evict_ms,
                env,
                DEFAULT_GROUP_IDLE_EVICT_MS,
            )?,
            group_expiry_ms: resolve_number(
                "--group-expiry-ms",
                f.group_expiry_ms,
                env,
                DEFAULT_GROUP_EXPIRY_MS,
            )?,
            // The refuse-to-boot RAM ceiling (#115): the profile preset supplies the default (0 = off
            // for balanced/throughput, 64 MiB for edge-tiny), still overridable by env/flag, so an
            // operator can set the ceiling to the device/cgroup limit or override the edge-tiny one.
            ram_ceiling_bytes: resolve_number(
                "--ram-ceiling-bytes",
                f.ram_ceiling_bytes,
                env,
                preset.ram_ceiling_bytes,
            )?,
            disk_full_policy,
            storage_mode,
            append_shards,
            visibility_ms: resolve_number(
                "--visibility-timeout-ms",
                f.visibility_ms,
                env,
                preset.visibility_ms,
            )?,
            enable_admin: resolve_bool("--enable-admin", f.enable_admin, env)?,
            // OTLP span export (#352): off by default; the endpoint has no compiled default (falls
            // back in the server crate when on). flag > env > default, exactly like the other knobs.
            enable_otlp_export: resolve_bool("--enable-otlp-export", f.enable_otlp_export, env)?,
            otlp_endpoint: resolve_opt_string("--otlp-endpoint", f.otlp_endpoint, env),
            otlp_sample_ratio: resolve_number(
                "--otlp-sample-ratio",
                f.otlp_sample_ratio,
                env,
                DEFAULT_OTLP_SAMPLE_RATIO,
            )?,
            health_liveness_window_ms: resolve_number(
                "--health-liveness-window-ms",
                f.health_liveness_window_ms,
                env,
                DEFAULT_HEALTH_LIVENESS_WINDOW_MS,
            )?,
            actor_watchdog_bound_ms: resolve_number(
                "--actor-watchdog-bound-ms",
                f.actor_watchdog_bound_ms,
                env,
                DEFAULT_ACTOR_WATCHDOG_BOUND_MS,
            )?,
            health_allow_public: resolve_bool("--health-allow-public", f.health_allow_public, env)?,
            // #878: the dedup caps take their default from the PROFILE PRESET (edge-tiny lowers them so
            // the charged dedup RAM term fits its 64 MiB ceiling; balanced/throughput keep the shipped
            // default), still overridable by env/flag — exactly like `ram_ceiling_bytes` above.
            dedup_max_ids: resolve_number(
                "--dedup-max-ids",
                f.dedup_max_ids,
                env,
                preset.dedup_max_ids,
            )?,
            dedup_window_ms: resolve_number(
                "--dedup-window-ms",
                f.dedup_window_ms,
                env,
                DEFAULT_DEDUP_WINDOW_MS,
            )?,
            dedup_max_producers: resolve_number(
                "--dedup-max-producers",
                f.dedup_max_producers,
                env,
                preset.dedup_max_producers,
            )?,
            // #909: the prepared cap takes its default from the PROFILE PRESET (edge-tiny lowers it so the
            // charged prepared-payload RAM term fits its 64 MiB ceiling; balanced/throughput keep the
            // shipped default), still overridable by env/flag — exactly like the dedup caps above.
            max_prepared: resolve_number(
                "--max-prepared",
                f.max_prepared,
                env,
                preset.max_prepared,
            )?,
            // #958: the OPTIONAL exact byte budget takes its default from the profile preset (OFF = `0`
            // everywhere), still overridable by env/flag — the byte-side sibling of `--max-prepared`.
            max_prepared_bytes: resolve_number(
                "--max-prepared-bytes",
                f.max_prepared_bytes,
                env,
                preset.max_prepared_bytes,
            )?,
            txn_timeout_ms: resolve_number(
                "--txn-timeout-ms",
                f.txn_timeout_ms,
                env,
                DEFAULT_TXN_TIMEOUT_MS,
            )?,
            // The durability level and its interval triggers (#341, #379). The level is resolved
            // above (flag > env > default `sync`); the interval triggers take their defaults when not
            // set, overridable by env/flag. `async`/`none` are gated behind `--async-loss-ack` in
            // `validate_serve_config`, never reachable by accident.
            durability_level,
            // The durable-write io-mode (perf/iomode-direct); default `buffered`. Resolved to a
            // concrete strategy at boot (`open_disk_engine`) once the data dir exists and the
            // substrate probe can run. Never weakens durability — the barrier is kept in every mode.
            io_mode,
            // The compression codec (#12, #387); default `lz4` per ADR-0003, `none` stores raw.
            compression,
            flush_interval_ms: resolve_number(
                "--flush-interval-ms",
                f.flush_interval_ms,
                env,
                DEFAULT_FLUSH_INTERVAL_MS,
            )?,
            flush_max_bytes: resolve_number(
                "--flush-max-bytes",
                f.flush_max_bytes,
                env,
                DEFAULT_FLUSH_MAX_BYTES,
            )?,
            // The DEPRECATED group-commit gather (#454, #472; retired by #1040): still resolved
            // (flag > env > default) and validated for config compatibility, then IGNORED — the
            // pipelined sync tier's self-clocking group commit replaced the wall-clock window. A
            // non-default value draws a one-line startup deprecation warning.
            commit_gather_us: resolve_number(
                "--commit-gather-us",
                f.commit_gather_us,
                env,
                DEFAULT_COMMIT_GATHER_US,
            )?,
            // The pipelined sync tier's dirty-byte admission bound (#1040, INV-9): the most
            // UNSYNCED record bytes the append actor admits before throttling a producer until
            // the in-flight fdatasync completes. Default 16 MiB; explicit `0` disables the bound.
            sync_max_dirty_bytes: resolve_number(
                "--sync-max-dirty-bytes",
                f.sync_max_dirty_bytes,
                env,
                ironbus_server::engine::DEFAULT_SYNC_MAX_DIRTY_BYTES,
            )?,
            async_loss_ack: resolve_bool("--async-loss-ack", f.async_loss_ack, env)?,
            // The storage backend (#443), resolved above (flag > env > default `disk`); the
            // ephemeral consent resolves like the other bare safety flags. `memory` without the
            // consent (or without a byte cap) is refused in `validate_storage`, never by accident.
            storage,
            ephemeral_loss_ack: resolve_bool("--ephemeral-loss-ack", f.ephemeral_loss_ack, env)?,
            // The backpressure controls (#68, #69). Every knob DEFAULTS to its disabling value, so a
            // zero-config broker behaves exactly as today; an operator opts in per knob. CoDel and the
            // retry budget and the fire-and-forget bucket default OFF; the egress limiter defaults to
            // its floor (16) and is always bounded to [4, 128].
            codel_target_ms: resolve_number(
                "--codel-target-ms",
                f.codel_target_ms,
                env,
                DEFAULT_CODEL_TARGET_MS,
            )?,
            codel_interval_ms: resolve_number(
                "--codel-interval-ms",
                f.codel_interval_ms,
                env,
                DEFAULT_CODEL_INTERVAL_MS,
            )?,
            retry_budget_ratio_per_million: resolve_number(
                "--retry-budget-ratio-ppm",
                f.retry_budget_ratio_per_million,
                env,
                DEFAULT_RETRY_BUDGET_RATIO_PER_MILLION,
            )?,
            retry_budget_window_ms: resolve_number(
                "--retry-budget-window-ms",
                f.retry_budget_window_ms,
                env,
                DEFAULT_RETRY_BUDGET_WINDOW_MS,
            )?,
            fire_and_forget_msg_rate: resolve_number(
                "--fire-and-forget-msg-rate",
                f.fire_and_forget_msg_rate,
                env,
                DEFAULT_FIRE_AND_FORGET_MSG_RATE,
            )?,
            fire_and_forget_byte_rate: resolve_number(
                "--fire-and-forget-byte-rate",
                f.fire_and_forget_byte_rate,
                env,
                DEFAULT_FIRE_AND_FORGET_BYTE_RATE,
            )?,
            fire_and_forget_refill_ms: resolve_number(
                "--fire-and-forget-refill-ms",
                f.fire_and_forget_refill_ms,
                env,
                DEFAULT_FIRE_AND_FORGET_REFILL_MS,
            )?,
            egress_limit: resolve_number(
                "--egress-limit",
                f.egress_limit,
                env,
                DEFAULT_EGRESS_LIMIT,
            )?,
            // How long a consumer waits for messages: flag > env > default `0` (not at all).
            consume_longpoll_ms: resolve_number(
                "--consume-longpoll-ms",
                f.consume_longpoll_ms,
                env,
                DEFAULT_CONSUME_LONGPOLL_MS,
            )?,
            // Zero-copy `sendfile(2)` delivery (#1034 / #658) is AUTO-ON by default; the
            // `--no-zero-copy-sendfile` kill-switch (flag > env) flips it off. The resolve is on the
            // NEGATED flag, so the resolved value is `true` unless the operator opted out.
            zero_copy_sendfile: !resolve_bool(
                "--no-zero-copy-sendfile",
                f.disable_zero_copy_sendfile,
                env,
            )?,
            // The `sendfile(2)` min-splice threshold (#1198), flag > env > the 64 KiB default: a
            // spliceable run below it takes the byte-identical copy path (the splice's fixed per-run
            // costs only pay above it); `0` splices every non-empty run.
            min_splice_bytes: resolve_number(
                "--min-splice-bytes",
                f.min_splice_bytes,
                env,
                ironbus_server::engine::DEFAULT_MIN_SPLICE_BYTES,
            )?,
            // V2-M4 routing richness (#549/#551), the #710 serve surface. Each defaults to its
            // disabling value (no TTL, no exchange, expired-routing off), so a zero-config broker
            // is byte-for-byte the historical fixed-`dlq/` broker.
            default_message_ttl_ms: resolve_number(
                "--default-message-ttl-ms",
                f.default_message_ttl_ms,
                env,
                DEFAULT_MESSAGE_TTL_MS_OFF,
            )?,
            // The maximum accepted per-message delivery delay (V2-M4 #555), flag > env > the
            // 3-day default; `0` = unbounded (the operator accepts the retention pin).
            max_delay_ms: resolve_number(
                "--max-delay-ms",
                f.max_delay_ms,
                env,
                DEFAULT_MAX_DELAY_MS,
            )?,
            dead_letter_exchange,
            dead_letter_expired: resolve_bool("--dead-letter-expired", f.dead_letter_expired, env)?,
            // The fsync-headroom admission window (#378), flag > env > default `0` (OFF), so a
            // zero-config broker is unchanged; a non-zero value bounds the un-fsynced write frontier.
            wal_fsync_headroom_bytes: resolve_number(
                "--wal-fsync-headroom-bytes",
                f.wal_fsync_headroom_bytes,
                env,
                DEFAULT_WAL_FSYNC_HEADROOM_BYTES,
            )?,
            // The graceful-drain timeout (#637), flag > env > default 30 s, validated on every
            // platform (the drain runs only on the Unix serve path, but the knob is parsed everywhere
            // so `config validate` is faithful cross-platform). `0` = wait indefinitely.
            drain_timeout_ms: resolve_number(
                "--drain-timeout-ms",
                f.drain_timeout_ms,
                env,
                DEFAULT_DRAIN_TIMEOUT_MS,
            )?,
            // The security audit-event sink (#635), flag > env > default `None` (off). A reference,
            // never an inline secret: `stderr` or `@<path>`.
            audit_log: resolve_opt_string("--audit-log", f.audit_log.clone(), env),
            log_level,
            damaged_segments,
            encryption_key,
        },
        key_shared_groups: f.key_shared_groups,
        broadcast_groups: f.broadcast_groups,
        health_addr: resolve_opt_string("--health-addr", f.health_addr, env),
        // Seeded below from the file layer (warnings + the explicit-retention-request flag);
        // empty/false with no `--config`, so the zero-config path carries nothing new.
        config_warnings: Vec::new(),
        retention_requested: false,
        reload,
        cluster: f.cluster.resolve()?,
        // The cross-cluster GEO config (#623) + the DOMAIN NAMESPACE (#624): empty (no
        // `--mirror`/`--source`) is the non-geo default — NO geo plane, byte-for-byte today's broker. The
        // domain resolver (`--cluster-domain` + `--cluster-link`) resolves any `@<domain>/<stream>` origin
        // reference to a concrete address at parse time, so the downstream pull plane is unchanged; a raw
        // `<addr>/<stream>` origin never touches the namespace (the back-compat path). A malformed
        // spec/domain/link is a typed usage error here, fail-closed before any side effect.
        geo: parse_geo_config(
            &f.mirrors,
            &f.sources,
            &build_domain_resolver(f.cluster_domain.as_deref(), &f.cluster_links)?,
        )?,
        // The EDGE LEAF-SPOKE config (#625): empty (no `--leaf-hub`) is the non-leaf default — NO leaf
        // plane, byte-for-byte today's broker. A present `--leaf-hub` makes this node a LEAF that dials
        // OUTBOUND to the hub; the hub address resolves through the SAME domain resolver (a `@domain` hub)
        // or a raw `host:port`. A malformed spec / a missing hub for a declared bridge / a local stream
        // configured as BOTH a mirror and a forward (the loop-safety guard) is a typed usage error here,
        // fail-closed before any side effect.
        leaf: parse_leaf_config(
            f.leaf_hub.as_deref(),
            &f.leaf_mirrors,
            &f.leaf_forwards,
            &build_domain_resolver(f.cluster_domain.as_deref(), &f.cluster_links)?,
        )?,
        // The GATEWAY / SUPERCLUSTER FEDERATION config (#626): empty (no `--gateway-domain`/`--gateway`/
        // `--federate`) is the non-federated default — NO federation plane, byte-for-byte today's broker. A
        // present `--gateway-domain` makes this node a peer in a SYMMETRIC supercluster; `--gateway`
        // declares the peer endpoints and `--federate` the cross-cluster streams. The own-domain falls back
        // to `--cluster-domain` when only the latter is set, so the geo-namespace and federation identities
        // are one. A malformed spec / a peer naming this cluster / a duplicate local / a peer-origin stream
        // with no `--gateway` (the loop-safety + no-leakage guards) is a typed usage error here,
        // fail-closed before any side effect.
        federation: parse_federation_config(
            f.gateway_domain.as_deref().or(f.cluster_domain.as_deref()),
            &f.gateways,
            &f.federates,
        )?,
        // The leaf-hub serve enablement (#738, follow-up to #732/#734): `None` (no `--leaf-hub-serve`) is the
        // default — NO leaf-hub listener, byte-for-byte today's broker. A present, valid receive-stream name
        // makes this node a leaf HUB; an empty / over-long stream name is a typed usage error here.
        leaf_hub_serve: parse_leaf_hub_serve(f.leaf_hub_serve.as_deref())?,
        // Transport security material + auth references + pre-auth DoS knobs (#629/#631/#633): paths
        // resolved with flag > env > default; the bind guard + StrictModes + identity-table load run
        // at `cmd_serve` (after the bind is classified). The DoS knobs take their safe defaults.
        transport: TransportSecurityFlags {
            tls_cert: resolve_opt_string("--tls-cert", f.tls_cert, env),
            tls_key: resolve_opt_string("--tls-key", f.tls_key, env),
            tls_client_ca: resolve_opt_string("--tls-client-ca", f.tls_client_ca, env),
            auth_config: resolve_opt_string("--auth-config", f.auth_config, env),
            // The explicit plaintext-wire opt-in (#629): flag > env > default false. Resolved here so
            // the bind decision (and the `IRONBUS_INSECURE_PLAINTEXT_WIRE` env path) see one value.
            insecure_plaintext_wire: resolve_bool(
                "--insecure-plaintext-wire",
                f.insecure_plaintext_wire,
                env,
            )?,
            cluster_secret_file: resolve_opt_string(
                "--cluster-secret-file",
                f.cluster_secret_file,
                env,
            ),
            insecure_plaintext_peers: resolve_bool(
                "--insecure-plaintext-peers",
                f.insecure_plaintext_peers,
                env,
            )?,
            max_preauth_connections: resolve_number(
                "--max-preauth-connections",
                f.max_preauth_connections,
                env,
                DEFAULT_MAX_PREAUTH_CONNECTIONS,
            )?,
            preauth_rate_per_ip: resolve_number(
                "--preauth-rate-per-ip",
                f.preauth_rate_per_ip,
                env,
                DEFAULT_PREAUTH_RATE_PER_IP,
            )?,
            auth_failure_lockout: resolve_number(
                "--auth-failure-lockout",
                f.auth_failure_lockout,
                env,
                DEFAULT_AUTH_FAILURE_LOCKOUT,
            )?,
        },
    };
    // Fold in the FILE layer's non-fatal warnings and its explicit-retention-request flag, then run
    // the WHOLE-config coupled-set validation as a UNIT (#86, #382, docs/CONFIG.md section 4): every
    // cross-key rule, collected at once. A fatal violation is a usage error here (the broker never
    // half-applies a config); the warnings are surfaced by `cmd_serve`. The per-flag range checks
    // (validate_serve_config) still run later in finish_serve; this adds the cross-key set.
    if let Some(fl) = &file_layer {
        parsed.config_warnings.extend(fl.warnings().iter().cloned());
        parsed.retention_requested = fl.retention_requested();
    }
    let verdict = coupled_set_verdict(&parsed.config, parsed.retention_requested);
    if let Some(first) = verdict.errors.first() {
        return Err(CliError::Usage(format!("config error: {first}")));
    }
    parsed
        .config_warnings
        .extend(verdict.warnings.iter().cloned());
    // Coupled-set WARNING (#549/#551, #710): `--dead-letter-expired` has an effect only when a
    // dead-letter exchange is configured — with none, an expired message is always reclaimed by
    // retention. A no-op setting is surfaced loudly (never silently swallowed), but does not fail
    // the start: the operator may be staging a rollout that adds the exchange next.
    if parsed.config.dead_letter_expired && parsed.config.dead_letter_exchange.is_empty() {
        parsed.config_warnings.push(
            "dead_letter_expired is set but no dead-letter exchange is configured: expired \
             messages are reclaimed by retention, not dead-lettered (set --dead-letter-exchange \
             to route them)"
                .to_string(),
        );
    }
    let links_warning = unfinished_links_warning(&parsed);
    let cluster_warning = parsed.cluster.as_ref().and_then(ClusterConfig::warning);
    parsed.config_warnings.extend(links_warning);
    parsed.config_warnings.extend(cluster_warning);
    Ok(parsed)
}

/// What clients should not expect yet of the configured links to other clusters: mirrors, leaf nodes and
/// federation copy messages, but the logs with these copies are not connected to the streams of the broker.
fn unfinished_links_warning(parsed: &ParsedServe) -> Option<String> {
    let bridges = &parsed.leaf.bridges;
    let copies = !parsed.geo.is_empty()
        || !parsed.federation.mirrored_streams().is_empty()
        || bridges.iter().any(|b| b.mirror_local_stream.is_some())
        || parsed.leaf_hub_serve.is_some();
    let forwards = bridges.iter().any(|b| b.forward_local_stream.is_some());
    let serves = !parsed.federation.served_streams().is_empty();
    let gaps: Vec<&str> = [
        (
            copies,
            "clients cannot read what this broker copies or receives from others",
        ),
        (
            forwards,
            "`--leaf-forward` does not send what clients publish",
        ),
        (
            serves,
            "`--federate` serves the default stream, whatever the name",
        ),
    ]
    .into_iter()
    .filter_map(|(applies, gap)| applies.then_some(gap))
    .collect();
    (!gaps.is_empty()).then(|| {
        let gaps = gaps.join("; ");
        format!("links between clusters are not finished: {gaps} (issue 1075)")
    })
}

/// Builds the IO-free [`ironbus_core::config::ResolvedConfig`] view from the assembled
/// [`ServeConfig`] and runs the whole-config coupled-set validation (#86, #382). The max-record /
/// frame-overhead floor uses the compiled record-format constants (the largest record the broker
/// accepts and the per-record header), so the segment-fit rule is checked against the real format.
/// `retention_requested` is true only when the operator EXPLICITLY asked for retention (set a
/// retention key in the config FILE), so the "retention requested but all off" rule fires only then.
fn coupled_set_verdict(
    config: &ServeConfig,
    retention_requested: bool,
) -> ironbus_core::config::ConfigVerdict {
    ironbus_core::config::validate_coupled_sets(&resolved_view(config, retention_requested))
}

/// Builds the IO-free [`ironbus_core::config::ResolvedConfig`] cross-key view from the assembled
/// [`ServeConfig`], the neutral struct both the coupled-set validator and the reload engine read.
/// The max-record / frame-overhead floor uses the compiled record-format constants, so the
/// segment-fit rule is checked against the real on-disk format.
fn resolved_view(
    config: &ServeConfig,
    retention_requested: bool,
) -> ironbus_core::config::ResolvedConfig {
    ironbus_core::config::ResolvedConfig {
        segment_bytes: config.max_segment_bytes,
        // `max_record_bytes = 0`: there is no configurable per-record CAP knob today (the shipped
        // storage writes an oversized record to its OWN segment, so a segment is NOT required to
        // exceed the 16 MiB record-format ceiling, which would wrongly reject the valid 8 MiB
        // `edge-tiny` segment). The segment-fit coupled-set rule is wired in the core validator and
        // fires the moment a `storage.max_record_bytes` knob lands; until then `0` skips it and the
        // shipped `>= MIN_MAX_SEGMENT_BYTES` floor (checked in `validate_serve_config`) is the bound.
        max_record_bytes: 0,
        frame_overhead: ironbus_core::format::RECORD_HEADER_LEN as u64,
        durability_level: map_durability_level(config.durability_level),
        flush_interval_ms: config.flush_interval_ms,
        flush_max_bytes: config.flush_max_bytes,
        async_loss_ack: config.async_loss_ack,
        max_retained_bytes: config.max_retained_bytes,
        max_age_ms: config.max_age_ms,
        max_messages: config.max_messages,
        retention_requested,
        max_total_bytes: config.max_total_bytes,
        disk_full_policy_drop_oldest: matches!(
            config.disk_full_policy,
            DiskFullPolicyArg::DropOldest
        ),
        compact: config.compact,
        // The durability none/async gate and the interval-trigger check are the shipped
        // `validate_durability`'s job (it runs first in `validate_serve_config` with the canonical
        // operator messages), so the coupled-set validator does NOT re-run them here.
        enforce_durability_gate: false,
    }
}

/// Maps the CLI's durability-arg enum onto the IO-free core's [`ironbus_core::config::DurabilityLevel`]
/// the coupled-set validator reasons about, so the cross-key durability checks live in the pure core.
fn map_durability_level(level: DurabilityLevelArg) -> ironbus_core::config::DurabilityLevel {
    match level {
        DurabilityLevelArg::Sync => ironbus_core::config::DurabilityLevel::Sync,
        DurabilityLevelArg::Interval => ironbus_core::config::DurabilityLevel::Interval,
        DurabilityLevelArg::Async => ironbus_core::config::DurabilityLevel::Async,
        DurabilityLevelArg::None => ironbus_core::config::DurabilityLevel::None,
    }
}

/// Builds the cross-cluster DOMAIN [`DomainResolver`] (#624, V2-C7-I2) from `--cluster-domain` (this
/// cluster's own domain) + the repeated `--cluster-link <domain>=<addr>` flags, or an EMPTY resolver when
/// none are given (the non-namespaced default; a `@domain/stream` reference then resolves to nothing).
/// Fail-closed: a malformed own-domain, a malformed link spec, an empty link address, or a duplicate link
/// domain is a typed usage error before any side effect.
///
/// The own domain is OPTIONAL: it only changes self-reference handling (a `@<own>/stream` reference is a
/// typed error rather than a remote dial). The link table is the ONLY source of a remote dial address (no
/// auto-discovery), so an unconfigured domain in a reference is a typed error at resolution time.
fn build_domain_resolver(
    cluster_domain: Option<&str>,
    cluster_links: &[String],
) -> Result<DomainResolver, CliError> {
    let own = match cluster_domain {
        Some(id) => Some(Domain::parse(id).map_err(|e| {
            CliError::Usage(format!("invalid `--cluster-domain` value `{id}`: {e}"))
        })?),
        None => None,
    };
    let mut resolver = DomainResolver::new(own);
    let mut seen: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for spec in cluster_links {
        let (domain_str, addr) = spec.split_once('=').ok_or_else(|| {
            CliError::Usage(format!(
                "`--cluster-link` must be `<domain>=<addr>` (e.g. `--cluster-link east=10.0.0.1:7500`), \
                 got `{spec}`"
            ))
        })?;
        let domain = Domain::parse(domain_str).map_err(|e| {
            CliError::Usage(format!("invalid `--cluster-link` domain in `{spec}`: {e}"))
        })?;
        if addr.is_empty() {
            return Err(CliError::Usage(format!(
                "`--cluster-link` endpoint address is empty in `{spec}`"
            )));
        }
        if !seen.insert(domain.as_str().to_string()) {
            return Err(CliError::Usage(format!(
                "`--cluster-link` domain `{domain}` is declared more than once (in `{spec}`); each \
                 remote domain maps to exactly one endpoint"
            )));
        }
        resolver.add_link(domain, addr.to_string());
    }
    Ok(resolver)
}

/// Builds the validated cross-cluster [`GeoConfig`] (#623, V2-C7-I1) from the repeated `--mirror` /
/// `--source` specs, or an EMPTY config when none are given (the non-geo default). Fail-closed: a
/// malformed spec, an empty local name, a duplicate local stream across mirror/source, or an origin spec
/// missing its `<addr>/<stream>` shape is a typed usage error before any side effect.
///
/// `--mirror <local>=<origin-addr>/<origin-stream>` (exactly ONE origin, read-only).
/// `--source <local>=<addr1>/<stream1>,<addr2>/<stream2>,...` (one or more origins, fan-in).
///
/// Each origin is EITHER a raw `<addr>/<stream>` (the #623/#728 back-compat path) OR a domain-QUALIFIED
/// `@<domain>/<stream>` reference (#624). A domain reference is resolved through `resolver` to its
/// configured endpoint address at parse time, so it flows into the SAME [`GeoOrigin`] a raw reference does
/// and the downstream pull plane is unchanged. A self-domain / unconfigured-domain reference is a typed
/// usage error here (fail-closed, no silent leakage).
fn parse_geo_config(
    mirrors: &[String],
    sources: &[String],
    resolver: &DomainResolver,
) -> Result<GeoConfig, CliError> {
    let mut streams = Vec::new();
    let mut seen_local: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();

    for spec in mirrors {
        let (local, origins_str) = split_geo_spec("--mirror", spec)?;
        let origins = parse_geo_origins("--mirror", spec, origins_str, resolver)?;
        if origins.len() != 1 {
            return Err(CliError::Usage(format!(
                "`--mirror` declares exactly ONE origin (a read-only single-origin replica); use \
                 `--source` for fan-in. Got {} origins in `{spec}`",
                origins.len()
            )));
        }
        if !seen_local.insert(local.clone()) {
            return Err(CliError::Usage(format!(
                "geo local stream `{local}` is declared more than once (in `{spec}`); each local \
                 mirror/source name must be unique"
            )));
        }
        streams.push(GeoStreamConfig {
            local_stream: local,
            mode: GeoMode::Mirror(origins.into_iter().next().expect("exactly one origin")),
        });
    }

    for spec in sources {
        let (local, origins_str) = split_geo_spec("--source", spec)?;
        let origins = parse_geo_origins("--source", spec, origins_str, resolver)?;
        if origins.is_empty() {
            return Err(CliError::Usage(format!(
                "`--source` needs at least one `<addr>/<stream>` origin (in `{spec}`)"
            )));
        }
        if !seen_local.insert(local.clone()) {
            return Err(CliError::Usage(format!(
                "geo local stream `{local}` is declared more than once (in `{spec}`); each local \
                 mirror/source name must be unique"
            )));
        }
        streams.push(GeoStreamConfig {
            local_stream: local,
            mode: GeoMode::Source(origins),
        });
    }

    Ok(GeoConfig { streams })
}

/// Split a `--mirror`/`--source` spec into `(local_stream, origins_str)` at the FIRST `=`. Fail-closed on
/// a missing `=` or an empty local name.
fn split_geo_spec<'a>(flag: &str, spec: &'a str) -> Result<(String, &'a str), CliError> {
    let (local, origins) = spec.split_once('=').ok_or_else(|| {
        CliError::Usage(format!(
            "`{flag}` must be `<local>=<addr>/<stream>` (e.g. \
             `{flag} mirror-orders=10.0.0.1:7500/orders`), got `{spec}`"
        ))
    })?;
    if local.is_empty() {
        return Err(CliError::Usage(format!(
            "`{flag}` local stream name is empty in `{spec}`; the default stream (`\"\"`) cannot be a \
             mirror/source"
        )));
    }
    Ok((local.to_string(), origins))
}

/// Parse a comma-separated list of origin specs into [`GeoOrigin`]s, where each is EITHER a raw
/// `<addr>/<stream>` (the back-compat #623/#728 path) OR a domain-qualified `@<domain>/<stream>` reference
/// (#624) resolved through `resolver`. Fail-closed on a missing `/`, an empty addr, an over-long origin
/// stream name, or a domain reference that is a self-reference / names an unconfigured domain.
///
/// The first byte CLASSIFIES the origin with no guesswork: a leading `@` is a domain reference (it never
/// appears in a raw `host:port`); anything else is a raw address. Both produce the same [`GeoOrigin`]
/// `{ addr, stream }`, so the downstream pull plane never sees a domain.
fn parse_geo_origins(
    flag: &str,
    spec: &str,
    origins: &str,
    resolver: &DomainResolver,
) -> Result<Vec<GeoOrigin>, CliError> {
    let mut out = Vec::new();
    for one in origins.split(',') {
        // CLASSIFY: a `@<domain>/<stream>` reference (#624) resolves through the link table to a concrete
        // address; a raw `<addr>/<stream>` (no `@`) takes the historical path. `DomainRef::parse` returns
        // `Ok(None)` for a non-`@` spec, so the match cleanly separates the two without re-checking the
        // sigil here.
        let maybe_ref = DomainRef::parse(one).map_err(|e| {
            CliError::Usage(format!(
                "`{flag}` domain reference `{one}` (in `{spec}`): {e}"
            ))
        })?;
        let (addr, stream) = if let Some(reference) = maybe_ref {
            // A domain reference resolves ONLY through the explicit `--cluster-link` table (no
            // auto-discovery): a self-reference or an unconfigured domain is a typed usage error.
            resolver.resolve(&reference).map_err(|e| {
                CliError::Usage(format!(
                    "`{flag}` cannot resolve domain reference `{one}` (in `{spec}`): {e}"
                ))
            })?
        } else {
            // The raw-address path, unchanged: split at the FIRST `/` so the addr keeps its
            // `host:port` and the stream is the remainder.
            let (addr, stream) = one.split_once('/').ok_or_else(|| {
                CliError::Usage(format!(
                    "`{flag}` origin must be `<addr>/<stream>` or `@<domain>/<stream>` (e.g. \
                     `10.0.0.1:7500/orders` or `@east/orders`), got `{one}` in `{spec}`"
                ))
            })?;
            if addr.is_empty() {
                return Err(CliError::Usage(format!(
                    "`{flag}` origin address is empty in `{one}` (in `{spec}`)"
                )));
            }
            (addr.to_string(), stream.to_string())
        };
        if stream.len() > ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN {
            return Err(CliError::Usage(format!(
                "`{flag}` origin stream name `{stream}` is over the {}-byte cap (in `{spec}`)",
                ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN
            )));
        }
        out.push(GeoOrigin { addr, stream });
    }
    Ok(out)
}

/// Builds the validated EDGE LEAF-SPOKE [`LeafConfig`] (#625, V2-C7-I3) from `--leaf-hub` + the repeated
/// `--leaf-mirror` / `--leaf-forward` specs, or an EMPTY config when no `--leaf-hub` is given (the
/// non-leaf default). Fail-closed: a bridge declared with no `--leaf-hub`, a malformed spec, an empty
/// local name, a duplicate local stream, or a local stream configured as BOTH a mirror and a forward (the
/// loop-safety guard) is a typed usage error before any side effect.
///
/// `--leaf-hub <addr-or-@domain>` — the hub this node is a leaf of, dialed OUTBOUND. A `@<domain>` value
/// resolves through the SAME `--cluster-link` table the geo plane uses (no auto-discovery); a raw
/// `host:port` is used directly. (A `@domain` hub names a CLUSTER, not a stream, so any stream remainder on
/// the reference is ignored — the per-bridge `--leaf-mirror`/`--leaf-forward` carry the hub stream names.)
/// `--leaf-mirror <local>=<hub-stream>` — a read-only local mirror of a hub stream (DOWN).
/// `--leaf-forward <local>=<hub-stream>` — forward a local stream up to a hub stream (UP, write-through).
fn parse_leaf_config(
    leaf_hub: Option<&str>,
    leaf_mirrors: &[String],
    leaf_forwards: &[String],
    resolver: &DomainResolver,
) -> Result<LeafConfig, CliError> {
    // No `--leaf-hub` => the non-leaf default. A `--leaf-mirror`/`--leaf-forward` without a hub is a typed
    // usage error (a bridge needs a hub to dial), surfaced by `LeafConfig::validate` below.
    let Some(hub_spec) = leaf_hub else {
        if !leaf_mirrors.is_empty() || !leaf_forwards.is_empty() {
            return Err(CliError::Usage(
                "`--leaf-mirror`/`--leaf-forward` require `--leaf-hub <addr-or-@domain>` (an edge leaf \
                 must name the hub it dials)"
                    .to_string(),
            ));
        }
        return Ok(LeafConfig::default());
    };

    // Resolve the hub address: a `@<domain>` reference through the explicit link table, or a raw address.
    let hub_addr = resolve_leaf_hub_addr(hub_spec, resolver)?;

    // Each bridge maps a local stream to a hub stream, in one direction. A local stream named on a
    // `--leaf-mirror` is a read-only MIRROR local; one named on `--leaf-forward` is a write-through
    // FORWARD local. The two MUST be distinct (the loop-safety guard, re-checked in `validate`).
    let mut bridges = Vec::new();
    let mut seen_local: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for spec in leaf_mirrors {
        let (local, hub_stream) = split_leaf_spec("--leaf-mirror", spec)?;
        if !seen_local.insert(local.clone()) {
            return Err(CliError::Usage(format!(
                "leaf local stream `{local}` is declared more than once (in `{spec}`); each leaf \
                 local stream name must be unique"
            )));
        }
        bridges.push(LeafBridge {
            hub_stream,
            mirror_local_stream: Some(local),
            forward_local_stream: None,
            direction: LeafDirection::Mirror,
        });
    }
    for spec in leaf_forwards {
        let (local, hub_stream) = split_leaf_spec("--leaf-forward", spec)?;
        if !seen_local.insert(local.clone()) {
            return Err(CliError::Usage(format!(
                "leaf local stream `{local}` is declared more than once (in `{spec}`); each leaf \
                 local stream name must be unique"
            )));
        }
        bridges.push(LeafBridge {
            hub_stream,
            mirror_local_stream: None,
            forward_local_stream: Some(local),
            direction: LeafDirection::Forward,
        });
    }

    let cfg = LeafConfig { hub_addr, bridges };
    // The layer's own fail-closed validation (hub present, every bridge carries its directional local, and
    // the LOOP-SAFETY guard: no local is both a mirror and a forward).
    cfg.validate()
        .map_err(|e| CliError::Usage(format!("invalid leaf config: {e}")))?;
    Ok(cfg)
}

/// Resolve a `--leaf-hub` value to a concrete dial address: a `@<domain>` reference through the explicit
/// `--cluster-link` table (no auto-discovery), or a raw `host:port` used directly. A `@domain` hub names a
/// CLUSTER (not a stream), so any stream remainder on the reference is ignored (the per-bridge specs carry
/// the hub stream names). Fail-closed on an empty value or an unresolvable / self domain.
fn resolve_leaf_hub_addr(hub_spec: &str, resolver: &DomainResolver) -> Result<String, CliError> {
    if hub_spec.is_empty() {
        return Err(CliError::Usage(
            "`--leaf-hub` value is empty; name the hub address (`host:port`) or `@<domain>`"
                .to_string(),
        ));
    }
    let maybe_ref = DomainRef::parse(hub_spec)
        .map_err(|e| CliError::Usage(format!("`--leaf-hub` domain reference `{hub_spec}`: {e}")))?;
    match maybe_ref {
        Some(reference) => {
            // Resolve the DOMAIN through the link table; the stream component (if any) is ignored — a hub
            // is a cluster, addressed by domain, not a single stream.
            let (addr, _ignored_stream) = resolver.resolve(&reference).map_err(|e| {
                CliError::Usage(format!(
                    "`--leaf-hub` cannot resolve domain reference `{hub_spec}`: {e}"
                ))
            })?;
            Ok(addr)
        }
        // A raw address: used directly (the back-compat path, like a raw geo origin address).
        None => Ok(hub_spec.to_string()),
    }
}

/// Split a `--leaf-mirror`/`--leaf-forward` spec into `(local_stream, hub_stream)` at the FIRST `=`.
/// Fail-closed on a missing `=`, an empty local name, or an over-long hub stream name.
fn split_leaf_spec(flag: &str, spec: &str) -> Result<(String, String), CliError> {
    let (local, hub_stream) = spec.split_once('=').ok_or_else(|| {
        CliError::Usage(format!(
            "`{flag}` must be `<local>=<hub-stream>` (e.g. `{flag} edge-orders=orders`), got `{spec}`"
        ))
    })?;
    if local.is_empty() {
        return Err(CliError::Usage(format!(
            "`{flag}` local stream name is empty in `{spec}`; the default stream (`\"\"`) cannot be a \
             leaf bridge local"
        )));
    }
    if hub_stream.len() > ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN {
        return Err(CliError::Usage(format!(
            "`{flag}` hub stream name `{hub_stream}` is over the {}-byte cap (in `{spec}`)",
            ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN
        )));
    }
    Ok((local.to_string(), hub_stream.to_string()))
}

/// Validates the `--leaf-hub-serve <receive-stream>` value (#738, follow-up to #732/#734) into the hub
/// receive-stream name, or `None` when the flag is absent (the default: NO leaf-hub listener, byte-for-byte
/// today's broker). When set, this node ACCEPTS inbound `LeafPush` connections into the named receive-stream
/// via the leaf [`HubPushReceiver`](ironbus_server::cluster::HubPushReceiver).
///
/// Fail-closed: an empty stream name or one over the [`MAX_ORIGIN_STREAM_LEN`](ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN)
/// cap is a typed usage error before any side effect. The default stream (`""`) cannot be a hub receive
/// stream (it is the broker's own client log; a leaf hub receive-stream is a distinct named log).
fn parse_leaf_hub_serve(leaf_hub_serve: Option<&str>) -> Result<Option<String>, CliError> {
    let Some(stream) = leaf_hub_serve else {
        // No `--leaf-hub-serve` => no leaf-hub listener (byte-for-byte today's broker).
        return Ok(None);
    };
    if stream.is_empty() {
        return Err(CliError::Usage(
            "`--leaf-hub-serve` receive-stream name is empty; the default stream (`\"\"`) cannot be a \
             leaf-hub receive stream — name a distinct stream (e.g. `--leaf-hub-serve hub-inbox`)"
                .to_string(),
        ));
    }
    if stream.len() > ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN {
        return Err(CliError::Usage(format!(
            "`--leaf-hub-serve` receive-stream name `{stream}` is over the {}-byte cap",
            ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN
        )));
    }
    Ok(Some(stream.to_string()))
}

/// Builds the validated GATEWAY / SUPERCLUSTER FEDERATION [`FederationConfig`] (#626, V2-C7-I4) from
/// `--gateway-domain` (this cluster's own federation domain) + the repeated `--gateway <domain>=<addr>`
/// peer endpoints + the repeated `--federate <local>=@<origin-domain>/<stream>` stream declarations, or an
/// EMPTY config when none are given (the non-federated default).
///
/// Fail-closed: a federated stream declared with no `--gateway-domain`, a malformed spec / domain, a peer
/// naming this cluster's own domain, a duplicate local name, or a peer-origin stream with no `--gateway`
/// endpoint (the loop-safety + no-leakage guards, re-checked in [`FederationConfig::validate`]) is a typed
/// usage error before any side effect.
///
/// `--federate <local>=@<origin-domain>/<stream>` reuses the `@domain/stream` namespace: when
/// `<origin-domain>` equals this cluster's own, the stream is SERVED to peers (self-originated); when it is
/// a PEER domain (named by a `--gateway`), the stream is MIRRORED (read-only) FROM that peer.
fn parse_federation_config(
    gateway_domain: Option<&str>,
    gateways: &[String],
    federates: &[String],
) -> Result<FederationConfig, CliError> {
    // No own domain => the non-federated default. A `--gateway`/`--federate` without it is a typed usage
    // error (federation needs this cluster's identity to know what it serves vs. mirrors).
    let Some(own_spec) = gateway_domain else {
        if !gateways.is_empty() || !federates.is_empty() {
            return Err(CliError::Usage(
                "`--gateway`/`--federate` require `--gateway-domain <id>` (a federation peer must name \
                 its own domain so it knows which streams it serves vs. mirrors)"
                    .to_string(),
            ));
        }
        return Ok(FederationConfig::default());
    };
    let own = Domain::parse(own_spec)
        .map_err(|e| CliError::Usage(format!("`--gateway-domain` `{own_spec}`: {e}")))?;

    // The PEER table: each `--gateway <domain>=<addr>` is a peer cluster's gateway endpoint.
    let mut peers = std::collections::BTreeMap::new();
    for spec in gateways {
        let (domain, addr) = spec.split_once('=').ok_or_else(|| {
            CliError::Usage(format!(
                "`--gateway` must be `<domain>=<addr>` (e.g. `--gateway east=10.0.0.2:7600`), got `{spec}`"
            ))
        })?;
        let (domain, addr) = ironbus_server::cluster::parse_gateway_peer(domain, addr)
            .map_err(|e| CliError::Usage(format!("`--gateway` `{spec}`: {e}")))?;
        peers.insert(domain, addr);
    }

    // The FEDERATED streams: each `--federate <local>=@<origin-domain>/<stream>`.
    let mut streams = Vec::new();
    for spec in federates {
        let (local, origin_ref) = spec.split_once('=').ok_or_else(|| {
            CliError::Usage(format!(
                "`--federate` must be `<local>=@<origin-domain>/<stream>` (e.g. \
                 `--federate orders=@west/orders`), got `{spec}`"
            ))
        })?;
        if local.is_empty() {
            return Err(CliError::Usage(format!(
                "`--federate` local stream name is empty in `{spec}`; the default stream (`\"\"`) cannot \
                 be a federated local"
            )));
        }
        // The origin is a `@<domain>/<stream>` reference (the same namespace the geo plane uses).
        let reference = DomainRef::parse(origin_ref)
            .map_err(|e| CliError::Usage(format!("`--federate` origin `{origin_ref}`: {e}")))?
            .ok_or_else(|| {
                CliError::Usage(format!(
                    "`--federate` origin `{origin_ref}` must be a `@<origin-domain>/<stream>` reference \
                     (in `{spec}`)"
                ))
            })?;
        if reference.stream.len() > ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN {
            return Err(CliError::Usage(format!(
                "`--federate` origin stream name `{}` is over the {}-byte cap (in `{spec}`)",
                reference.stream,
                ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN
            )));
        }
        streams.push(FederatedStream {
            origin: reference.domain,
            origin_stream: reference.stream,
            local_stream: local.to_string(),
        });
    }

    let cfg = FederationConfig {
        own: Some(own),
        peers,
        streams,
    };
    // The layer's own fail-closed validation (no self-peer, unique locals, every peer-origin stream has a
    // configured gateway — the loop-safety + no-leakage guards).
    cfg.validate()
        .map_err(|e| CliError::Usage(format!("invalid federation config: {e}")))?;
    Ok(cfg)
}

/// Checks the settings, and runs the broker.
fn finish_serve(parsed: &ParsedServe, out: &mut impl Write) -> Result<(), CliError> {
    // Build the security AUDIT emitter ONCE (#635), from `--audit-log` (a sink reference, never an
    // inline secret), and thread it through BOTH the validator and `cmd_serve`, so: (a) a fail-closed
    // secret-file refusal at the VALIDATOR stage (which runs the StrictModes checks first) is audited
    // before the broker exits, and (b) the startup config-change event and every connection's
    // auth-outcome / scope-denial use the SAME single-sequence emitter. With no `--audit-log` it is the
    // `Null` (zero-cost) emitter. Built only on the real serve path; `config validate` / `--check-only`
    // build no emitter and pass `None` (a pure check, no emission).
    let audit = build_audit_emitter(&parsed.config)?;
    // Run the FULL pre-side-effect validation (the storage/cluster/geo/leaf interplay, the data-dir
    // resolution, the tuning-range checks, and — on Unix — the fail-closed bind invariant + secret-
    // file StrictModes checks). This is the EXACT validator `serve --check-only` and `config validate`
    // run, so a config those verbs accept is a config `serve` will not reject at startup (and vice
    // versa). It has NO side effect (no dir created, no lock, no listener), so it is safe to run here
    // before `cmd_serve` and identically in the check-only/validate paths. The emitter is passed so a
    // secret-file refusal is audited at this stage.
    let data_dir = validate_serve_invocation(parsed, Some(&audit))?;
    cmd_serve(parsed, data_dir.as_deref().map(Path::new), audit, out)
}

/// Runs the COMPLETE pre-side-effect validation of a `serve` invocation (#637, the shared validator),
/// returning the resolved data dir on success. This is the single source of truth for "what would
/// `serve` reject at startup, before opening anything": `finish_serve` calls it just before
/// `cmd_serve`, and both `serve --check-only` and `config validate` call it INSTEAD of `cmd_serve`, so
/// the three paths can never diverge. It has NO side effect — no directory is created, no lock is
/// taken, no listener is bound, no engine is opened, no secret file is READ (only `stat`ted for the
/// `StrictModes` permission check) — so it is safe to run as a pure check.
///
/// It validates, in order: the storage/cluster/geo/leaf/leaf-hub interplay (each durable plane requires
/// `--storage disk`), the storage-conditional `--data-dir` rule (required for disk, absent for memory),
/// the tuning-range checks ([`validate_serve_config`]), and — on Unix, where `serve` actually runs —
/// the fail-closed bind invariant for both the wire `--addr` and the health `--health-addr`, plus the
/// `StrictModes` owner-only permission check over every configured secret-bearing file (the auth-config
/// table and the TLS private key). On a non-Unix host the bind/secret checks are skipped (serve is
/// Unix-only there), so `config validate` still validates the platform-independent config everywhere.
///
/// # Errors
/// [`CliError::Usage`] for any rejected config, with the same message `serve` would print at startup.
fn validate_serve_invocation(
    parsed: &ParsedServe,
    // The audit emitter (#635) for the SERVE path, so a fail-closed secret-file refusal at this
    // (validator) stage is AUDITED before the broker exits. `None` for `config validate` /
    // `serve --check-only` (a pure check, no emission). The validator runs the StrictModes secret
    // checks FIRST (before `cmd_serve`), so the refusal must be emitted here to be observable.
    audit: Option<&ironbus_server::audit::AuditEmitter>,
) -> Result<Option<String>, CliError> {
    let (config, transport) = (&parsed.config, &parsed.transport);
    let (geo, leaf) = (&parsed.geo, &parsed.leaf);
    let leaf_hub_serve = parsed.leaf_hub_serve.as_deref();
    let has_links = parsed.has_links();
    if parsed.cluster.is_some() {
        cluster::check_settings(config, has_links)?;
    }
    // The cross-cluster GEO plane (#623) is DURABLE: a mirror/source keeps its applied records
    // in a local on-disk log + a durable resume cursor (`geo.cursor`) so it resumes across a restart.
    // Under `--storage memory` it would lose both on every stop (re-pulling the whole origin each boot),
    // so reject it fail-closed BEFORE any side effect rather than silently start a non-durable mirror.
    if !geo.is_empty() && config.storage == StorageArg::Memory {
        return Err(CliError::Usage(
            "`--mirror`/`--source` require `--storage disk`: a cross-cluster mirror/source keeps a \
             durable local log + resume cursor so it resumes across a restart, so it cannot run \
             under `--storage memory` (which keeps no on-disk state)"
                .to_string(),
        ));
    }
    // The EDGE LEAF-SPOKE plane (#625) is likewise DURABLE: a leaf keeps its mirror's local log +
    // `geo.cursor` AND (for write-through) its `leaf.push.cursor` on disk so it resumes across a restart.
    // Under `--storage memory` it would lose them on every stop, so reject it fail-closed BEFORE any side
    // effect rather than silently start a non-durable leaf.
    if !leaf.is_empty() && config.storage == StorageArg::Memory {
        return Err(CliError::Usage(
            "`--leaf-hub` (edge leaf-spoke) requires `--storage disk`: a leaf keeps a durable local \
             log + resume/push cursors so it resumes across a restart, so it cannot run under \
             `--storage memory` (which keeps no on-disk state)"
                .to_string(),
        ));
    }
    // The LEAF-HUB SERVE plane (#738) is likewise DURABLE: a hub appends pushed leaf records to its OWN
    // on-disk receive log (fsync-before-ack), so a leaf can resume at-least-once across a hub restart.
    // Under `--storage memory` the received records would be lost on every stop (the leaf would re-push
    // everything each boot, and a crash would silently drop acked data), so reject it fail-closed BEFORE
    // any side effect rather than silently start a non-durable hub.
    if leaf_hub_serve.is_some() && config.storage == StorageArg::Memory {
        return Err(CliError::Usage(
            "`--leaf-hub-serve` requires `--storage disk`: a leaf hub appends pushed leaf records to a \
             durable on-disk receive log (fsync-before-ack) so a leaf resumes across a hub restart, so \
             it cannot run under `--storage memory` (which keeps no on-disk state)"
                .to_string(),
        ));
    }
    // The data dir is storage-conditional (#443). DISK (the default): REQUIRED, exactly the
    // historical rule. MEMORY: it must be ABSENT (the broker stores nothing on disk, so a given
    // `--data-dir` would silently mean nothing; a usage error keeps the semantics explicit), and
    // the data-dir-required validation is bypassed.
    let data_dir = match config.storage {
        StorageArg::Disk => Some(
            parsed
                .data_dir
                .as_deref()
                .ok_or_else(|| CliError::Usage("serve requires `--data-dir <dir>`".to_string()))?
                .to_string(),
        ),
        StorageArg::Memory => {
            if let Some(dir) = &parsed.data_dir {
                return Err(CliError::Usage(format!(
                    "`--storage memory` keeps NO on-disk state, so `--data-dir` must be absent, \
                     got `{dir}`: remove `--data-dir` (or the `IRONBUS_DATA_DIR` env var / config \
                     file key). An in-memory broker ignores the filesystem entirely; pointing it \
                     at a directory would only LOOK durable."
                )));
            }
            None
        }
    };
    validate_serve_config(config)?;
    validate_encryption(config, has_links)?;
    // On Unix (where `serve` actually runs), validate EXACTLY the pre-listen invariants `cmd_serve`
    // enforces before it opens anything: the fail-closed bind decision for the health surface and the
    // wire, and the StrictModes owner-only permission check over every secret-bearing file (the
    // contents are never read — only the mode/owner are stat'd). This is what makes `config validate`
    // / `--check-only` faithful: it catches a non-loopback bind without the opt-in, a TLS-material
    // refusal, and a group/world-readable secret file, the same as a real startup, with no side effect.
    #[cfg(unix)]
    {
        if let Some(haddr) = &parsed.health_addr {
            let _ = health_bind_decision(haddr, config.health_allow_public)?;
        }
        let _ = wire_bind_decision(&parsed.addr, transport)?;
        // The same for the port for the other nodes of a cluster (#1067) and for the one for links between
        // clusters.
        if let Some(cluster) = &parsed.cluster {
            let _ = cluster.check_port(transport)?;
        }
        let _ = link_bind_decision(&parsed.addr, &parsed.federation, leaf_hub_serve, transport)?;
        // Run the secret checks WITH the serve path's audit emitter (so a fail-closed refusal is
        // audited here, the validator stage), or `None` for `config validate` / `--check-only` (a
        // pure check, no emission).
        let _ = load_auth_config(transport, audit)?;
        let _ = load_encryption_key(config, audit)?;
        // Validate the TLS material the same way (ADR-0004, #766): StrictModes on the key + a real
        // cert/key parse, so `--check-only` catches a bad-permission key or a malformed cert exactly
        // as a live start would. A no-op (plaintext) when no --tls-cert/--tls-key is configured.
        let _ = load_tls_termination(transport, audit)?;
        // Without a cluster, nobody needs its secret.
        if parsed.cluster.is_some() {
            let _ = cluster::load_secret(transport, audit)?;
        }
    }
    #[cfg(not(unix))]
    {
        // `serve` is Unix-only off Unix; consume the bind/secret inputs so the non-Unix `-D warnings`
        // build does not trip unused-variable, and so `config validate` still type-checks the same
        // surface (the recurring #288/#99 footgun).
        let _ = (transport, audit);
    }
    Ok(data_dir)
}

/// Rejects an out-of-range `serve` tuning value with a usage error before the broker opens.
fn validate_serve_config(config: &ServeConfig) -> Result<(), CliError> {
    if config.commit_gather_us > 1_000_000 {
        // The gather window delays every produce ack by up to its full length under load; a
        // fat-fingered value (ms pasted as us, or an extra zero) must not silently turn into a
        // multi-second ack stall. One second is already far past any useful group-commit window.
        return Err(CliError::Usage(
            "`--commit-gather-us` must be at most 1000000 (1 second)".to_string(),
        ));
    }
    if !(0.0..=1.0).contains(&config.otlp_sample_ratio) {
        return Err(CliError::Usage(
            "`--otlp-sample-ratio` must be from 0 to 1".to_string(),
        ));
    }
    if config.max_connections == 0 {
        // A zero cap binds and looks healthy but refuses every connection: reject it.
        return Err(CliError::Usage(
            "`--max-connections` must be at least 1".to_string(),
        ));
    }
    if (config.max_deliver == 0 || config.max_deliver == u32::MAX)
        && !config.allow_unlimited_deliver
    {
        // Both 0 and u32::MAX mean unlimited delivery (the lease counter saturates at the max,
        // so a poison message loops forever). Unlimited is reachable but must be DELIBERATE: it is
        // allowed only behind `--allow-unlimited-deliver` (which also emits a startup WARN, see
        // `cmd_serve`), else it is a usage error before the broker opens (#63).
        return Err(CliError::Usage(
            "`--max-deliver` must be at least 1 and below 4294967295 (0 and that maximum both \
             mean unlimited delivery; pass `--allow-unlimited-deliver` to enable it deliberately)"
                .to_string(),
        ));
    }
    if config.max_in_flight == 0 {
        // A zero window delivers nothing; the engine rejects it, so catch it as a usage error.
        return Err(CliError::Usage(
            "`--max-in-flight` must be at least 1".to_string(),
        ));
    }
    if config.consumer_credit == 0 {
        // A zero per-consumer credit would deliver nothing to any connection (#65). The engine
        // floors it to 1, but reject it loudly here so a typo is caught before the broker opens
        // rather than silently behaving as a credit of 1.
        return Err(CliError::Usage(
            "`--consumer-credit` must be at least 1".to_string(),
        ));
    }
    if config.max_segment_bytes < MIN_MAX_SEGMENT_BYTES {
        return Err(CliError::Usage(format!(
            "`--max-segment-bytes` must be at least {MIN_MAX_SEGMENT_BYTES} (smaller caps make \
             segments proliferate one record at a time)"
        )));
    }
    if config.visibility_ms == 0 {
        // A zero visibility timeout makes every delivered message instantly redeliverable,
        // a hot redelivery loop; require a positive window.
        return Err(CliError::Usage(
            "`--visibility-timeout-ms` must be at least 1".to_string(),
        ));
    }
    validate_group_expiry(config)?;
    validate_durability(config)?;
    validate_storage(config)?;
    validate_ram_ceiling(config)?;
    Ok(())
}

/// A broker that is told to encrypt (#780) refuses whatever it would store without encryption.
///
/// `has_links`: whether it also stores messages from other clusters. The nodes of its own cluster are not asked here, see
/// [`cluster::check_settings`].
fn validate_encryption(config: &ServeConfig, has_links: bool) -> Result<(), CliError> {
    if config.encryption_key.is_none() {
        return Ok(());
    }
    if config.storage == StorageArg::Memory {
        return Err(CliError::Usage(
            "`--storage memory` stores nothing on the disk, so there is nothing to encrypt with `--encryption-key-file`"
                .to_string(),
        ));
    }
    let not_encrypted = [
        (config.compact, "`--compact`", "what it keeps"),
        (
            has_links,
            "a link to another cluster",
            "the copies of messages",
        ),
    ];
    match not_encrypted.iter().find(|(is_wanted, ..)| *is_wanted) {
        None => Ok(()),
        Some((_, setting, what)) => Err(CliError::Usage(format!(
            "{setting} does not work with encryption at rest (`--encryption-key-file`) yet: {what} would not be \
             encrypted. Leave out one of them."
        ))),
    }
}

/// A group may not expire while a consumer still works on one of its messages, or waits for one.
fn validate_group_expiry(config: &ServeConfig) -> Result<(), CliError> {
    let longest_lease = config.visibility_ms.max(DEFAULT_HARD_CAP_MS);
    let least = longest_lease.max(config.consume_longpoll_ms);
    if (1..least).contains(&config.group_expiry_ms) {
        return Err(CliError::Usage(format!(
            "`--group-expiry-ms` must be 0 (a group never expires) or at least {least}, because a consumer can work on \
             a message or wait for one that long"
        )));
    }
    Ok(())
}

/// The FAIL-CLOSED ephemeral-storage safety gate (#443), BEFORE the broker opens. Both checks
/// mirror the `--durability-level async/none` + `--async-loss-ack` precedent in
/// [`validate_durability`]: a loss-bearing (or RAM-unbounded) configuration is never reachable by a
/// bare flag, only by an operator who explicitly accepted the contract.
///
/// - **Resilient stays honest** (the #443 tenet): an ack in memory mode survives a connection drop
///   and an engine hiccup, NEVER a process exit, so `--storage memory` REFUSES TO BOOT unless the
///   operator passes the explicit `--ephemeral-loss-ack` consent. The consent is a DEDICATED flag
///   (not the reused `--async-loss-ack`) so consenting to a relaxed fsync schedule on a durable
///   store is never conflated with consenting to a fully ephemeral broker. The refusal states the
///   loss contract: a clean stop or crash loses every acked message.
/// - **RAM bounds become load-bearing** (the #443 tenet): on disk an unbounded log fills the SD
///   card; in memory it OOMs the device. `--storage memory` REQUIRES an explicit non-zero
///   `--max-total-bytes` (0 = unlimited is refused). The byte cap meters STORED
///   (post-#430-compression) bytes, the same accounting the disk store uses. It COMPOSES with the
///   #115 `--ram-ceiling-bytes` refuse-to-boot guard unchanged ([`validate_ram_ceiling`] still
///   runs after this, whatever the backend).
///
/// # Errors
/// [`CliError::Usage`] (exit 1, before any listener opens) for `memory` without the consent, or
/// `memory` with an unlimited byte cap.
fn validate_storage(config: &ServeConfig) -> Result<(), CliError> {
    if config.storage != StorageArg::Memory {
        return Ok(());
    }
    if !config.ephemeral_loss_ack {
        // Fail closed: the ephemeral backend needs the explicit consent. The error states the loss
        // contract (a clean stop or crash loses every acked message), what an ack still covers, and
        // the flag to set, so the operator knows exactly what they are accepting.
        return Err(CliError::Usage(
            "refusing to start with `--storage memory`: the broker would hold every record in RAM \
             with NO files, NO fsync, and NO power-loss or restart durability, so a clean stop or \
             crash loses EVERY acknowledged message (an ack in memory mode survives a connection \
             drop and an engine hiccup, never a process exit). This is contrary to IronBus's \
             durable default (`--storage disk`). To enable it deliberately, pass \
             `--ephemeral-loss-ack` to accept that loss contract (the startup banner then states \
             the ephemeral contract on every boot). `--async-loss-ack` does NOT cover this: it \
             consents to a relaxed fsync schedule on a durable store, a different loss contract."
                .to_string(),
        ));
    }
    if config.max_total_bytes == 0 {
        // The RAM OOM protection: with the cap off (0 = unlimited) an in-memory log grows until
        // the device OOMs instead of filling a disk, so memory mode requires the explicit bound.
        return Err(CliError::Usage(
            "`--storage memory` requires an explicit `--max-total-bytes` above 0: the in-memory \
             queue is bounded by broker config, not by a disk or mount size, and 0 means UNLIMITED, \
             which on a RAM-backed store grows until the device OOMs. The cap meters STORED \
             (post-compression) bytes, the same accounting the disk store uses; once at or over it, \
             a produce sheds via the existing `at capacity` error (or force-reaps under \
             `--disk-full-policy drop-oldest`). It composes with `--ram-ceiling-bytes` (#115) \
             unchanged."
                .to_string(),
        ));
    }
    Ok(())
}

/// The FAIL-CLOSED durability safety gate (#49, #341, #379): the none/async data-loss acknowledgement
/// and the `interval`-window sanity check, both BEFORE the broker opens.
///
/// - The unbounded-loss levels (`async`, `none`) WAIVE I2 with no loss ceiling, so they REFUSE TO
///   BOOT unless `--async-loss-ack` (the explicit `i-accept-acknowledged-data-loss` acknowledgement)
///   is set. This is the #49/#379 none-safety gate: a relaxed durability that loses acked data is
///   never reachable by a bare flag, only by an operator who explicitly accepted the loss. `sync` (the
///   default) and `interval` (bounded loss) need no acknowledgement.
/// - The `interval` level must have at least ONE positive trigger (`--flush-interval-ms` or
///   `--flush-max-bytes`): with both at `0` the window would never force a sync, silently degrading
///   `interval` to the unbounded `async` behavior WITHOUT the data-loss acknowledgement, which would
///   defeat the bound the operator chose. Rejected here so a misconfigured `interval` cannot become an
///   unannounced unbounded-loss broker.
///
/// # Errors
/// [`CliError::Usage`] (exit 1, before any listener opens) for a gated level without the
/// acknowledgement, or an `interval` level with no positive trigger.
fn validate_durability(config: &ServeConfig) -> Result<(), CliError> {
    if config.durability_level.requires_loss_ack() && !config.async_loss_ack {
        // Fail closed: an unbounded-loss level needs the explicit acknowledgement. The error names
        // the level, the waived invariant, the worst-case loss, and the flag to set, so the operator
        // knows exactly what they are turning off and how to confirm it.
        return Err(CliError::Usage(format!(
            "refusing to start with `--durability-level {level}`: it WAIVES I2 (ack-implies-durable) \
             with an UNBOUNDED loss window (every record acked since the last segment roll or clean \
             shutdown can be lost on a power cut). This is contrary to IronBus's power-loss-safe \
             default (`sync`). To enable it deliberately, pass `--async-loss-ack` to acknowledge that \
             acknowledged data can be lost (a loud startup warning is then logged on every boot). The \
             safe default needs no acknowledgement; `interval` carries a BOUNDED, operator-chosen loss \
             window and is not gated by this flag.",
            level = config.durability_level.as_str()
        )));
    }
    if config.durability_level == DurabilityLevelArg::Interval
        && config.flush_interval_ms == 0
        && config.flush_max_bytes == 0
    {
        // Both triggers off would make the window never fire, silently turning `interval` into the
        // unbounded `async` behavior without the data-loss acknowledgement. Require at least one.
        return Err(CliError::Usage(
            "`--durability-level interval` needs at least one positive flush trigger: set \
             `--flush-interval-ms` (a time window) and/or `--flush-max-bytes` (an unsynced-byte \
             budget) above 0, so the worst-case loss stays bounded. With both at 0 the window would \
             never force an fdatasync, silently degrading `interval` to the unbounded `async` \
             behavior."
                .to_string(),
        ));
    }
    Ok(())
}

/// Whether and how the broker compacts its logs. The keys that it remembers for that take at most a 32nd of the
/// `--ram-ceiling-bytes`, if there is such a ceiling.
fn compaction_config(config: &ServeConfig) -> CompactionConfig {
    let max_keys = match config.ram_ceiling_bytes {
        0 => DEFAULT_MAX_KEYS,
        ceiling => CompactionConfig::keys_in(ceiling / 32).min(DEFAULT_MAX_KEYS),
    };
    CompactionConfig {
        enabled: config.compact,
        mode: CompactionMode::InBackground,
        max_keys,
        spare_bytes: match config.storage {
            StorageArg::Memory => Some(MemoryStore::of(config).compaction),
            StorageArg::Disk => None,
        },
        ..CompactionConfig::default()
    }
}

/// How much memory the broker takes to store everything there (`--storage memory`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MemoryStore {
    /// What the messages of all streams can take: `--max-total-bytes`.
    messages: u64,
    /// More than that, for what has to be written even when there is no room for another message, because old ones can only
    /// be deleted after it.
    spare: u64,
    /// For the new segment of a compaction, which is there next to the ones whose place it takes. It is as long as any
    /// other.
    compaction: u64,
}

impl MemoryStore {
    const LEAST_SPARE: u64 = 128 << 10;
    const MOST_SPARE: u64 = 64 << 20;

    fn of(config: &ServeConfig) -> MemoryStore {
        let messages = config.max_total_bytes;
        MemoryStore {
            messages,
            spare: (messages / 20).clamp(Self::LEAST_SPARE, Self::MOST_SPARE),
            // A segment takes a quarter of the limit at most.
            compaction: if config.compact {
                config.max_segment_bytes.min(messages / 4)
            } else {
                0
            },
        }
    }

    /// What stays free of messages.
    fn kept(&self) -> u64 {
        self.spare.saturating_add(self.compaction)
    }

    fn total(&self) -> u64 {
        self.messages.saturating_add(self.kept())
    }
}

/// The REFUSE-TO-BOOT RAM guard (#115, #19, #10): when `--ram-ceiling-bytes` is set (non-zero), the
/// broker refuses to start if the WORST-CASE bounded-buffer footprint the configured caps imply
/// PROVABLY exceeds the ceiling. The verdict is a pure function of the config (no live RSS, which at
/// boot is near-zero and meaningless as a steady-state predictor): it sums the bounded RAM sources
/// `docs/RAM_BUDGET.md` itemizes, each at its CONFIGURED cap — INCLUDING the opt-in per-producer dedup
/// windows (term 6, charged at `--dedup-max-producers * --dedup-max-ids`, #878), since `producer_id`
/// is wire-supplied so the window count is bounded only by the caps, not the connection count — so a
/// refusal is a proof from the config that the caps cannot fit, not a guess. The error names the worst
/// case, the ceiling, the overage, and the knobs that drive it, so an operator knows exactly which cap
/// to lower. `0` (the default for `balanced`/`throughput`) disables the guard; `edge-tiny`'s 64 MiB
/// ceiling fits (~26 MiB worst case, incl. its LOWERED dedup caps) but a blown-up cap override (e.g. a
/// server-sized `--max-connections`, or restoring the default `4096 * 100_000` dedup caps whose ~122
/// GiB worst case the guard now charges) is refused here.
///
/// With `--storage memory`, everything that is stored is in RAM, too (#445). All of it together never takes more than
/// [`MemoryStore::total`], and that much is counted. On a disk, it takes no memory. See
/// `ironbus_server::rss::worst_case_buffer_bytes` and `docs/RAM_BUDGET.md`.
fn validate_ram_ceiling(config: &ServeConfig) -> Result<(), CliError> {
    // `usize` -> `u64` is lossless on every supported (32/64-bit) target; the saturating fallback is
    // belt-and-braces so a hypothetical >u64 platform could only ever make the worst case LARGER (more
    // likely to refuse), never spuriously fit.
    let footprint = ironbus_server::rss::RamFootprintConfig {
        ram_ceiling_bytes: config.ram_ceiling_bytes,
        max_connections: u64::try_from(config.max_connections).unwrap_or(u64::MAX),
        consumer_credit: u64::from(config.consumer_credit),
        consumer_credit_bytes: config.consumer_credit_bytes,
        max_groups: u64::try_from(config.max_groups).unwrap_or(u64::MAX),
        max_in_flight: u64::from(config.max_in_flight),
        shares_keys: config.shares_keys,
        // In memory mode, the store never takes more than this (#445). On a disk, it takes no memory.
        in_memory_store_bytes: match config.storage {
            StorageArg::Memory => MemoryStore::of(config).total(),
            StorageArg::Disk => 0,
        },
        // Term 6, the opt-in dedup windows (#878): charged at the CONFIGURED caps, so a config whose
        // dedup caps cannot stay under the ceiling is refused (the shipped 4096 * 100_000 defaults are
        // ~269 GiB; the edge-tiny preset lowers them). `producer_id` is wire-supplied, so the window
        // count is bounded only by these caps, not the connection count.
        dedup_max_producers: u64::try_from(config.dedup_max_producers).unwrap_or(u64::MAX),
        dedup_max_ids: u64::try_from(config.dedup_max_ids).unwrap_or(u64::MAX),
        // Term 7, the prepared transactional half messages (#909): charged at the CONFIGURED cap, so a
        // config whose prepared cap cannot stay under the ceiling is refused (the shipped 65_536 default
        // is ~1 TiB of maximal half-message frames; the edge-tiny preset lowers it). `txn_id` is
        // wire-supplied, so the count is bounded only by this cap, not the connection count. The engine
        // honors it (`Engine::set_txn_config`), so the charge is a true bound.
        max_prepared: u64::try_from(config.max_prepared).unwrap_or(u64::MAX),
        // Term 7's OPTIONAL exact byte budget (#958): `0` = OFF (term 7 charges the worst-case count
        // above); when set the engine's per-prepare byte accounting holds the resident sum under it, so
        // the guard charges the exact budget — the txn sibling of `consumer_credit_bytes` on term 1.
        max_prepared_bytes: config.max_prepared_bytes,
        compaction_bytes: compaction_config(config).memory_bytes(),
    };
    match ironbus_server::rss::fits_under_ram_ceiling(&footprint) {
        ironbus_server::rss::RamCeilingVerdict::Disabled
        | ironbus_server::rss::RamCeilingVerdict::Fits { .. } => Ok(()),
        ironbus_server::rss::RamCeilingVerdict::Exceeds {
            worst_case_bytes,
            ceiling_bytes,
            overage_bytes,
        } => {
            // In memory mode the refusal NAMES the store term: the dominant new knob is almost
            // always `--max-total-bytes`, and an operator who only ever read the disk-mode message
            // would otherwise hunt the connection caps for an overage the store causes.
            let store_note = match config.storage {
                StorageArg::Memory => {
                    let store = MemoryStore::of(config);
                    format!(
                        " With `--storage memory`, {total} bytes of that are for what is stored: \
                         `--max-total-bytes` ({messages}) for the messages of all streams together, \
                         and {kept} more, so that the broker can still work when they are full. \
                         Lower `--max-total-bytes`, or raise the ceiling.",
                        total = store.total(),
                        messages = store.messages,
                        kept = store.kept(),
                    )
                }
                StorageArg::Disk => String::new(),
            };
            Err(CliError::Usage(format!(
                "`--ram-ceiling-bytes` {ceiling_bytes} is below the worst-case bounded-buffer \
                 footprint {worst_case_bytes} the configured caps imply (over by {overage_bytes} \
                 bytes): the broker cannot prove it stays under the ceiling, so it refuses to boot. \
                 Lower `--max-connections` ({max_connections}), `--consumer-credit-bytes` \
                 ({consumer_credit_bytes}; 0 = unlimited, which cannot fit a small ceiling), \
                 `--consumer-credit` ({consumer_credit}), `--max-groups` ({max_groups}), or \
                 `--max-in-flight` ({max_in_flight}), or raise the ceiling. See docs/RAM_BUDGET.md \
                 for the worst-case formula.{store_note}",
                max_connections = config.max_connections,
                consumer_credit_bytes = config.consumer_credit_bytes,
                consumer_credit = config.consumer_credit,
                max_groups = config.max_groups,
                max_in_flight = config.max_in_flight,
            )))
        }
    }
}

/// The broker tuning knobs parsed from the `serve` flags.
// Not `Copy`: `backoff_ms` is a `Vec`. The config is moved (never re-used after the move) through
// `finish_serve`/`cmd_serve`, so `Clone` suffices. `Debug` lets a test assert on a `ParsedServe`.
// The four bools mirror four independent operator opt-ins (--allow-unlimited-deliver, --enable-admin,
// --health-allow-public, --async-loss-ack); each is a distinct safety/feature toggle, not a packed
// state, so a flat config of toggles is the right shape rather than an enum.
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Debug)]
struct ServeConfig {
    /// The compiled-in named profile (#87) the knobs below were resolved against, applied first and
    /// then overridden by any explicit env var or flag (profile < env < flag). Default `balanced`
    /// (the shipped `DEFAULT_*` set). Carried here only so the materialized-config startup log can
    /// report which profile is active; it does not re-influence the already-resolved knobs.
    profile: Profile,
    /// The [`PROFILE_SCHEMA_VERSION`] the broker was compiled against (#87), recorded in the
    /// materialized-config log so a profile content change across an upgrade is a visible, versioned
    /// event rather than a silent fleet-wide drift.
    profile_schema_version: u32,
    max_connections: usize,
    checkpoint_interval: u64,
    max_deliver: u32,
    /// Allow `--max-deliver 0` (unlimited delivery, refs #63). A poison message under an unlimited
    /// cap redelivers forever, so it is opt-in: without this flag a zero (or `u32::MAX`) cap is a
    /// usage error; with it, the broker starts and emits a startup WARN.
    allow_unlimited_deliver: bool,
    /// The escalating per-attempt nack backoff schedule in MILLISECONDS (refs #63), indexed by
    /// delivery attempt and clamped to the last entry. Applied when a nack carries no explicit
    /// delay, so a flapping consumer backs off instead of hot-looping a retry. Empty means use the
    /// built-in [`DEFAULT_NACK_BACKOFF_NANOS`] schedule; a single `0` disables backoff (retry as
    /// soon as the visibility timeout allows).
    backoff_ms: Vec<u64>,
    max_in_flight: u32,
    /// Per-CONSUMER (per-connection) standing in-flight credit CEILING (#65, #552): the most un-acked
    /// messages one connection may EVER hold at once — the ceiling the auto-tuning credit window grows
    /// toward (from a 64 floor) as the consumer keeps draining, so a fast consumer is not pinned at
    /// 64/RTT. The effective Flow bound is min(the current auto-tuned window, the byte budget, the
    /// per-group `max_in_flight` window). Default 2048 (NOT 65535), floored to 1 by the engine; this is
    /// also the worst-case in-flight count the refuse-to-boot RAM guard charges.
    consumer_credit: u32,
    /// Per-CONSUMER (per-connection) standing in-flight BYTE budget (#275): the most un-acked
    /// payload bytes one connection may hold at once, the RAM-side companion to `consumer_credit`.
    /// The effective Flow bound is min(message credit, byte budget) with a hard floor of one message
    /// (a single over-budget message is still delivered so it never wedges the consumer). Default
    /// 8 MiB; `0` = unlimited (the byte budget is off, only the message credit binds).
    consumer_credit_bytes: u64,
    max_segment_bytes: u64,
    /// Hard durable-log total byte cap, the drop-new shed backstop (#10). `0` means unlimited
    /// (the cap is off), which is the default and preserves the spill-by-default behavior.
    max_total_bytes: u64,
    /// How much of the disk stays free ([`LogConfig::min_free_bytes`]). `None`, the default, depends on its size.
    min_free_bytes: Option<u64>,
    /// The seek-by-time `.tindex` density (#772): one sparse timestamp anchor per this many records.
    /// A pure memory/latency trade over the seek-by-time accelerator — smaller scans fewer records
    /// per seek at a larger sidecar, larger the reverse — that never affects correctness, durability,
    /// or the segment bytes. Clamped up to 1 by the storage builder.
    tindex_stride_records: u32,
    /// Consumer-safe size-retention bound (#13, #80): the broker reaps old fully-consumed sealed
    /// segments while the durable log is over this many RECORD bytes. `0` means unlimited
    /// (retention off), the default, so existing behavior is unchanged.
    max_retained_bytes: u64,
    /// Consumer-safe AGE-retention bound (#13, #80), in MILLISECONDS: the broker reaps an old
    /// fully-consumed sealed segment whose newest record is older than this. `0` = disabled, the
    /// default. Milliseconds (not a duration string) so the flag is a bare integer.
    max_age_ms: u64,
    /// Consumer-safe COUNT-retention bound (#13, #80): the broker reaps old fully-consumed sealed
    /// segments while the log's total record count is over this many messages. `0` = disabled,
    /// the default.
    max_messages: u64,
    /// OPT-IN key-based log compaction (#337), OFF by default: only the last message of each key stays, and all
    /// messages without one. It is for topics where only the current value of each key matters. See
    /// `docs/COMPACTION.md`.
    compact: bool,
    /// The cap on the number of live work-groups, including the default (refs #240, #9, #10):
    /// bounds consumer-state memory once the wire can name groups, so an unauthenticated client
    /// cannot exhaust memory by naming endless groups. `0` = unlimited (the cap is off); the
    /// default is non-zero (1024). A new named group past the cap is rejected by the engine.
    max_groups: usize,
    /// Whether there is a `--key-shared-group`. The messages of such a group take more memory (#115).
    shares_keys: bool,
    /// The cap on the number of resident NAMED streams (refs #863): each named stream pins its own
    /// log (an fd, an inode/directory entry, and per-stream buffers), so an unauthenticated client
    /// that can name streams could otherwise exhaust fds/inodes/RAM and abort the broker. `0` =
    /// unlimited (the cap is off); the default is non-zero (1024). The default stream is never
    /// counted. A new named stream past the cap is rejected by the engine.
    max_streams: usize,
    /// The cap on the number of OPEN (fd-resident) NAMED streams — the `max_open_streams` hot-set LRU
    /// (#565), wired into [`EngineConfig::max_open_streams`]. Bounds resident fds/buffers to the hot
    /// working set: the least-recently-used stream's log is closed (and reopened from disk on demand)
    /// when opening one more would exceed this. `0` = unlimited (never evict); the default is non-zero
    /// (1024). ORTHOGONAL to `max_streams` (which bounds how many streams may EXIST). The default stream
    /// is never evicted.
    max_open_streams: usize,
    /// The idle window after which an idle, fully-caught-up, lease-free NAMED work-group is evicted
    /// from memory (refs #277, #240), in MILLISECONDS: the lifecycle reclaim that complements the
    /// `max_groups` cap. `0` = DISABLED (never evict), the default; a non-zero value opts in. The
    /// durable per-group checkpoint is never deleted, so a re-subscribe resumes; only fully-caught-up
    /// groups are evicted, so a consumer's committed position is never lost.
    group_idle_evict_ms: u64,
    /// How long a group stays that nobody uses, in milliseconds. 0 means for good.
    group_expiry_ms: u64,
    /// The refuse-to-boot RAM ceiling in BYTES (#115, #19, #10), wired into
    /// [`EngineConfig::ram_ceiling_bytes`]. `0` = UNSET (the default for `balanced`/`throughput`):
    /// the guard is off and `ironbus_ram_headroom_bytes` reports the `-1` sentinel. When set
    /// (`edge-tiny` sets 64 MiB), the broker refuses to start if the WORST-CASE bounded-buffer
    /// footprint the configured caps imply (`max_connections` * the per-connection in-flight + read
    /// buffers, plus the per-group state and the fixed overhead; see
    /// `ironbus_server::rss::worst_case_buffer_bytes`) PROVABLY exceeds it, and the headroom gauge
    /// reports a real `ceiling - RSS` value. The publishes that wait for the append actor take at most
    /// a 32nd of it then.
    ram_ceiling_bytes: u64,
    /// The disk-full overflow policy (#82): what happens to a message for which a stream has no room, because
    /// it is at `max_total_bytes` or the disk is full. `DropNew` (the default) refuses it, `DropOldest` deletes
    /// the oldest messages of the same stream instead.
    disk_full_policy: DiskFullPolicyArg,
    /// The named-stream STORAGE MODE (#597), wired into [`EngineConfig::storage_mode`]: `PerStream`
    /// (the default, byte-for-byte today) gives every named stream its own log; `SharedWal` opts in
    /// to the high-stream-count density fallback (many streams, ONE tagged commit log). RESTART-ONLY
    /// and layout-bound: deliberately absent from the SIGHUP-reloadable subset, and the engine
    /// fail-closed refuses a data dir laid out by the other mode.
    storage_mode: StorageModeArg,
    /// The resolved APPEND-SHARD count (#811), `>= 1`: `1` (the default) is today's single-actor write
    /// plane; a `> 1` value is the RESOLVED `--append-shards` request (auto core-count or an explicit
    /// count, capped at [`ironbus_server::actor::MAX_APPEND_SHARDS`]; shared-WAL is forced to 1). Carried here only so the
    /// materialized-config startup log can report it — in this release it is INERT (the broker runs one
    /// append shard regardless; the C8 flip spawns K actors off this value). RESTART-ONLY.
    append_shards: usize,
    visibility_ms: u64,
    /// Enable the OPT-IN read-only `/admin` introspection endpoint on the health server (#99). OFF
    /// by default: only with `--enable-admin` (and only when `--health-addr` is set) does `/admin`
    /// serve a JSON operational snapshot; otherwise it is a 404 like any unknown path. It is
    /// READ-ONLY and UNAUTHENTICATED, sharing `/metrics`'s trust model (loopback or a trusted
    /// network, the #105/#107 threat model), so it must run only where `/metrics` is already
    /// trusted. It exposes no mutating action and no secret material.
    enable_admin: bool,
    /// Turn ON OTLP span export (#99, #352). OFF by default. When set AND the broker is built with
    /// the non-default `otlp` feature, the bounded span queue drains into the concrete
    /// opentelemetry-otlp gRPC exporter shipping to [`Self::otlp_endpoint`]. On the DEFAULT build (no
    /// `otlp` feature), setting this logs a clear "built without otlp" diagnostic and export stays
    /// off, so the flag is harmless on the shipped binary. Platform-neutral (validated on every
    /// platform); only the Unix serve path wires the exporter.
    enable_otlp_export: bool,
    /// The OTLP collector endpoint (#352): where the span exporter ships when export is on, e.g.
    /// `http://127.0.0.1:4317` (plaintext gRPC, the default OTLP/gRPC port). `None` falls back to the
    /// in-crate default endpoint. Read only when export is on AND the `otlp` feature is built in;
    /// inert otherwise.
    otlp_endpoint: Option<String>,
    /// The part of the messages that the broker sends spans about, from 0 to 1. This is about messages without a trace of
    /// their own: for the others, it does what their producer does.
    otlp_sample_ratio: f64,
    /// The `/healthz` liveness hysteresis window in MILLISECONDS (#95): the broker's accept loop ticks
    /// a monotonic-clock progress beacon every iteration (idle too), and `/healthz` answers 503 only
    /// after this long with no tick, so a slow-but-progressing fsync never fails liveness and a
    /// healthy idle loop stays 200. `0` = the watchdog is DISABLED (a static-200 `/healthz` while up).
    /// Default 10 s (`DEFAULT_HEALTH_LIVENESS_WINDOW_MS`).
    health_liveness_window_ms: u64,
    /// The append-actor wedge-watchdog bound in MILLISECONDS (#862): a durability `fdatasync` that hangs
    /// longer than this wedges the single append actor, and the broker flips `/healthz` AND `/readyz` to
    /// 503 (so an orchestrator restarts it) instead of leaving liveness green and hanging `/readyz`. `0`
    /// = DISABLED. Default 30 s (`DEFAULT_ACTOR_WATCHDOG_BOUND_MS`), far above any legitimate slow fsync.
    actor_watchdog_bound_ms: u64,
    /// Acknowledge a NON-LOOPBACK `--health-addr` bind (#95), fail-closed default. The health surface
    /// (`/metrics`, `/healthz`, `/readyz`, optional `/admin`) is UNAUTHENTICATED and UNENCRYPTED: TLS
    /// (#107) and an auth identity (#106) are specified but NOT yet wired, so per the #107 bind
    /// invariant a non-loopback health bind refuses to start unless the operator deliberately opts in
    /// here, at which point the broker logs a loud warning. Loopback binds ignore this flag and never
    /// warn. There is NO override for the wire-protocol `--addr` bind; this is the health surface only.
    health_allow_public: bool,
    /// The COUNT bound on each per-producer effectively-once dedup window (#3, #33): the most
    /// `(msg_id, offset)` entries one producer's window keeps before evicting the oldest. Dedup is OFF
    /// by default and activates per-producer ONLY when a publish carries a `msg_id`; this only sizes
    /// the window when it does. Default 100k (`DEFAULT_DEDUP_MAX_IDS`); floored to 1 by the engine.
    dedup_max_ids: usize,
    /// The TIME bound on each per-producer dedup window (#3, #33), in MILLISECONDS of monotonic time:
    /// an entry older than this is evicted regardless of the count bound. Default 2 min
    /// (`DEFAULT_DEDUP_WINDOW_MS`); `0` disables the time bound (only the count bound applies).
    dedup_window_ms: u64,
    /// The cap on the NUMBER of distinct per-producer dedup windows (#33): the `producer_id` is
    /// wire-supplied and attacker-chosen, so this bounds the TOTAL dedup memory. A fresh
    /// `producer_id` over the cap evicts the least-recently-active window (an approximate LRU), so a
    /// flood of distinct ids cannot grow RAM without bound. Default 4096
    /// (`DEFAULT_DEDUP_MAX_PRODUCERS`); floored to 1 by the engine.
    dedup_max_producers: usize,
    /// The cap on concurrently-PREPARED transactional half messages (#909): the most half messages the
    /// txn 2PC store buffers (durable + resident) before a further `TxnPrepare` is refused. The `txn_id`
    /// is wire-supplied and attacker-chosen, so this bounds the resident prepared-payload RAM the
    /// refuse-to-boot guard charges (term 7) — the txn sibling of `dedup_max_producers`. Threaded into
    /// the engine via `Engine::set_txn_config`. Default `65_536` (`DEFAULT_MAX_PREPARED`); `edge-tiny`
    /// LOWERS it (each slot is a maximal frame) so the guard fits its 64 MiB ceiling; floored to 1 by the
    /// engine.
    max_prepared: usize,
    /// The OPTIONAL exact resident-byte budget for prepared half messages (#909 follow-up, #958): `0` =
    /// OFF (only the count cap `max_prepared` binds); when non-zero the engine's per-prepare byte
    /// accounting refuses any prepare that would push the resident sum past it, so the refuse-to-boot
    /// guard's term-7 charge is the exact byte budget rather than the worst-case `max_prepared * maximal
    /// frame` — the txn sibling of `consumer_credit_bytes`. Threaded into the engine via
    /// `Engine::set_txn_config`. Default `0` (OFF) on every preset.
    max_prepared_bytes: u64,
    /// How long a transaction can be open before the broker rolls it back (#640). 0 means for good.
    txn_timeout_ms: u64,
    /// The DURABILITY LEVEL (#341, #379): how an ack relates to the covering `fdatasync`. Default
    /// [`DurabilityLevelArg::Sync`] (ack only after the covering fdatasync, I2, ZERO acked loss on a
    /// power cut), so a zero-config broker is power-loss safe. The relaxed levels weaken I2 by a
    /// documented loss window and are strictly opt-in; the unbounded-loss ones (`async`/`none`) refuse
    /// to boot without `async_loss_ack` (the none/async safety gate). Platform-neutral so it is
    /// validated on every platform; the Unix on-disk path maps it to the engine enum.
    durability_level: DurabilityLevelArg,
    /// The durable-write IO-MODE knob (perf/iomode-direct). Default
    /// [`ironbus_storage::substrate::IoMode::Buffered`] — today's buffered `StdFile`, so a
    /// zero-config broker is byte-and-behavior identical. `Direct` requests the SAFE T1 `O_DIRECT` tier
    /// (data straight to the device over pre-formatted written extents, durability barrier KEPT —
    /// ack-implies-durable holds, same I2 as buffered); `Auto` enables it only where the substrate
    /// probe confirms network-durable storage. Resolved to a concrete `StdFs` strategy at boot in
    /// `open_disk_engine` (where the data dir exists and the probe can run); never weakens durability
    /// in any mode (only the sync MECHANISM differs). Platform-neutral so it is parsed on every
    /// platform; the non-Linux on-disk path degrades `direct`/`auto` to buffered.
    io_mode: ironbus_storage::substrate::IoMode,
    /// The COMPRESSION CODEC knob (#12, #387, wired by #430). Default [`CompressionArg::Lz4`]
    /// (the ADR-0003 pure-Rust default codec). The resolved knob is threaded into
    /// `EngineConfig::compression` by `open_disk_engine`, so the write path stores each
    /// compressible payload at or over the 64-byte threshold as a compressed object behind the
    /// `COMPRESSED` record flag, exactly what the materialized-config line echoes. The runtime's
    /// raw-store / never-expand guards and its decoder resilience (the decompressed-size cap,
    /// unknown-codec POISON) are codec-independent. Platform-neutral so it is parsed/validated on
    /// every platform. The opt-in `zstd` codec (and its level knob) is deferred per ADR-0003 and
    /// not accepted on the default build.
    compression: CompressionArg,
    /// The `interval` level's TIME window in MILLISECONDS (#341): the most time an acked-but-unsynced
    /// record may sit before a forced `fdatasync`, bounding the worst-case loss. Only consulted under
    /// `durability_level == interval`. Default 1 s (`DEFAULT_FLUSH_INTERVAL_MS`); `0` disables the time
    /// trigger (the byte budget alone forces the sync), but the validation requires at least one
    /// positive trigger so an `interval` broker always has a bound.
    flush_interval_ms: u64,
    /// The `interval` level's BYTE budget (#341): the most UNSYNCED record bytes that may accumulate
    /// before a forced `fdatasync`. Only consulted under `durability_level == interval`. Default 1 MiB
    /// (`DEFAULT_FLUSH_MAX_BYTES`); `0` disables the byte trigger (the time window alone forces the
    /// sync). The EFFECTIVE worst-case loss bound is the smaller of the time and byte triggers.
    flush_max_bytes: u64,
    /// DEPRECATED AND IGNORED (#1040): the retired #454/#472 group-commit gather window in
    /// microseconds. The pipelined sync tier's SELF-CLOCKING group commit replaced it — the
    /// in-flight `fdatasync` is the batching window now, with zero idle-start latency and
    /// unbounded amortization, where this knob was both a latency floor and a coalescing ceiling.
    /// Still parsed, resolved, and validated (config compatibility: an existing unit file keeps
    /// booting), still printed in the materialized-config line, and passed inert to
    /// `spawn_actor_with_gather`; a NON-DEFAULT value draws a one-line startup deprecation
    /// warning. Bounded at 1 second by validation, exactly as before.
    commit_gather_us: u64,
    /// The pipelined sync tier's DIRTY-BYTE admission bound (#1040, INV-9): the most unsynced
    /// (appended-but-not-yet-fdatasync'd) record bytes the append actor admits before it
    /// THROTTLES a producer (blocks admission until the in-flight barrier completes — never a
    /// shed, the sync tier's semantics). Bounds the recovery/replay window and the page-cache
    /// exposure under a slow disk with fast producers. Defaults to
    /// [`ironbus_server::engine::DEFAULT_SYNC_MAX_DIRTY_BYTES`] (16 MiB); explicit `0` disables
    /// the bound. Only the fsync-before-ack tier (durability `sync` on a real-barrier backend)
    /// enforces it; every other tier ignores it.
    sync_max_dirty_bytes: u64,
    /// The explicit DATA-LOSS ACKNOWLEDGEMENT for the unbounded-loss levels (#49, #379): the
    /// `--async-loss-ack` (a.k.a. `i-accept-acknowledged-data-loss`) bare flag. `async` and `none`
    /// WAIVE I2 with an unbounded loss window, so they REFUSE TO BOOT unless this is set (the
    /// fail-closed none/async safety gate). `sync` and `interval` ignore it. When a gated level boots
    /// with the ack, the broker logs a LOUD startup warning that I2 is waived and the worst-case loss
    /// for the active level.
    async_loss_ack: bool,
    /// The storage BACKEND (#443): [`StorageArg::Disk`] (the default, the durable on-disk store,
    /// byte-for-byte unchanged behavior) or the opt-in ephemeral [`StorageArg::Memory`] (the SAME
    /// engine and the SAME `EngineConfig` over `EphemeralFs` (#492): no files, no fsync, NO power-loss
    /// or restart durability; a clean stop or crash loses every acked message by contract).
    /// Platform-neutral so it is parsed/validated on every platform; the Unix serve path dispatches
    /// on it statically (one monomorphized run per backend, no dyn dispatch on the hot path).
    storage: StorageArg,
    /// The explicit EPHEMERAL data-loss consent for `--storage memory` (#443): the
    /// `--ephemeral-loss-ack` bare flag. Memory mode REFUSES TO BOOT without it (the fail-closed
    /// ephemeral safety gate, mirroring the `--async-loss-ack` none/async precedent): an ack in
    /// memory mode survives a connection drop and an engine hiccup, never a process exit, so the
    /// operator must explicitly accept that a clean stop or crash loses every acked message. A
    /// DEDICATED flag (not `--async-loss-ack`) so the two distinct loss contracts are never
    /// conflated. `disk` mode ignores it.
    ephemeral_loss_ack: bool,
    /// The CoDel time-in-queue (sojourn) shedding TARGET in MILLISECONDS (#68): the acceptable
    /// standing produce-admission latency before the load-shed begins. `0` = DISABLED (the default),
    /// so a zero-config broker behaves exactly as today (byte-cap shed + consumer credit only). When
    /// set, the RFC 8289 recommended 5 ms is the doc value, and the engine CLAMPS it to `[1 ms, 1 s]`
    /// (never rejected). A sustained admission sojourn above it for `codel_interval_ms` sheds NEW
    /// produces with the typed "shed under load" signal, never dropping an accepted record.
    codel_target_ms: u64,
    /// The CoDel INTERVAL in MILLISECONDS (#68): the window the admission sojourn must stay above
    /// `codel_target_ms` before shedding, clamped to `[20 ms, 10 s]`. Only consulted when
    /// `codel_target_ms` is non-zero. Default 100 ms (the RFC 8289 value).
    codel_interval_ms: u64,
    /// The per-client retry-budget RATIO in PARTS PER MILLION (#69): the fraction of a client's
    /// request rate its retries may occupy before the broker-side throttle sheds them. `0` = DISABLED
    /// (the default). The doc budget is 10% (`100000`).
    retry_budget_ratio_per_million: u64,
    /// The per-client retry-budget sliding WINDOW in MILLISECONDS (#69), only consulted when the
    /// ratio is non-zero. Default 60 s.
    retry_budget_window_ms: u64,
    /// The fire-and-forget (un-credited) token-bucket MESSAGE rate in msg/s (#69): caps the
    /// QoS-0-equivalent tier so it cannot bypass the consumer-credit brake. `0` = DISABLED (the tier
    /// is ungoverned, as today). The doc default is 5000.
    fire_and_forget_msg_rate: u64,
    /// The fire-and-forget token-bucket BYTE rate in bytes/s (#69). `0` = disabled. Doc default
    /// 5 MiB/s.
    fire_and_forget_byte_rate: u64,
    /// The fire-and-forget token-bucket refill granularity in MILLISECONDS (#69): sizes the burst
    /// ceiling. Default 100 ms.
    fire_and_forget_refill_ms: u64,
    /// The starting / static-floor EGRESS concurrency limit for the AIMD downstream limiter (#69),
    /// adapted within `[4, 128]`. `0` is treated as the doc default floor (16) by the limiter.
    egress_limit: u32,
    /// How long a consumer waits for messages if there are none ([`EngineConfig::consume_longpoll_ms`]).
    consume_longpoll_ms: u64,
    /// Whether Linux `sendfile(2)` zero-copy Tier-S delivery (#1034 / #658) is ENABLED (default `true` =
    /// AUTO-ON). `--no-zero-copy-sendfile` flips it `false` (the operator kill-switch that forces the
    /// userspace copy path). Installed on the base engine handle via
    /// [`ironbus_server::actor::EngineHandle::with_zero_copy_sendfile`].
    zero_copy_sendfile: bool,
    /// The `sendfile(2)` MIN-SPLICE threshold in BYTES (#1198, `--min-splice-bytes`, default 64 KiB):
    /// a spliceable run below this many on-disk bytes is served through the byte-identical copy path
    /// (the splice's fixed per-run costs — syscall + directive bookkeeping + interleaved socket writes
    /// — only pay once the avoided body copy is large enough). `0` splices every non-empty run.
    /// Above 256 KiB, only single long messages are spliced, because a batch has no more than that.
    /// Threaded into [`EngineConfig::min_splice_bytes`]; `--no-zero-copy-sendfile` remains the full
    /// kill-switch. See `ironbus_server::engine::DEFAULT_MIN_SPLICE_BYTES` for the measured basis.
    min_splice_bytes: u64,
    /// The per-stream DEFAULT message TTL in MILLISECONDS (V2-M4 #549, wired by #710): a record
    /// older than this (its durable producer `timestamp_ms + ttl` against the wall-clock seam) is
    /// EXPIRED — skipped on read, never delivered, reclaimed by the segment reap. `0` = OFF (the
    /// default), byte-identical. Combines LOWER-WINS with any per-message `TTL1` headers-prefix TTL.
    /// Threaded into [`EngineConfig::default_message_ttl_ms`].
    default_message_ttl_ms: u64,
    /// The maximum accepted per-message delivery DELAY in MILLISECONDS (V2-M4 #555): a publish
    /// whose `DLY1` delayed-delivery request exceeds this is REJECTED fail-closed (typed
    /// `ERR_DELAY_TOO_LONG`), never silently clamped — an un-due record pins its group cursors and
    /// thereby the retention reap floor, so an unbounded schedule would pin retention forever.
    /// Default 3 days (`DEFAULT_MAX_DELAY_MS`, the `RocketMQ` 5.x timer-max parity point); `0` =
    /// UNBOUNDED. Threaded into [`EngineConfig::max_delay_ms`].
    max_delay_ms: u64,
    /// The dead-letter EXCHANGE target subdirs (V2-M4 #551, wired by #710), already VALIDATED at
    /// parse by [`ironbus_storage::dlq::DeadLetterExchange::new`]. EMPTY = no exchange (the fixed
    /// `dlq/` sink, byte-identical). Non-empty routes EVERY dead-letter (max-deliver, TTL-expired
    /// with the flag below, and `Term` rejects) to EVERY listed target, reason-tagged; named
    /// streams route through the same list under their own `streams/<hex>/` tree. Threaded into
    /// [`EngineConfig::dead_letter_exchange`].
    dead_letter_exchange: Vec<String>,
    /// Whether a TTL-EXPIRED message is dead-lettered to the exchange (reason `ttl-expired`)
    /// instead of reclaimed by retention (#549/#551). Inert without an exchange (a coupled-set
    /// warning says so). Threaded into [`EngineConfig::dead_letter_expired`].
    dead_letter_expired: bool,
    /// The fsync-HEADROOM admission window in BYTES (#378): the most un-fsynced (buffered-but-not-
    /// durable) record bytes the BUFFERED write frontier may run ahead of the DURABLE frontier before
    /// a new produce is throttled (a group-commit drain forced first) or shed. `0` = DISABLED (the
    /// default), so a zero-config broker is unchanged; a non-zero value is the opt-in tight RAM /
    /// loss-window bound on the un-fsynced backlog. Under `sync` it throttles (drain-then-admit, never
    /// loses); under a relaxed durability level it caps the loss window by shedding new produces once
    /// the un-fsynced backlog fills. Reuses the engine's `unsynced_bytes()` frontier (#341).
    wal_fsync_headroom_bytes: u64,
    /// The graceful-shutdown DRAIN TIMEOUT in MILLISECONDS (#637, V2-M7): the bound on how long the
    /// SIGTERM drain (flush the pending produce batch + checkpoint every group) may run before the
    /// broker force-exits. On a stop signal the broker flips `/readyz` to 503 (stop being routed new
    /// work), THEN drains in-flight work, and if the drain has not completed within this window it
    /// exits anyway rather than hang an orchestrated shutdown forever. Default 30 s
    /// (`DEFAULT_DRAIN_TIMEOUT_MS`); `0` = wait indefinitely for the drain (no force-exit, the
    /// historical unbounded behavior). The drain itself never loses an acked-but-unflushed record (the
    /// flush+checkpoint is the same #195 path); the timeout only bounds how long we wait for it.
    drain_timeout_ms: u64,
    /// The security AUDIT-EVENT stream sink (#635, V2-M7): where structured auth-outcome / scope-denial
    /// / config-change events are written. `None` = no audit stream (the zero-cost default, byte-for-
    /// byte historical). `Some("stderr")` writes to the broker's stderr log stream; `Some("@<path>")`
    /// appends to a file at `<path>` (an owner-only audit log). Events carry the identity NAME and the
    /// mechanism/scope/verb tags only — NEVER a credential. Operator-selectable, off by default.
    audit_log: Option<String>,
    /// The least severe events to log. Live-reloadable.
    log_level: LogLevel,
    /// What to do at the start if records in finished segments are damaged.
    damaged_segments: DamagedSegments,
    /// The file with the key for encryption at rest (#780), and the number of this key. Always `None` in a build without the
    /// feature `encryption`.
    encryption_key: Option<(String, u64)>,
}

// Only the Unix `bench` execution path constructs a default `ServeConfig` (the isolated broker); on
// a non-Unix target the `bench` run is stubbed out, so gate the constructor to avoid a dead-code
// warning under `-D warnings`.
#[cfg(unix)]
impl ServeConfig {
    /// The compiled-default `ServeConfig`, every knob at its built-in default. The `bench` (#94)
    /// isolated in-process broker starts from this and then sets only its checkpoint interval, so
    /// the bench broker matches the shipped `serve` defaults in every other respect. Defined once
    /// here so it cannot drift from the per-flag default constants.
    fn bench_default() -> ServeConfig {
        ServeConfig {
            consume_longpoll_ms: 0,
            // Zero-copy `sendfile(2)` delivery (#1034) AUTO-ON, the shipped default (the in-process bench
            // broker is a memory backend, where the fd path fail-closes to the copy path anyway).
            zero_copy_sendfile: true,
            // The `sendfile(2)` min-splice threshold (#1198) at its shipped 64 KiB default.
            min_splice_bytes: ironbus_server::engine::DEFAULT_MIN_SPLICE_BYTES,
            // V2-M4 routing richness (#549/#551) at its shipped defaults: no TTL, no dead-letter
            // exchange (the fixed `dlq/`), expired-routing off — the historical broker.
            default_message_ttl_ms: 0,
            max_delay_ms: DEFAULT_MAX_DELAY_MS,
            dead_letter_exchange: Vec::new(),
            dead_letter_expired: false,
            // The bench broker is the shipped default set, i.e. the `balanced` profile.
            profile: Profile::Balanced,
            profile_schema_version: PROFILE_SCHEMA_VERSION,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
            max_deliver: DEFAULT_MAX_DELIVER,
            allow_unlimited_deliver: false,
            backoff_ms: Vec::new(),
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            consumer_credit: DEFAULT_CONSUMER_CREDIT,
            consumer_credit_bytes: DEFAULT_CONSUMER_CREDIT_BYTES,
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            max_total_bytes: DEFAULT_MAX_TOTAL_BYTES,
            min_free_bytes: None,
            tindex_stride_records: DEFAULT_TINDEX_STRIDE_RECORDS,
            max_retained_bytes: DEFAULT_MAX_RETAINED_BYTES,
            max_age_ms: DEFAULT_MAX_AGE_MS,
            max_messages: DEFAULT_MAX_MESSAGES,
            // Key compaction (#337) is OFF by default.
            compact: false,
            max_groups: DEFAULT_MAX_GROUPS,
            shares_keys: false,
            max_streams: DEFAULT_MAX_STREAMS,
            max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
            group_idle_evict_ms: DEFAULT_GROUP_IDLE_EVICT_MS,
            group_expiry_ms: DEFAULT_GROUP_EXPIRY_MS,
            ram_ceiling_bytes: DEFAULT_RAM_CEILING_BYTES,
            disk_full_policy: DiskFullPolicyArg::DropNew,
            storage_mode: StorageModeArg::PerStream,
            // A single append shard = today's single-actor write plane (#811, the inert K=1 default).
            append_shards: 1,
            visibility_ms: DEFAULT_VISIBILITY_MS,
            enable_admin: false,
            enable_otlp_export: false,
            otlp_endpoint: None,
            otlp_sample_ratio: DEFAULT_OTLP_SAMPLE_RATIO,
            health_liveness_window_ms: DEFAULT_HEALTH_LIVENESS_WINDOW_MS,
            actor_watchdog_bound_ms: DEFAULT_ACTOR_WATCHDOG_BOUND_MS,
            health_allow_public: false,
            dedup_max_ids: DEFAULT_DEDUP_MAX_IDS,
            dedup_window_ms: DEFAULT_DEDUP_WINDOW_MS,
            dedup_max_producers: DEFAULT_DEDUP_MAX_PRODUCERS,
            // #909: the bench broker uses the shipped default prepared cap (the guard is off here).
            max_prepared: DEFAULT_MAX_PREPARED,
            // #958: no exact byte budget by default (OFF), so only the count cap binds.
            max_prepared_bytes: 0,
            txn_timeout_ms: DEFAULT_TXN_TIMEOUT_MS,
            // The bench broker runs the default durable level (#341): ack-implies-durable, the same
            // power-loss-safe guarantee the shipped `serve` default carries.
            durability_level: DurabilityLevelArg::Sync,
            // The bench broker runs the default compression codec (#387): lz4 per ADR-0003.
            io_mode: ironbus_storage::substrate::IoMode::Buffered,
            compression: CompressionArg::Lz4,
            flush_interval_ms: DEFAULT_FLUSH_INTERVAL_MS,
            flush_max_bytes: DEFAULT_FLUSH_MAX_BYTES,
            // The retired gather knob at its (inert) default (#1040): kept so the materialized
            // config and reload comparisons stay stable for existing deployments.
            commit_gather_us: DEFAULT_COMMIT_GATHER_US,
            // The pipelined sync tier's dirty-byte bound at its shipped 16 MiB default (#1040):
            // the bench broker must match the `serve` default so its measured durable produce
            // reflects what operators actually run.
            sync_max_dirty_bytes: ironbus_server::engine::DEFAULT_SYNC_MAX_DIRTY_BYTES,
            async_loss_ack: false,
            // The default storage backend (#443): the durable on-disk store, no ephemeral consent.
            storage: StorageArg::Disk,
            ephemeral_loss_ack: false,
            // Backpressure controls (#68, #69) default to inert in this config builder.
            codel_target_ms: 0,
            codel_interval_ms: DEFAULT_CODEL_INTERVAL_MS,
            retry_budget_ratio_per_million: 0,
            retry_budget_window_ms: DEFAULT_RETRY_BUDGET_WINDOW_MS,
            fire_and_forget_msg_rate: 0,
            fire_and_forget_byte_rate: 0,
            fire_and_forget_refill_ms: DEFAULT_FIRE_AND_FORGET_REFILL_MS,
            egress_limit: DEFAULT_EGRESS_LIMIT,
            wal_fsync_headroom_bytes: DEFAULT_WAL_FSYNC_HEADROOM_BYTES,
            // The graceful-drain timeout (#637) and the audit stream (#635) are inert in the bench
            // broker: the bench harness drives an isolated in-process broker with no signal/orchestrator
            // teardown and no auth, so neither knob is exercised. The default drain timeout matches the
            // shipped `serve` default so a future bench teardown behaves like production.
            drain_timeout_ms: DEFAULT_DRAIN_TIMEOUT_MS,
            audit_log: None,
            log_level: LogLevel::default(),
            damaged_segments: DamagedSegments::default(),
            encryption_key: None,
        }
    }
}

/// Maps a data-dir lifecycle/lock failure (#89) onto the frozen CLI exit-code scheme. A
/// non-directory path is an operator MISCONFIGURATION (usage, exit 1); an unwritable mount, a
/// lock-IO fault, and the "another broker already running" contention are RUNTIME faults that fail
/// the broker start (internal, exit 70). All carry the typed message naming the data dir.
#[cfg(unix)]
fn map_dir_error(e: &dirlock::DirError) -> CliError {
    match e {
        dirlock::DirError::NotADirectory(_) => CliError::Usage(e.to_string()),
        dirlock::DirError::NotWritable(..)
        | dirlock::DirError::AlreadyLocked(_)
        | dirlock::DirError::LockIo(..) => CliError::Internal(e.to_string()),
    }
}

/// Resolves a `--health-addr` to its socket addresses and classifies the bind as loopback or not, the
/// fail-closed SECURE-BIND guard for the health surface (#95, the #107 bind invariant).
///
/// Resolution is on the RESOLVED address, never the literal string: a hostname that resolves to a
/// routable IP is non-loopback, and the wildcards `0.0.0.0` / `::` are non-loopback (they expose every
/// interface). A bind is loopback only when EVERY resolved address is loopback (`127.0.0.0/8` or
/// `::1`), so a name that maps to both `127.0.0.1` and a routable IP is treated as non-loopback.
///
/// Returns the resolved addresses to bind, plus whether the bind is loopback. An address that resolves
/// to nothing is a usage error. The CALLER applies the policy: a non-loopback bind without
/// `--health-allow-public` is refused (the health surface is unauthenticated and unencrypted today),
/// and with the ack it binds after a loud warning.
///
/// # Errors
/// [`CliError::Usage`] if the address cannot be resolved (an unresolvable host or a malformed
/// `host:port`), so a typo fails closed rather than silently binding nothing.
// Used on the Unix serve path and exercised by the (platform-independent) unit tests; gated so a
// non-Unix non-test build, where `serve` is stubbed out, does not carry it as dead code under
// `-D warnings`.
#[cfg(any(unix, test))]
fn resolve_and_classify_health_bind(haddr: &str) -> Result<(Vec<SocketAddr>, bool), CliError> {
    let resolved: Vec<SocketAddr> = haddr
        .to_socket_addrs()
        .map_err(|e| {
            CliError::Usage(format!(
                "`--health-addr` value `{haddr}` could not be resolved to an address: {e}"
            ))
        })?
        .collect();
    if resolved.is_empty() {
        return Err(CliError::Usage(format!(
            "`--health-addr` value `{haddr}` resolved to no address"
        )));
    }
    // Loopback ONLY if every resolved address is loopback; the wildcard `0.0.0.0`/`::` is unspecified
    // (not loopback), so it is correctly classified non-loopback by `is_loopback()`.
    let loopback = resolved.iter().all(|a| a.ip().is_loopback());
    Ok((resolved, loopback))
}

/// The fatal usage error for a non-loopback `--health-addr` bind without the `--health-allow-public`
/// acknowledgement (#95): the health surface is UNAUTHENTICATED and UNENCRYPTED, whatever the clients of the
/// broker need, so per the #107 bind invariant the broker refuses to start and
/// names the address, says which protections are missing, and points at the safe options. Fail-closed
/// (exit 1, before any listener opens): there is no window where an unprotected non-loopback health
/// socket accepts a connection.
#[cfg(any(unix, test))]
fn health_non_loopback_refusal(haddr: &str) -> CliError {
    CliError::Usage(format!(
        "refusing to bind non-loopback health address `{haddr}`: the health surface (/metrics, \
         /healthz, /readyz, /admin) is UNAUTHENTICATED and UNENCRYPTED, also if clients of the broker \
         need a login, so exposing it off loopback would leak topology \
         and offsets and invite a scrape-amplification DoS. Bind a loopback address (the default is \
         a 127.0.0.1 health port) and scrape it over a localhost tunnel, OR pass \
         --health-allow-public to acknowledge that the metrics endpoint is unauthenticated and bind \
         it anyway (a loud startup warning is logged). This acknowledgement covers the health \
         surface only; the wire-protocol --addr bind has no such override."
    ))
}

/// The outcome of the secure-bind guard for a `--health-addr` that WAS set (#95): the resolved
/// addresses to bind, and whether to emit the loud unauthenticated-surface warning (true only for an
/// acknowledged non-loopback bind). A non-loopback bind without the acknowledgement does not produce
/// this; it is a fatal [`CliError::Usage`] from [`health_bind_decision`].
#[cfg(any(unix, test))]
#[derive(Debug)]
struct HealthBindDecision {
    /// The resolved socket addresses to bind, exactly what the guard classified.
    addrs: Vec<SocketAddr>,
    /// Whether to log the loud "unauthenticated network health surface" warning at startup (an
    /// acknowledged non-loopback bind), so the operator who opted in always sees it.
    warn_public: bool,
}

/// Applies the fail-closed SECURE-BIND policy (#95) to a set `--health-addr`: resolve and classify it,
/// then REFUSE a non-loopback bind unless `allow_public` was set. The single decision seam `cmd_serve`
/// uses, so the policy (loopback binds silently, non-loopback needs the ack and then warns) is in one
/// testable place: a unit test drives every branch, so removing the guard fails a test.
///
/// # Errors
/// [`CliError::Usage`] if the address does not resolve, or if it is non-loopback and `allow_public`
/// is `false` (the fail-closed refusal naming the address and the missing protections).
#[cfg(any(unix, test))]
fn health_bind_decision(haddr: &str, allow_public: bool) -> Result<HealthBindDecision, CliError> {
    let (addrs, loopback) = resolve_and_classify_health_bind(haddr)?;
    if loopback {
        // Loopback MAY run unauthenticated, silently: the trust boundary is the host itself.
        return Ok(HealthBindDecision {
            addrs,
            warn_public: false,
        });
    }
    if !allow_public {
        // Non-loopback with no acknowledgement: fail closed, before any side effect.
        return Err(health_non_loopback_refusal(haddr));
    }
    // Acknowledged non-loopback: bind it, but warn loudly on every startup.
    Ok(HealthBindDecision {
        addrs,
        warn_public: true,
    })
}

/// What [`wire_bind_decision`] allows (#629, `docs/TRANSPORT.md` section 2).
#[cfg(any(unix, test))]
#[derive(Debug)]
struct WireBindDecision {
    /// Set if other hosts can reach the port and the broker does not encrypt it, which takes
    /// `--insecure-plaintext-wire`. The start warns about it.
    transport_plaintext_optin: Option<TransportPlaintextOptin>,
    /// Whether other hosts can reach the port. Then there are limits for clients that have not logged in
    /// yet (#633).
    is_public: bool,
}

/// The auditable shape of an accepted `--insecure-plaintext-wire` non-loopback bind (#629): the
/// operator EXPLICITLY accepted that the broker wire is plaintext (TLS terminated upstream by a mesh /
/// proxy / VPN). Carried out of the decision so `cmd_serve` emits the loud startup WARNING and a
/// reviewer/test can assert the posture. Holds only the (non-secret) address; the auth identity that is
/// also required is loaded separately. Its presence is itself the audit signal — "this bind is plaintext
/// by explicit operator opt-in", never silent.
#[cfg(any(unix, test))]
#[derive(Debug, Clone)]
struct TransportPlaintextOptin {
    /// The non-loopback wire address the operator opted into binding in plaintext (non-secret).
    addr: String,
}

/// Whether only programs on this host can reach a port at `addr`, which `flag` has set. The same rule holds for the port for clients
/// and for the one for the other nodes of a cluster: every address that a name stands for has to be a loopback one (`127.0.0.0/8` or
/// `::1`). `0.0.0.0` and `::` are not, because they stand for all addresses of the host.
///
/// # Errors
/// [`CliError::Usage`] if the address cannot be resolved (a typo fails closed, never binds nothing).
#[cfg(any(unix, test))]
fn is_loopback(flag: &str, addr: &str) -> Result<bool, CliError> {
    let resolved: Vec<SocketAddr> = addr
        .to_socket_addrs()
        .map_err(|e| {
            CliError::Usage(format!(
                "`{flag}` value `{addr}` could not be resolved to an address: {e}"
            ))
        })?
        .collect();
    if resolved.is_empty() {
        return Err(CliError::Usage(format!(
            "`{flag}` value `{addr}` resolved to no address"
        )));
    }
    Ok(resolved.iter().all(|a| a.ip().is_loopback()))
}

/// THE FAIL-CLOSED WIRE-BIND INVARIANT (#629, V2-M7): decides whether the port for clients may be opened
/// like this. It runs before anything is opened.
///
/// - **loopback**: always, only programs on this host can reach it.
/// - **other addresses**: only if clients have to say who they are
///   ([`TransportSecurityFlags::has_auth_identity`]), and if the broker encrypts the connections
///   (`--tls-cert` and `--tls-key`) or `--insecure-plaintext-wire` says that something in front of it does.
///
/// Files for TLS are refused, also on loopback, if they are not complete or if the build has no TLS: they
/// would promise an encryption that is not there.
///
/// # Errors
/// [`CliError::Usage`] if the port may not be opened like this, or if `--addr` does not resolve.
#[cfg(any(unix, test))]
fn wire_bind_decision(
    addr: &str,
    transport: &TransportSecurityFlags,
) -> Result<WireBindDecision, CliError> {
    if let Some(flag) = transport.reserved_tls_flag() {
        return Err(reserved_tls_flag_refusal(flag));
    }
    let is_encrypted = transport.tls_cert.is_some() && transport.tls_key.is_some();
    let has_tls_files = transport.tls_cert.is_some()
        || transport.tls_key.is_some()
        || transport.tls_client_ca.is_some();
    if has_tls_files && !is_encrypted {
        return Err(tls_incomplete_material_refusal());
    }
    let is_public = !is_loopback("--addr", addr)?;
    if is_public && !is_encrypted && !transport.insecure_plaintext_wire {
        return Err(wire_not_encrypted_refusal(addr));
    }
    if is_public && !transport.has_auth_identity() {
        return Err(wire_without_login_refusal(addr));
    }
    Ok(WireBindDecision {
        transport_plaintext_optin: (is_public && !is_encrypted).then(|| TransportPlaintextOptin {
            addr: addr.to_string(),
        }),
        is_public,
    })
}

/// Decides whether the port for links between clusters may be opened. It has no login and no encryption:
/// whoever reaches it can read the default stream (`--federate`) or write to the leaf hub
/// (`--leaf-hub-serve`). So if other hosts can reach it, or if clients need a login that it would be a way
/// around, it takes `--insecure-plaintext-peers` to open it all the same.
///
/// Returns the address if the start has to warn about it.
///
/// # Errors
/// [`CliError::Usage`] if the port needs the flag and does not have it, or if it has no address of its own
/// (see [`cross_cluster_serve_addr`]).
#[cfg(unix)]
fn link_bind_decision(
    addr: &str,
    federation: &FederationConfig,
    leaf_hub_serve: Option<&str>,
    transport: &TransportSecurityFlags,
) -> Result<Option<SocketAddr>, CliError> {
    if federation.served_streams().is_empty() && leaf_hub_serve.is_none() {
        return Ok(None);
    }
    let link_addr = cross_cluster_serve_addr(addr)?;
    if link_addr.ip().is_loopback() && !transport.has_auth_identity() {
        return Ok(None);
    }
    if !transport.insecure_plaintext_peers {
        return Err(link_refusal(link_addr));
    }
    Ok(Some(link_addr))
}

/// The fail-closed `StrictModes` secret-file permission check (#635, V2-M7, `docs/SECRETS.md` "The
/// fail-closed permission check"). Before opening any listener, the broker stats every secret-bearing
/// file it was told to source and REFUSES to start if the file is unsafe, matching OpenSSH
/// `StrictModes`:
///
/// - Group- or world-readable/writable is fatal: a mode with ANY bit in `0o077` set
///   (`mode & 0o077 != 0`) is rejected (a secret a group or the world can read is not a secret).
/// - Wrong owner is fatal: a secret file not owned by the user the broker runs as is rejected (a
///   `0o600` file owned by another user is still readable by that user).
///
/// The error names the offending path and the failing condition; it NEVER reads or logs the file
/// contents. A missing or unreadable file is also fatal (fail closed, never a silent no-secret).
#[cfg(unix)]
fn strict_mode_check_secret_file(path: &str) -> Result<(), CliError> {
    strict_mode_check_secret_file_inner(path).map_err(|(_condition, err)| err)
}

/// The condition strings for a [`AuditEvent::SecretPermissionRefusal`](ironbus_server::audit::AuditEvent::SecretPermissionRefusal)
/// (#635), matching `docs/SECRETS.md`'s frozen condition set. Returned alongside the typed error so the
/// SERVE path can emit the refusal audit event with the structured condition (the audited check), while
/// the non-serve callers (the config validator, `passwd`) keep the plain string error.
#[cfg(unix)]
const SECRET_REFUSAL_UNREADABLE: &str = "unreadable";
#[cfg(unix)]
const SECRET_REFUSAL_GROUP_WORLD: &str = "group_world_readable";
#[cfg(unix)]
const SECRET_REFUSAL_WRONG_OWNER: &str = "wrong_owner";

/// The shared body of the `StrictModes` check (#635): returns `Ok(())` when the file is owner-only and
/// owned by the broker's EFFECTIVE uid (or by root), or `Err((condition, CliError))` naming both the
/// audit condition tag and the human error. The contents are NEVER read — only `stat`'d. The pure
/// decision is factored into [`strict_mode_secret_file_verdict`] so it is unit-testable with arbitrary
/// uids (this wrapper just does the `stat` and reads the broker's effective uid).
#[cfg(unix)]
fn strict_mode_check_secret_file_inner(path: &str) -> Result<(), (&'static str, CliError)> {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).map_err(|e| {
        (
            SECRET_REFUSAL_UNREADABLE,
            CliError::Usage(format!(
                "refusing to start: secret-bearing file `{path}` could not be read ({e}); a configured \
                 secret reference must resolve to a readable, owner-only file"
            )),
        )
    })?;
    strict_mode_secret_file_verdict(path, meta.mode(), meta.uid(), unsafe_geteuid())
}

/// The PURE `StrictModes` decision for a secret file (#635, #881, #886): given its stat'd `mode` and
/// owner `file_uid`, and the broker's effective uid `our_euid`, returns `Ok(())` only when the file is
/// owner-only AND owned by the broker's effective uid OR by root. No syscall, no fs — so it is unit-
/// testable with arbitrary uids.
///
/// The owner check gates on the FILE owner, NOT on whether the broker is root: a root broker must still
/// reject an attacker-owned 0600 file (a non-root local user could read AND rewrite it), so the only
/// trusted owners are the broker's own (effective) uid and root (uid 0, which a root broker could
/// rewrite anyway) (#881). The comparison uses the EFFECTIVE uid because that is the identity that
/// actually governs the subsequent file read (#886).
#[cfg(unix)]
fn strict_mode_secret_file_verdict(
    path: &str,
    mode: u32,
    file_uid: u32,
    our_euid: u32,
) -> Result<(), (&'static str, CliError)> {
    // `mode & 0o077`: any group/other read/write/execute bit is fatal.
    if mode & 0o077 != 0 {
        return Err((
            SECRET_REFUSAL_GROUP_WORLD,
            CliError::Usage(format!(
                "refusing to start: secret-bearing file `{path}` is group- or world-accessible (mode \
                 {:o}); a secret must be owner-only (chmod 0600). The file contents were not read.",
                mode & 0o7777
            )),
        ));
    }
    // Wrong-owner: a 0600 file owned by ANOTHER (non-root) user is still readable AND writable by that
    // user, so it is rejected even when the broker runs as root.
    if file_uid != our_euid && file_uid != 0 {
        return Err((
            SECRET_REFUSAL_WRONG_OWNER,
            CliError::Usage(format!(
                "refusing to start: secret-bearing file `{path}` is owned by uid {file_uid}, not the \
                 broker's effective uid {our_euid} or root; a secret file must be owned by the user the \
                 broker runs as. The file contents were not read."
            )),
        ));
    }
    Ok(())
}

/// The SERVE-path `StrictModes` check (#635): runs [`strict_mode_check_secret_file_inner`] and, on a
/// failure, EMITS the [`SecretPermissionRefusal`](ironbus_server::audit::AuditEvent::SecretPermissionRefusal)
/// audit event (the file PATH + the failing condition, never the contents) through `audit` before
/// returning the fail-closed error — so a fail-closed boot is observable on the audit stream, exactly
/// the #635 invariant. `audit` is `None` on the non-serve callers (the config validator), which keep the
/// plain check with no emission and no side effect.
#[cfg(unix)]
fn strict_mode_check_secret_file_audited(
    path: &str,
    audit: Option<&ironbus_server::audit::AuditEmitter>,
) -> Result<(), CliError> {
    match strict_mode_check_secret_file_inner(path) {
        Ok(()) => Ok(()),
        Err((condition, err)) => {
            if let Some(audit) = audit {
                audit.emit(
                    &ironbus_server::audit::AuditEvent::SecretPermissionRefusal {
                        path: path.to_string(),
                        condition,
                    },
                );
            }
            Err(err)
        }
    }
}

/// The broker process's EFFECTIVE user id, for the `StrictModes` wrong-owner check (#635, #886). The
/// effective uid (not the real uid) is the identity that governs the secret file's `stat`/read, so it is
/// the right one to compare the file owner against. `libc::geteuid` is always-successful and the only FFI
/// here; `libc` is already a pure-Rust syscall binding in the shipped graph (the data-dir lock uses
/// `flock(2)` the same way).
#[cfg(unix)]
fn unsafe_geteuid() -> u32 {
    // SAFETY: geteuid() takes no arguments, never fails, and only reads the process's effective uid.
    #[allow(unsafe_code)]
    unsafe {
        libc::geteuid()
    }
}

/// Builds the pre-auth `DoS` configuration (#633) from the resolved serve flags. Called ONLY if other
/// hosts can reach the port ([`WireBindDecision::is_public`]); there are no limits on loopback. Maps the three
/// operator knobs (`--preauth-rate-per-ip`, `--max-preauth-connections`, `--auth-failure-lockout`) to
/// the [`PreAuthConfig`], deriving the burst from the rate and using the default lockout window /
/// cooldown (no separate flags for those in v1; the threshold is the operator-facing knob).
#[cfg(unix)]
fn build_preauth_config(
    transport: &TransportSecurityFlags,
) -> ironbus_server::preauth::PreAuthConfig {
    ironbus_server::preauth::PreAuthConfig {
        per_ip_rate_per_sec: transport.preauth_rate_per_ip,
        // The burst is a small multiple of the sustained rate (at least 1), so a legitimate reconnect
        // storm is absorbed while a flood is still capped at the sustained rate.
        per_ip_burst: transport
            .preauth_rate_per_ip
            .saturating_mul(DEFAULT_PREAUTH_BURST_MULT)
            .max(1),
        // `max_preauth_connections` is a usize knob; clamp to u32 for the cap (a half-open cap far below
        // u32::MAX in any real deployment).
        half_open_cap: u32::try_from(transport.max_preauth_connections).unwrap_or(u32::MAX),
        lockout_threshold: transport.auth_failure_lockout,
        lockout_window_ms: DEFAULT_LOCKOUT_WINDOW_MS,
        lockout_cooldown_ms: DEFAULT_LOCKOUT_COOLDOWN_MS,
    }
}

/// Builds the security AUDIT-EVENT emitter (#635, V2-M7) from the resolved `--audit-log` sink
/// reference, over the broker's system clock (the audit envelope's wall-clock stamp). The sink is a
/// reference, never an inline secret:
///
/// - `None` -> the `Null` emitter: emission is a single relaxed sequence bump and an early return (no
///   formatting, no IO), so a broker that did not opt in is byte-for-byte the historical path.
/// - `Some("stderr")` -> the broker's stderr log stream (line-buffered, mutex-guarded so concurrent
///   connection threads never interleave a half-written event).
/// - `Some("@<path>")` -> an APPEND file at `<path>`, created owner-only (`0o600`) if absent and
///   tightened to `0o600` if it already existed (a security audit log is itself owner-only, like the
///   identity table). Opening it is the only side effect; events carry no credential, so the file
///   never holds a secret.
///
/// The events themselves carry the identity NAME and the mechanism/scope/verb tags only — never a
/// credential — so the file/stream cannot leak one by construction (the emitter has no field for it).
///
/// # Errors
/// [`CliError::Usage`] for an unrecognized sink (not `stderr` and not `@<path>`), or
/// [`CliError::Internal`] if the audit file cannot be opened/created.
// The audit sink is a Unix owner-only (0o600) file / stderr stream and the serve path itself is
// Unix-only (StdFs is `cfg(unix)`), so on non-Unix the broker never actually serves and the emitter is
// always the disabled (Null) one. This stub keeps the cross-platform serve-dispatch call site identical
// (the recurring #288/#99 Windows arity/scope footgun: a `cfg(unix)`-only fn called from shared code).
#[cfg(not(unix))]
fn build_audit_emitter(
    _config: &ServeConfig,
) -> Result<ironbus_server::audit::AuditEmitter, CliError> {
    let clock =
        std::sync::Arc::new(SystemClock::new()) as std::sync::Arc<dyn ironbus_core::clock::Clock>;
    Ok(ironbus_server::audit::AuditEmitter::disabled(clock))
}

#[cfg(unix)]
fn build_audit_emitter(
    config: &ServeConfig,
) -> Result<ironbus_server::audit::AuditEmitter, CliError> {
    use ironbus_server::audit::{AuditEmitter, AuditSink};
    let clock =
        std::sync::Arc::new(SystemClock::new()) as std::sync::Arc<dyn ironbus_core::clock::Clock>;
    let Some(sink_ref) = config.audit_log.as_deref() else {
        return Ok(AuditEmitter::disabled(clock));
    };
    let sink = if sink_ref == "stderr" {
        // The diagnostic announcement goes to STDERR (the log stream), not stdout: stdout is the
        // startup-protocol stream a supervisor reads then stops reading, so a write to it can SIGPIPE
        // (the same reason the materialized-config line goes to stderr). Best-effort, ignore errors.
        let _ = writeln!(
            std::io::stderr(),
            "ironbus security audit events -> stderr (auth outcomes, scope denials, config changes; \
             identity names only, never credentials)"
        );
        AuditSink::writer(Box::new(std::io::stderr()))
    } else if let Some(path) = sink_ref.strip_prefix('@') {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        // Create owner-only (0o600) if absent; the audit log is itself owner-only on-box state.
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| {
                CliError::Internal(format!("cannot open --audit-log file `{path}`: {e}"))
            })?;
        // Tighten an EXISTING file to 0o600 too (create+mode only applies on creation).
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).map_err(|e| {
            CliError::Internal(format!(
                "cannot set owner-only permissions on --audit-log file `{path}`: {e}"
            ))
        })?;
        let _ = writeln!(
            std::io::stderr(),
            "ironbus security audit events -> {path} (0600; auth outcomes, scope denials, config \
             changes; identity names only, never credentials)"
        );
        AuditSink::writer(Box::new(file))
    } else {
        return Err(CliError::Usage(format!(
            "--audit-log must be `stderr` or `@<path>` (a file reference), got `{sink_ref}`"
        )));
    };
    Ok(AuditEmitter::new(sink, clock))
}

/// Load the server-side TLS terminator (ADR-0004, #766) from the resolved `--tls-cert` / `--tls-key`
/// paths, mirroring [`load_auth_config`]: it runs the fail-closed `StrictModes` owner-only permission
/// check on the PRIVATE KEY (the cert chain is public; only the key is a secret), reads both PEM
/// files, and builds a rustls `ServerConfig` (TLS 1.3-only, aws-lc-rs). Returns a plaintext
/// [`TlsTermination`](ironbus_server::server::TlsTermination) when no TLS material is configured or on
/// a non-`tls` build. Called by BOTH the config validator (so `--check-only` faithfully catches a bad
/// key or malformed cert) and `cmd_serve` (for the live terminator) — exactly like `load_auth_config`.
///
/// # Errors
/// [`CliError::Usage`] for a group/world-readable or wrong-owner key (`StrictModes`), an unreadable
/// cert/key file, or TLS material rustls rejects (a mismatched or malformed cert/key).
#[cfg(unix)]
fn load_tls_termination(
    transport: &TransportSecurityFlags,
    audit: Option<&ironbus_server::audit::AuditEmitter>,
) -> Result<ironbus_server::server::TlsTermination, CliError> {
    #[cfg(feature = "tls")]
    {
        // wire_bind_decision already refused incomplete material (one of cert/key), so a lone flag
        // never reaches here; treat anything but a complete pair as "no TLS" (plaintext).
        let (Some(cert_path), Some(key_path)) = (&transport.tls_cert, &transport.tls_key) else {
            return Ok(ironbus_server::server::TlsTermination::default());
        };
        // Fail-closed StrictModes owner-only check on the key (audited on the serve path, silent for
        // the validator), before it is read — a group/world-readable key refuses startup.
        strict_mode_check_secret_file_audited(key_path, audit)?;
        let cert_pem = std::fs::read(cert_path).map_err(|e| {
            CliError::Usage(format!(
                "refusing to start: --tls-cert `{cert_path}` could not be read ({e})"
            ))
        })?;
        let key_pem = std::fs::read(key_path).map_err(|e| {
            CliError::Usage(format!(
                "refusing to start: --tls-key `{key_path}` could not be read ({e})"
            ))
        })?;
        // mTLS (ADR-0004 increment 3, #766): with `--tls-client-ca` the server config additionally
        // REQUIRES + verifies a client certificate chained to the client-CA (a verified cert's SAN then
        // maps to an auth identity). Without it, server-authentication-only TLS. The client-CA is a
        // public trust anchor (not a secret), so it is not StrictModes-checked.
        let config = if let Some(client_ca_path) = &transport.tls_client_ca {
            let client_ca_pem = std::fs::read(client_ca_path).map_err(|e| {
                CliError::Usage(format!(
                    "refusing to start: --tls-client-ca `{client_ca_path}` could not be read ({e})"
                ))
            })?;
            ironbus_server::tls::server_config_mtls_from_pem(&cert_pem, &key_pem, &client_ca_pem)
                .map_err(|e| {
                    CliError::Usage(format!(
                        "refusing to start: the TLS/mTLS material is not usable: {e}"
                    ))
                })?
        } else {
            ironbus_server::tls::server_config_from_pem(&cert_pem, &key_pem).map_err(|e| {
                CliError::Usage(format!(
                    "refusing to start: the TLS certificate/key are not usable: {e}"
                ))
            })?
        };
        Ok(ironbus_server::server::TlsTermination::with_config(
            std::sync::Arc::new(config),
        ))
    }
    #[cfg(not(feature = "tls"))]
    {
        // No TLS stack in this build; --tls-* was already refused at parse/bind, so this is plaintext.
        let _ = (transport, audit);
        Ok(ironbus_server::server::TlsTermination::default())
    }
}

/// Loads + validates the auth identity table referenced by `--auth-config` (and `StrictModes`-checks
/// every secret-bearing file the transport config names), returning what the accept loop pins per
/// connection, or `None` when no auth identity is configured (the no-auth loopback-dev broker). All
/// secret-bearing files (the auth-config table, the TLS private key) are `StrictModes`-checked BEFORE
/// any listener opens, so a group/world-readable secret fails closed.
///
/// # Errors
/// [`CliError::Usage`] for a missing/unsafe secret file (`StrictModes`), or for anything in the table
/// that the broker does not understand (a fail-closed reject, never a silent skip).
#[cfg(unix)]
fn load_auth_config(
    transport: &TransportSecurityFlags,
    audit: Option<&ironbus_server::audit::AuditEmitter>,
) -> Result<Option<auth_file::AuthFile>, CliError> {
    // StrictModes-check the TLS private key first if present (the most sensitive on-box material). On
    // the SERVE path `audit` is `Some(_)`, so a permission/owner/missing failure EMITS the
    // `secret_permission_refusal` audit event (#635) before the fail-closed error; the config-validator
    // passes `None` (no emission, pure check).
    if let Some(key) = &transport.tls_key {
        strict_mode_check_secret_file_audited(key, audit)?;
    }
    let Some(path) = &transport.auth_config else {
        // No identity-table file. An mTLS client-CA alone is a configured auth identity, but it maps
        // certificates to scopes via the (flagged) TLS layer; with no table there are no
        // bearer/password identities to load, so the in-memory table is empty here. The bind
        // invariant has already accepted a client-CA as satisfying the precondition.
        return Ok(None);
    };
    // The identity-table file carries credential HASHES, so it is StrictModes-checked fail-closed.
    strict_mode_check_secret_file_audited(path, audit)?;
    let raw = std::fs::read_to_string(path)
        .map_err(|e| CliError::Usage(format!("cannot read --auth-config `{path}`: {e}")))?;
    let file = auth_file::parse(&raw, path).map_err(CliError::Usage)?;
    if !file.config.has_any_identity() {
        return Err(CliError::Usage(format!(
            "--auth-config `{path}` must contain at least one `[[identity]]` table"
        )));
    }
    Ok(Some(file))
}

/// The non-Unix `passwd` stub: the identity-table edit relies on POSIX `0o600` ownership/mode for the
/// fail-closed secret-file guard (docs/SECRETS.md), the same reason `serve` is Unix-only, so this is a
/// clean refusal rather than a half-secure write on a platform without the perm model.
#[cfg(not(unix))]
fn run_passwd(_args: &[String], _out: &mut impl Write) -> Result<(), CliError> {
    Err(CliError::Usage(
        "passwd is only supported on Unix (it relies on POSIX owner-only 0600 file permissions for \
         the credential table); edit the identity table on a Unix host"
            .to_string(),
    ))
}

/// The fatal usage error for a `--tls-*` flag (or `IRONBUS_TLS_*` env var) set in a build where the
/// native TLS 1.3 handshake is NOT yet implemented (#107). Refused so a cert can NEVER create the false
/// impression that the wire is encrypted: there is no allowed crypto provider, so the handshake cannot
/// run and the wire would be plaintext despite the cert. Names the offending flag and points at the
/// honest alternatives (loopback + upstream TLS termination, or the explicit plaintext opt-in).
///
/// NOT cfg-gated: the `--tls-*` flag parser that calls this is platform-agnostic (a Windows user
/// passing `--tls-cert` must get this refusal too), and `cargo test` builds the regular `ironbus`
/// binary with `cfg(test)=false`, so an `any(unix, test)` gate would vanish on a Windows non-test
/// build while its ungated caller remained → E0425. It uses no unix API (pure error string).
fn reserved_tls_flag_refusal(flag: &str) -> CliError {
    // Reached only on a build compiled WITHOUT the `tls` feature (behind `--features tls` every
    // `--tls-*` flag is honored, so `reserved_tls_flag` returns `None` and this is never called). Such
    // a build links no TLS stack, so a cert/CA cannot encrypt the wire or verify a client — accepting
    // one would falsely imply protection that is not delivered (#107, ADR-0004).
    CliError::Usage(format!(
        "{flag} is not honored in this build: it was compiled WITHOUT the `tls` feature, so it links \
         no TLS stack — a cert cannot encrypt the wire and a client-CA cannot verify a client. \
         Accepting one would falsely imply protection that is not delivered. Rebuild with `--features \
         tls` to terminate TLS 1.3 / mTLS in the broker, or bind a loopback address and terminate TLS \
         upstream (mesh / proxy / VPN), or pass --insecure-plaintext-wire to explicitly accept a \
         plaintext wire WITH auth."
    ))
}

/// The refusal of a key by a build that has no use for it (#780).
fn cannot_encrypt() -> CliError {
    CliError::Usage(
        "this build cannot encrypt the messages on the disk or read encrypted ones, because it was made without the feature \
         `encryption`. Take one that was made with it (`cargo build --features encryption`), or leave out \
         `--encryption-key-file` and `--encryption-key-id`."
            .to_string(),
    )
}

/// The file with the key for encryption at rest (#780), and the number of this key, or `None` if nothing is to be encrypted.
///
/// # Errors
/// [`CliError::Usage`] if there is only one of the two settings, if the number is none or 0, or if this build cannot encrypt:
/// a broker that is told to encrypt never starts without it.
fn resolve_encryption_key(
    key_file: Option<String>,
    key_id: Option<String>,
    env: &EnvFn<'_>,
) -> Result<Option<(String, u64)>, CliError> {
    let key_file = resolve_opt_string("--encryption-key-file", key_file, env);
    let key_id = resolve_opt_string("--encryption-key-id", key_id, env);
    if key_file.is_none() && key_id.is_none() {
        return Ok(None);
    }
    if cfg!(not(feature = "encryption")) {
        return Err(cannot_encrypt());
    }
    let (Some(key_file), Some(key_id)) = (key_file, key_id) else {
        return Err(CliError::Usage(
            "encryption at rest needs both `--encryption-key-file` and `--encryption-key-id`"
                .to_string(),
        ));
    };
    match key_id.parse() {
        Ok(number) if number > 0 => Ok(Some((key_file, number))),
        _ => Err(CliError::Usage(format!(
            "`--encryption-key-id` is a number above 0, not {key_id:?}"
        ))),
    }
}

/// Refusal for incomplete TLS material (ADR-0004, #766): `--tls-cert` and `--tls-key` are BOTH
/// required to terminate TLS — a lone half, or a `--tls-client-ca` (mTLS) without the server cert+key,
/// cannot serve TLS. The broker refuses to start rather than fall back to a plaintext bind the
/// operator's `--tls-*` flag implied would be encrypted.
#[cfg(any(unix, test))]
fn tls_incomplete_material_refusal() -> CliError {
    CliError::Usage(
        "incomplete TLS material: server TLS requires BOTH --tls-cert (the certificate chain) AND \
         --tls-key (the private key); mTLS additionally takes --tls-client-ca, but a client-CA without \
         the server cert+key (or a lone cert/key) cannot terminate TLS. The broker refuses to start \
         rather than silently bind plaintext where --tls-* implied encryption. Provide --tls-cert + \
         --tls-key (optionally with --tls-client-ca for mTLS), or none (for a loopback / \
         --insecure-plaintext-wire bind)."
            .to_string(),
    )
}

/// The refusal of a port for clients that other hosts can reach and that nothing encrypts (#629).
#[cfg(any(unix, test))]
fn wire_not_encrypted_refusal(addr: &str) -> CliError {
    let encrypt = if cfg!(feature = "tls") {
        "Set --tls-cert and --tls-key"
    } else {
        "This build has no TLS: use one with the `tls` feature"
    };
    CliError::Usage(format!(
        "refusing to listen on `{addr}` without encryption: other hosts can reach this address. \
         {encrypt}, or listen on a loopback address (the default is 127.0.0.1:7777). If something in \
         front of the broker encrypts the connections (a mesh, a proxy, a VPN), pass \
         --insecure-plaintext-wire."
    ))
}

/// The refusal of a port for clients that other hosts can reach without a login (#629).
#[cfg(any(unix, test))]
fn wire_without_login_refusal(addr: &str) -> CliError {
    let certificates = if cfg!(feature = "tls") {
        ", or --tls-client-ca to let in only clients with a certificate,"
    } else {
        ""
    };
    CliError::Usage(format!(
        "refusing to listen on `{addr}` without a login: other hosts can reach this address, and \
         encryption does not say who may connect. Set --auth-config <file> (`ironbus passwd` creates \
         it){certificates} or listen on a loopback address (the default is 127.0.0.1:7777)."
    ))
}

/// The refusal of a port for links between clusters that lets in too many.
#[cfg(unix)]
fn link_refusal(addr: SocketAddr) -> CliError {
    let reason = if addr.ip().is_loopback() {
        "Clients need a login, and this would be a way around it"
    } else {
        "Other hosts can reach this address"
    };
    CliError::Usage(format!(
        "refusing to start: --federate and --leaf-hub-serve open the port `{addr}`, which has no login and \
         no encryption. Whoever reaches it can read the default stream (--federate) or write to the leaf \
         hub (--leaf-hub-serve). {reason}. Pass --insecure-plaintext-peers to open it all the same, for \
         example in a private network."
    ))
}

/// The setting `--min-free-bytes` as it is shown: `auto` if it depends on the size of the disk.
fn shown_min_free(config: &ServeConfig) -> String {
    match config.min_free_bytes {
        Some(bytes) => bytes.to_string(),
        None => "auto".to_string(),
    }
}

/// Builds the MATERIALIZED-CONFIG line (#87): one structured `key=value` line carrying the active
/// profile, the [`PROFILE_SCHEMA_VERSION`], and EVERY resolved tuning knob, so an operator can see
/// exactly what a broker is running and a profile content change is auditable across an upgrade. It
/// is the EFFECTIVE config after the full profile < env < flag resolution, not the raw flags. Pure
/// and platform-independent (it touches no IO) so a unit test asserts its contents directly and on
/// every platform; `cmd_serve` writes it once at startup. `data_dir` is included but NEVER any
/// secret material (the broker carries none today; the redacting newtype is the #89/#109 residual).
/// `data_dir` is `None` only under `--storage memory` (#443), rendered as the `none` sentinel; the
/// trailing `storage=` field is the #443 machine-checkable echo (ADDITIVE, appended last so every
/// existing field keeps its order and an operator/script reading the historical fields is
/// unaffected): an operator cannot mistake a tmpfs mount for durable storage, nor an ephemeral
/// broker for a durable one.
fn materialized_config_line(config: &ServeConfig, addr: &str, data_dir: Option<&Path>) -> String {
    let policy = config.disk_full_policy.as_str();
    // The durability level (#341, #379) and its loss exposure: an operator reads the active level,
    // whether it is power-loss safe (I2 holds only under `sync`), and the interval triggers straight
    // off the startup log, the same surface the `ironbus_durability_*` gauges expose on `/metrics`.
    let durability_level = config.durability_level.as_str();
    let power_loss_safe = !config.durability_level.waives_i2();
    // The compression codec knob (#12, #387, wired by #430), echoed so an operator reads the
    // active value straight off the startup log. The same resolved knob feeds
    // `EngineConfig::compression`, so this echo matches the bytes on disk: under `lz4` each
    // compressible payload at or over the 64-byte threshold is stored compressed behind the
    // `COMPRESSED` record flag (sub-threshold and incompressible payloads store raw by design).
    let compression = config.compression.as_str();
    // The durable-write io-mode echo (perf/iomode-direct): the REQUESTED knob (`buffered`/`direct`/
    // `auto`), mirroring how `durability_level` echoes the requested level. The concrete strategy it
    // resolved to (and why) is logged separately by `open_disk_engine` at boot. Never a durability
    // signal — every mode keeps the barrier — so it sits next to the mechanism knobs, not the safety
    // ones.
    let io_mode = config.io_mode.as_str();
    let log_level = config.log_level.as_str();
    // The storage backend echo (#443). Memory mode has no data dir, so the `data_dir=` field (kept
    // in place for field-order stability) carries the `none` sentinel there.
    let storage = config.storage.as_str();
    let min_free_bytes = shown_min_free(config);
    format!(
        "materialized-config profile={} profile_schema_version={} addr={addr} \
         data_dir={data_dir} max_connections={} max_segment_bytes={} max_total_bytes={} \
         consumer_credit={} consumer_credit_bytes={} max_in_flight={} max_groups={} \
         max_streams={} max_open_streams={} \
         group_idle_evict_ms={} group_expiry_ms={} checkpoint_interval={} max_deliver={} \
         allow_unlimited_deliver={} disk_full_policy={policy} visibility_timeout_ms={} \
         max_retained_bytes={} max_age_ms={} max_messages={} health_liveness_window_ms={} \
         actor_watchdog_bound_ms={} \
         enable_admin={} ram_ceiling_bytes={} dedup_max_ids={} dedup_max_producers={} \
         max_prepared={} max_prepared_bytes={} txn_timeout_ms={} \
         durability_level={durability_level} \
         power_loss_safe={power_loss_safe} compression={compression} io_mode={io_mode} \
         flush_interval_ms={} \
         flush_max_bytes={} async_loss_ack={} wal_fsync_headroom_bytes={} storage={storage} \
         commit_gather_us={} sync_max_dirty_bytes={} storage_mode={storage_mode} \
         append_shards={append_shards} log_level={log_level} damaged_segments={} \
         min_free_bytes={min_free_bytes}",
        config.profile.name(),
        config.profile_schema_version,
        config.max_connections,
        config.max_segment_bytes,
        config.max_total_bytes,
        config.consumer_credit,
        config.consumer_credit_bytes,
        config.max_in_flight,
        config.max_groups,
        config.max_streams,
        config.max_open_streams,
        config.group_idle_evict_ms,
        config.group_expiry_ms,
        config.checkpoint_interval,
        config.max_deliver,
        config.allow_unlimited_deliver,
        config.visibility_ms,
        config.max_retained_bytes,
        config.max_age_ms,
        config.max_messages,
        config.health_liveness_window_ms,
        config.actor_watchdog_bound_ms,
        config.enable_admin,
        config.ram_ceiling_bytes,
        config.dedup_max_ids,
        config.dedup_max_producers,
        config.max_prepared,
        config.max_prepared_bytes,
        config.txn_timeout_ms,
        config.flush_interval_ms,
        config.flush_max_bytes,
        config.async_loss_ack,
        config.wal_fsync_headroom_bytes,
        config.commit_gather_us,
        config.sync_max_dirty_bytes,
        config.damaged_segments.as_str(),
        data_dir = data_dir.map_or_else(|| "none".to_string(), |d| d.display().to_string()),
        storage_mode = config.storage_mode.as_str(),
        append_shards = config.append_shards,
    )
}

/// A one-line, human-readable description of the WORST-CASE acknowledged loss the active durability
/// level can take on a power cut (#341, #379), for the loud I2-waived startup warning. `sync` returns
/// the zero-loss statement; each relaxed level returns its documented bound (with the `interval`
/// window's configured triggers spelled out). Pure and platform-neutral (it reads only the config),
/// so it is testable on every platform and shared by the warning. The single source of truth for the
/// per-level loss wording, kept in step with `docs/DURABILITY.md` and the engine's
/// `DurabilityLevel::worst_case_loss_description`.
// Used on the Unix serve path (the loud I2-waived warning in `cmd_serve`) and by the
// platform-independent unit tests; gated so a non-Unix non-test build, where `serve` is stubbed out
// and never emits the warning, does not carry it as dead code under `-D warnings` (the recurring
// #288/#99 Windows footgun: a fn read only on cfg(unix) trips the Windows `never used` lint).
#[cfg(any(unix, test))]
fn durability_loss_description(config: &ServeConfig) -> String {
    match config.durability_level {
        DurabilityLevelArg::Sync => {
            "zero (an ack is emitted only after the covering fdatasync; I2 holds)".to_string()
        }
        DurabilityLevelArg::Interval => format!(
            "bounded by the flush window: at most the records acked since the last fdatasync, forced \
             every {} ms or {} unsynced bytes, whichever comes first",
            config.flush_interval_ms, config.flush_max_bytes
        ),
        DurabilityLevelArg::Async => "every record acked since the last fdatasync, with no time or \
             byte ceiling (bounded only by the OS dirty-writeback window); a segment roll or a clean \
             shutdown is the only barrier"
            .to_string(),
        DurabilityLevelArg::None => "every record acked since the last segment roll or clean \
             shutdown (no periodic fsync at all): the largest loss window"
            .to_string(),
    }
}

/// Passes output on as far as anyone takes it, and never fails.
///
/// Whoever starts a broker may stop reading its output at any time, and a notice that nobody reads is
/// no reason for the broker to stop.
#[cfg(unix)]
struct BestEffort<W>(W);

#[cfg(unix)]
impl<W: Write> Write for BestEffort<W> {
    fn write(&mut self, output: &[u8]) -> io::Result<usize> {
        let _ = self.0.write_all(output);
        Ok(output.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let _ = self.0.flush();
        Ok(())
    }
}

/// Whether the broker never deletes a message to make room for others, unless the disk is full.
#[cfg(unix)]
fn keeps_all_messages(config: &ServeConfig) -> bool {
    config.max_retained_bytes == 0
        && config.max_age_ms == 0
        && config.max_messages == 0
        && !config.compact
}

/// Runs a broker with these settings, or a node of a cluster. [`validate_serve_invocation`] has checked them already.
#[cfg(unix)]
#[allow(clippy::too_many_lines)]
// one linear serve-startup orchestration: bind guards, open the engine, install
// the read-only mirror set, spawn the geo / leaf / federation / cross-cluster-serve
// planes, run the broker, then tear each down in order; splitting it would scatter
// a single startup concern across helpers.
fn cmd_serve(
    parsed: &ParsedServe,
    data_dir: Option<&Path>,
    // The security AUDIT emitter (#635), built ONCE in `finish_serve` (so the validator's secret-file
    // refusal and this serve's events share one sequence) and handed in. With no `--audit-log` it is
    // the `Null` (zero-cost) emitter.
    audit: ironbus_server::audit::AuditEmitter,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let (addr, transport) = (parsed.addr.as_str(), &parsed.transport);
    let (geo, leaf, federation) = (&parsed.geo, &parsed.leaf, &parsed.federation);
    let leaf_hub_serve = parsed.leaf_hub_serve.as_deref();
    let cluster = parsed.cluster.as_ref();
    let health_addr = parsed.health_addr.as_deref();
    let out = &mut BestEffort(out);
    let mut config = parsed.config.clone();
    open_files::prepare(&mut config, cluster.is_some());
    let config = &config;
    // Install the structured-tracing subscriber with the JSON log layer (#16, #99) before any broker
    // work, so startup events are structured too. OTLP span export (#352) stays OFF by runtime default
    // and, on this default build, is COMPILED OUT entirely (the `otlp` feature is off), so the only
    // steady-state cost is the JSON log formatting. When `--enable-otlp-export` is set AND the broker
    // was built with the `otlp` feature, the concrete exporter ships spans to `--otlp-endpoint`; when
    // the feature is OFF, setting the flag logs a clear "built without otlp" diagnostic and export
    // stays off (the seam is absent). The returned bounded span queue is the drop-and-count export
    // buffer; with export off it simply stays empty.
    if config.enable_otlp_export && !ironbus_server::obs::otlp_compiled_in() {
        writeln!(
            out,
            "WARN: --enable-otlp-export was set but this broker was built WITHOUT the `otlp` \
             feature; OTLP span export is disabled (rebuild with --features otlp to enable it)"
        )?;
    }
    // Held for the broker's lifetime (the drain thread also holds its own `Arc` clone): the bounded
    // span-export queue the OTLP exporter drains AND the produce/deliver emission sites push onto.
    let span_queue = ironbus_server::obs::init_tracing(&ironbus_server::obs::TracingConfig {
        log_level: config.log_level,
        otlp_export_enabled: config.enable_otlp_export,
        otlp_endpoint: config.otlp_endpoint.clone(),
        sample_ratio: config.otlp_sample_ratio,
        ..ironbus_server::obs::TracingConfig::default()
    });
    // The span-emission sink threaded to the engine so the produce/deliver/ack sites emit into the SAME
    // queue (#770). `None` when export is off (a zero-cost no-op at every emission site); `Some` when on
    // (built once here, installed on the engine handle before any connection clones it).
    let span_sink: Option<ironbus_server::obs::SpanSink> = if config.enable_otlp_export {
        Some(ironbus_server::obs::SpanSink::new(
            std::sync::Arc::clone(&span_queue),
            config.otlp_sample_ratio,
        ))
    } else {
        None
    };

    // SECURE-BIND guard (#95, the #107 bind invariant), FAIL-CLOSED and FIRST: resolve and classify
    // `--health-addr` before ANY broker side effect (no data dir touched, no lock taken, no listener
    // opened), so a non-loopback health bind without the --health-allow-public acknowledgement
    // refuses to start cleanly with no partial state. Loopback binds (and the no-health-addr case)
    // pass through. The resolved addresses are reused below so what binds is exactly what was checked.
    let health_bind: Option<HealthBindDecision> = match health_addr {
        Some(haddr) => Some(health_bind_decision(haddr, config.health_allow_public)?),
        None => None,
    };

    // THE FAIL-CLOSED BIND INVARIANT (#629, V2-M7, docs/TRANSPORT.md section 2), BEFORE any side effect
    // (no data dir touched, no lock, no listener), so there is no window where a port is open that must
    // not be.
    let wire_bind = wire_bind_decision(addr, transport)?;
    // The same for the port for the other nodes of a cluster (#1067) and for the one for links between
    // clusters. What `--insecure-plaintext-peers` permits is warned about below.
    let open_cluster = match cluster {
        Some(cluster) => cluster.check_port(transport)?.then_some(cluster),
        None => None,
    };
    let public_link_addr = link_bind_decision(addr, federation, leaf_hub_serve, transport)?;
    // Load + validate the auth identity table (and StrictModes-check every secret-bearing file) IFF
    // an auth identity is configured. This is the in-memory `AuthConfig` the accept loop pins per
    // connection; `None` is the no-auth (loopback-dev) broker. Done AFTER the bind guard so a
    // misconfigured non-loopback bind fails on the invariant first, and BEFORE any listener so a bad
    // secret file fails closed pre-listen. The audit emitter (built once in `finish_serve`) is threaded
    // in so a refusal here is audited too (a direct caller that skipped the validator still audits it).
    let mut auth = load_auth_config(transport, Some(&audit))?;
    if let Some(file) = auth.as_mut().filter(|_| keeps_all_messages(config)) {
        file.warn_about_full_tenants();
    }
    for warning in auth.iter().flat_map(|file| &file.warnings) {
        let _ = writeln!(std::io::stderr(), "WARN: auth: {warning}");
    }
    let auth = auth.map(|file| file.config);
    // Build the server-side TLS terminator (ADR-0004, #766) from --tls-cert/--tls-key: behind
    // `--features tls` a complete pair loads a rustls TLS 1.3 ServerConfig (the private key
    // StrictModes-checked first), else a zero-cost plaintext terminator. Built HERE (transport in
    // scope) and threaded into the accept loop alongside `auth`. Audited like the other
    // secret loads. wire_bind_decision above already refused incomplete/reserved --tls-* material.
    let tls_termination = load_tls_termination(transport, Some(&audit))?;
    // The pre-auth DoS defenses (#633) are ON for a NON-LOOPBACK bind, encrypted or not, and INERT on
    // loopback (the trust boundary is the host itself: no rate limit, no half-open cap, no lockout). The
    // accept loop enforces them and counts on `ironbus_connections_rejected_total{reason}`.
    let preauth_cfg = wire_bind.is_public.then(|| build_preauth_config(transport));
    // An operator who opens a plaintext wire must be able to see that in the startup log (no secret
    // material, only the on/off shape).
    if let Some(optin) = &wire_bind.transport_plaintext_optin {
        writeln!(
            out,
            "WARNING: --insecure-plaintext-wire: the broker wire on {} is PLAINTEXT; credentials and \
             data are exposed unless TLS is terminated upstream (mesh / proxy / VPN). \
             auth_identity={}, preauth_dos[max_preauth_connections={}, \
             preauth_rate_per_ip={}/s, auth_failure_lockout={}] (ENFORCED: per-IP rate limit, \
             half-open cap, and failed-auth lockout are active on this non-loopback bind)",
            optin.addr,
            transport.has_auth_identity(),
            transport.max_preauth_connections,
            transport.preauth_rate_per_ip,
            transport.auth_failure_lockout,
        )?;
    }
    if let Some(cluster) = open_cluster {
        let who = if transport.cluster_secret_file.is_some() {
            "The nodes only take what is signed with the cluster secret, but whoever can listen in on the way \
             reads all messages."
        } else {
            "Without --cluster-secret-file, whoever reaches this port can also pretend to be one of the nodes, and \
             read and change all messages."
        };
        writeln!(
            out,
            "WARNING: --insecure-plaintext-peers: this node listens for the others on {}, and nothing encrypts what \
             they say to each other. {who} A private network or a VPN has to protect this port.",
            cluster.own_address()
        )?;
    }
    if let Some(link_addr) = public_link_addr {
        writeln!(
            out,
            "WARNING: --insecure-plaintext-peers: the port for links between clusters on {link_addr} has no \
             login and no encryption. Whoever reaches it can read the default stream (--federate) or write \
             to the leaf hub (--leaf-hub-serve). Protect it out of band (a mesh / private network / VPN)."
        )?;
    }

    let setup = running::Setup {
        addr,
        data_dir,
        config,
        config_warnings: &parsed.config_warnings,
        health: health_addr.zip(health_bind),
        auth,
        preauth: preauth_cfg,
        tls: tls_termination,
        audit,
        spans: span_sink,
        reload: parsed.reload.as_ref(),
    };

    // The storage-backend dispatch (#443): a TWO-ARMED STATIC match, each arm monomorphizing the
    // generic [`running::run_broker`] over its concrete filesystem (`StdFs` / `EphemeralFs`). The whole serve
    // stack (engine, append actor, sessions, health) is already generic over `Filesystem`, so the
    // backend is decided ONCE here at startup and there is NO dyn dispatch on the hot path.
    match config.storage {
        StorageArg::Disk => {
            // The DEFAULT durable broker, byte-for-byte the historical behavior (#443: `disk` is
            // unchanged). `finish_serve` already required the data dir for disk mode; the defensive
            // re-check keeps a direct caller from reaching the disk path without one.
            let Some(data_dir) = data_dir else {
                return Err(CliError::Usage(
                    "serve requires `--data-dir <dir>`".to_string(),
                ));
            };
            if let Some(node) = node_dir::node_of(data_dir) {
                // The files of a node are not a data directory of their own.
                if cluster.is_none() || node != data_dir {
                    return Err(CliError::Usage(format!(
                        "cannot use {}: it belongs to a node of a cluster, so only a broker with the settings of this \
                         cluster can use it (--cluster-id and --cluster-peer), with --data-dir {}",
                        data_dir.display(),
                        node.display()
                    )));
                }
            }
            // Data-dir lifecycle then the single-broker lock (#89), BEFORE the engine opens. `prepare`
            // creates the dir (0700) if absent, rejects a non-directory path, and proves it writable; the
            // lock makes a SECOND `serve` on the same data dir fail fast rather than corrupt the log with
            // concurrent writers. The `DirLock` is held in `_dir_lock` for the whole serve lifetime and is
            // released by the OS when it drops on return (and unconditionally on process exit).
            dirlock::prepare_data_dir(data_dir).map_err(|e| map_dir_error(&e))?;
            let _dir_lock = dirlock::DirLock::acquire(data_dir).map_err(|e| map_dir_error(&e))?;
            if let Some(cluster) = cluster {
                let member = running::node::Member {
                    cluster,
                    secret: cluster::load_secret(transport, Some(&setup.audit))?,
                    key_shared_groups: &parsed.key_shared_groups,
                    broadcast_groups: &parsed.broadcast_groups,
                };
                return running::node::run_node(data_dir, &member, &setup, out);
            }
            let mut engine = open_disk_engine(
                data_dir,
                config,
                &parsed.key_shared_groups,
                &parsed.broadcast_groups,
            )?;
            // The READ-ONLY mirror set spans the geo plane (#623, `--mirror`), the edge leaf-spoke plane
            // (#625, `--leaf-mirror`), AND the gateway-federation plane (#626, the peer-originated
            // `--federate` mirrors): a client produce to ANY mirror local is rejected, installed ONCE
            // BEFORE the engine moves into the append actor; empty = byte-for-byte today's path.
            install_mirror_read_only(&mut engine, geo, leaf, federation);
            // The cross-cluster GEO plane (#623): pull loops spawned AFTER the engine moves; nothing
            // spawned with no `--mirror`/`--source` (the byte-identical non-geo guarantee).
            let geo_plane = spawn_geo_plane_if_configured(geo, data_dir, config)?;
            // The EDGE LEAF-SPOKE plane (#625): per-bridge pull (read-side, reusing the geo dialer/applier)
            // + push (write-through) loops; nothing spawned with no `--leaf-hub`.
            let leaf_plane = spawn_leaf_plane_if_configured(leaf, data_dir, config)?;
            // The GATEWAY / SUPERCLUSTER FEDERATION plane (#626): one per-peer-stream pull loop mirroring a
            // peer-originated federated stream (geo dialer/applier REUSED). Nothing spawned with no
            // `--gateway-domain` (the deferred accept-serve side is in `spawn_federation_plane`'s docs).
            let fed_plane = spawn_federation_plane_if_configured(federation, data_dir, config)?;
            // The cross-cluster SERVE-ACCEPT listener (#728/#732/#733/#738 follow-up): bind a listener
            // that ACCEPTS inbound `MirrorPull` connections (served READ-ONLY off the engine read plane,
            // captured HERE before the engine moves into the append actor) AND/OR inbound `LeafPush`
            // connections when `--leaf-hub-serve` configured a leaf-hub receive-stream (#738), applied to
            // the hub's OWN on-disk receive log via the leaf `HubPushReceiver` (its own single writer).
            // Spawned ONLY when a federation own-origin served stream OR a leaf-hub receive-stream is
            // configured; with neither NOTHING binds and the broker is byte-for-byte today's. This closes
            // the deferred SERVE side the #728/#732/#733 PRs flagged (their PULLER side is the planes above).
            let mut cross_cluster_serve = spawn_cross_cluster_serve_if_configured(
                &engine,
                federation,
                leaf_hub_serve,
                data_dir,
                config,
                addr,
            )?;
            let result = running::run_broker(engine, &setup, out);
            // Stop + join the geo (#623), edge leaf-spoke (#625), and gateway-federation (#626) bridge
            // planes on the way out (each `Drop` also signals shutdown, but the explicit stop joins every
            // thread deterministically). geo + federation share `GeoPlaneHandle`, so flatten the two.
            for mut plane in [geo_plane, fed_plane].into_iter().flatten() {
                plane.stop();
            }
            if let Some(mut plane) = leaf_plane {
                plane.stop();
            }
            // Stop + join the cross-cluster serve-accept listener (#728/#732/#733 follow-up): signal
            // shutdown and join the accept thread deterministically (its per-connection readers are
            // detached and exit on the same flag). `Drop` also signals, but the explicit stop joins.
            if let Some(mut serve) = cross_cluster_serve.take() {
                serve.stop();
            }
            result
        }
        StorageArg::Memory => {
            // The OPT-IN ephemeral in-memory broker (#443): the SAME engine and the SAME
            // `EngineConfig` over `EphemeralFs::new()` (#492). NO data dir is prepared and NO exclusive
            // data-dir lock is taken: serve's lock exists to stop two brokers writing one
            // directory, and each memory-mode process owns its own PRIVATE in-memory filesystem,
            // so the lock is meaningless here and there is no path to lock (nothing on the lock
            // path runs, so nothing can panic or misbehave around it). `validate_storage` already
            // enforced the explicit `--ephemeral-loss-ack` consent and the non-zero
            // `--max-total-bytes` RAM bound before any of this runs.
            let engine =
                open_memory_engine(config, &parsed.key_shared_groups, &parsed.broadcast_groups)?;
            running::run_broker(engine, &setup, out)
        }
    }
}

/// The stoppable handle for the cross-cluster GEO pull plane (#623): the shutdown flag every per-origin
/// pull thread polls, plus the join handles. The broker's teardown calls [`stop`](GeoPlaneHandle::stop).
#[cfg(unix)]
struct GeoPlaneHandle {
    shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
    pullers: Vec<std::thread::JoinHandle<()>>,
}

#[cfg(unix)]
impl GeoPlaneHandle {
    /// Signal shutdown and join every per-origin pull thread. Idempotent. Called by the broker's serve
    /// teardown so the geo plane winds down deterministically.
    fn stop(&mut self) {
        self.shutdown
            .store(true, std::sync::atomic::Ordering::Release);
        for h in self.pullers.drain(..) {
            let _ = h.join();
        }
    }
}

#[cfg(unix)]
impl Drop for GeoPlaneHandle {
    fn drop(&mut self) {
        // Best-effort: a caller that forgets `stop` (or a panic on the serve path) still signals the
        // pull threads to wind down rather than leaking them. The deterministic join is `stop`.
        self.shutdown
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

/// Install the COMBINED read-only mirror set (geo `--mirror` locals + leaf `--leaf-mirror` locals +
/// federation peer-originated `--federate` mirror locals) on the disk engine, so a client produce to ANY
/// mirror local is rejected (its only writer is the apply/pull path). The engine's setter REPLACES the set,
/// so the three sources are merged into one call here; with none configured the set is empty and the
/// produce path is byte-for-byte today's broker. (A SELF-originated federated stream is NOT read-only — it
/// is this cluster's own produced stream, served to peers — so only `federation.read_only_streams()` (the
/// peer mirrors) is merged.)
#[cfg(unix)]
fn install_mirror_read_only(
    engine: &mut Engine<StdFs, SystemClock>,
    geo: &GeoConfig,
    leaf: &LeafConfig,
    federation: &FederationConfig,
) {
    let mut read_only = geo.read_only_streams();
    read_only.extend(leaf.read_only_streams());
    read_only.extend(federation.read_only_streams());
    if !read_only.is_empty() {
        engine.set_mirror_read_only_streams(read_only);
    }
}

/// Spawn the cross-cluster GEO plane IFF a `--mirror`/`--source` was configured, else `None` (the
/// byte-identical non-geo path — nothing constructs). A thin gate so `cmd_serve` stays small.
///
/// # Errors
/// Propagates [`spawn_geo_plane`]'s [`CliError::Internal`] (a local geo log / cursor could not be opened).
#[cfg(unix)]
fn spawn_geo_plane_if_configured(
    geo: &GeoConfig,
    data_dir: &Path,
    config: &ServeConfig,
) -> Result<Option<GeoPlaneHandle>, CliError> {
    if geo.is_empty() {
        return Ok(None);
    }
    Ok(Some(spawn_geo_plane(geo, data_dir, config)?))
}

/// Spawn the EDGE LEAF-SPOKE plane IFF a `--leaf-hub` was configured, else `None` (the byte-identical
/// non-leaf path — nothing constructs). A thin gate so `cmd_serve` stays small.
///
/// # Errors
/// Propagates [`spawn_leaf_plane`]'s [`CliError::Internal`] (a local leaf log / cursor could not be
/// opened).
#[cfg(unix)]
fn spawn_leaf_plane_if_configured(
    leaf: &LeafConfig,
    data_dir: &Path,
    config: &ServeConfig,
) -> Result<Option<LeafPlaneHandle>, CliError> {
    if leaf.is_empty() {
        return Ok(None);
    }
    Ok(Some(spawn_leaf_plane(leaf, data_dir, config)?))
}

/// Spawn the GATEWAY / SUPERCLUSTER FEDERATION plane IFF a `--gateway-domain` (with peers/streams) was
/// configured, else `None` (the byte-identical non-federated path — nothing constructs). A thin gate so
/// `cmd_serve` stays small.
///
/// # Errors
/// Propagates [`spawn_federation_plane`]'s [`CliError::Internal`] (a local federation mirror log / cursor
/// could not be opened).
#[cfg(unix)]
fn spawn_federation_plane_if_configured(
    federation: &FederationConfig,
    data_dir: &Path,
    config: &ServeConfig,
) -> Result<Option<GeoPlaneHandle>, CliError> {
    if federation.is_empty() {
        return Ok(None);
    }
    Ok(Some(spawn_federation_plane(federation, data_dir, config)?))
}

/// The fixed port offset of the cross-cluster SERVE-ACCEPT listener from the broker's client wire
/// `--addr` (#728/#732/#733 follow-up): a deterministic address a remote MIRROR / SOURCE / GATEWAY
/// dials to PULL this broker's served streams. An operator points the remote's
/// `--mirror`/`--source`/`--gateway` origin address at `<broker-host>:<port + 2>`.
#[cfg(unix)]
const CROSS_CLUSTER_SERVE_PORT_OFFSET: u16 = 2;

/// Derive THIS broker's cross-cluster serve-accept listen address from its client wire `--addr`: the
/// same resolved host, with the port shifted by [`CROSS_CLUSTER_SERVE_PORT_OFFSET`]. Returns the FIRST
/// resolved socket address (the bind site picks one). A configured client port of `0` (OS-assigned) has
/// no stable derived port, so the cross-cluster serve cannot be hosted on it — surfaced as a usage error
/// so an operator who configured a served stream on an ephemeral `--addr` learns why nothing serves.
///
/// # Errors
/// [`CliError::Usage`] if `--addr` does not resolve, or resolves to an OS-assigned (`:0`) port for which
/// no stable cross-cluster serve port exists.
#[cfg(unix)]
fn cross_cluster_serve_addr(broker_addr: &str) -> Result<std::net::SocketAddr, CliError> {
    let resolved = broker_addr
        .to_socket_addrs()
        .map_err(|e| {
            CliError::Usage(format!(
                "`--addr` value `{broker_addr}` could not be resolved for the cross-cluster serve: {e}"
            ))
        })?
        .next()
        .ok_or_else(|| {
            CliError::Usage(format!(
                "`--addr` value `{broker_addr}` resolved to no address for the cross-cluster serve"
            ))
        })?;
    let port = resolved.port();
    if port == 0 {
        return Err(CliError::Usage(
            "a cross-cluster served stream (`--federate` own-origin) needs a fixed broker `--addr` \
             port; an OS-assigned `:0` port has no stable cross-cluster serve address"
                .to_string(),
        ));
    }
    let mut serve = resolved;
    serve.set_port(port.saturating_add(CROSS_CLUSTER_SERVE_PORT_OFFSET));
    Ok(serve)
}

/// Spawn the cross-cluster SERVE-ACCEPT listener (#728/#732/#733/#738 follow-up) IFF this broker SERVES a
/// cross-cluster stream — i.e. it has a FEDERATION own-origin served stream
/// ([`FederationConfig::served_streams`], the precisely-configured serve side the #733 PR deferred), AND/OR
/// `leaf_hub_serve` named a leaf-hub RECEIVE-STREAM (#738, the leaf-hub enablement). With NEITHER
/// configured this returns `None` and NOTHING binds — the byte-identical off-feature guarantee (the broker
/// is byte-for-byte today's).
///
/// * The MIRRORPULL serve (federation): a remote mirror / source / gateway dials
///   [`cross_cluster_serve_addr`] and sends a `MirrorPull` (wire tag 40); this broker serves the requested
///   committed records READ-ONLY off the engine's `Arc`-shared off-actor read plane via the geo
///   `OriginServer` — the served log is NEVER written (the single append actor stays the sole writer). The
///   `engine` read plane is captured HERE while the engine is still owned (before it moves into the append
///   actor). In this single-stream slice (#693) a
///   `MirrorPull` for any served stream name resolves to the broker's one default-stream read plane.
/// * The LEAFPUSH accept (#738, leaf hub): when `leaf_hub_serve` is `Some`, a leaf dials the SAME listener
///   and sends `LeafPush` frames (wire tag 41); this broker CRC-revalidates each pushed record and APPENDS
///   it to the hub's OWN on-disk receive log under `<data_dir>/leaf-hub/<hex(receive-stream)>/` via the leaf
///   [`HubPushReceiver`]'s single writer (single-writer preserved — a DISTINCT log from the broker's own
///   client stream and from any served read plane). The receiver is held behind a `Mutex` so the
///   per-connection readers serialize their appends through its one writer.
///
/// Both share the one dedicated cross-cluster listener (the [`CrossClusterServeRuntime`] dispatches each
/// frame by its type), so a node may be a federation origin, a leaf hub, or both.
///
/// # Errors
/// [`CliError::Usage`] if the cross-cluster serve address cannot be derived (an unresolved / ephemeral
/// `--addr`), or [`CliError::Internal`] if the engine read plane / the hub receive log cannot be built or
/// the serve listener cannot bind.
#[cfg(unix)]
fn spawn_cross_cluster_serve_if_configured(
    engine: &Engine<StdFs, SystemClock>,
    federation: &FederationConfig,
    leaf_hub_serve: Option<&str>,
    data_dir: &Path,
    config: &ServeConfig,
    broker_addr: &str,
) -> Result<Option<CrossClusterServeRuntime>, CliError> {
    // The CONFIG-DRIVEN gate: a FEDERATION own-origin served stream makes this broker a cross-cluster
    // ORIGIN that must ACCEPT inbound pulls; a `--leaf-hub-serve` receive-stream makes it a leaf HUB that
    // must ACCEPT inbound pushes. With NEITHER, NOTHING binds (byte-identical).
    let serves_federation = !federation.served_streams().is_empty();
    if !serves_federation && leaf_hub_serve.is_none() {
        return Ok(None);
    }

    // The MIRRORPULL half (federation): capture the engine's off-actor read plane NOW, while the engine is
    // still owned here (before it moves into the append actor). Arc-backed + read-only: the OriginServer
    // serves committed bytes through it; the single append actor stays the sole writer. Built ONLY when a
    // federation own-origin stream is served — a pure leaf hub serves no MirrorPull (its serve_plane is None).
    let serve_plane = if serves_federation {
        Some(std::sync::Arc::new(engine.read_plane().map_err(|e| {
            CliError::Internal(format!(
                "cannot build the cross-cluster serve read plane: {e}"
            ))
        })?))
    } else {
        None
    };

    // The LEAFPUSH half (#738, leaf hub): when `--leaf-hub-serve` named a receive-stream, open the hub's OWN
    // on-disk receive log under `<data_dir>/leaf-hub/<hex(stream)>/` and wrap it as a `HubPushReceiver`
    // behind a `Mutex` (the per-connection readers serialize their appends through its one writer — the
    // single-writer invariant across connections). A DISTINCT log from the broker's client stream and from
    // any federation read plane: the hub never writes a served stream's log. `None` for a non-hub broker.
    let hub_receiver = match leaf_hub_serve {
        Some(receive_stream) => {
            let log_config = side_log_config(config)?;
            let dir = data_dir.join("leaf-hub").join(hex_dir_name(receive_stream));
            std::fs::create_dir_all(&dir)
                .map_err(|e| CliError::Internal(format!("mkdir {}: {e}", dir.display())))?;
            let log = ironbus_storage::log::Log::open(
                StdFs::new(dir.clone()),
                SystemClock::new(),
                log_config,
            )
            .map_err(|e| {
                CliError::Internal(format!("open leaf-hub receive log {}: {e}", dir.display()))
            })?;
            Some(std::sync::Arc::new(std::sync::Mutex::new(
                HubPushReceiver::new(log),
            )))
        }
        None => None,
    };

    let serve_addr = cross_cluster_serve_addr(broker_addr)?;
    let serve_config: CrossClusterServeConfig<StdFs, SystemClock> = CrossClusterServeConfig {
        serve_plane,
        hub_receiver,
        max_connections: config.max_connections,
    };
    let runtime = CrossClusterServeRuntime::start(serve_addr, serve_config).map_err(|e| {
        CliError::Internal(format!(
            "cannot bind the cross-cluster serve listener on {serve_addr}: {e}"
        ))
    })?;
    Ok(Some(runtime))
}

/// Construct + spawn the GATEWAY-FEDERATION mirror plane (#626, V2-C7-I4) — one async pull thread per
/// peer-originated federated stream (the streams whose origin domain is a PEER, not this cluster's own).
/// Called ONLY when a federation config is present (the caller checks `federation.is_empty()` first); with
/// no federation config this is never called and the broker is byte-for-byte today's.
///
/// Each peer mirror is a geo mirror of a peer-origin stream, REUSED VERBATIM: a thread owns its OWN local
/// read-only mirror [`Log`](ironbus_storage::log::Log) + a durable [`OriginCursorStore`] under
/// `<data_dir>/federation/<hex(local)>/`, dials the peer gateway (reconnecting + backing off on a drop),
/// and runs the geo [`pull_loop`](ironbus_server::cluster::pull_loop) — pull, CRC-revalidate, apply, advance
/// the durable resume cursor — until shutdown. A peer disconnect/reconnect resumes from the cursor with no
/// gap/dup; a DOWN peer's thread backs off and retries WITHOUT blocking any other peer's thread or local
/// traffic (the resilience guarantee).
///
/// The SERVE side (this cluster serving its OWN self-originated federated streams to peers, via the geo
/// [`OriginServer`]) is the deferred broker-accept wiring — proven in the federation integration tests,
/// exactly as the geo/leaf accept loops are. The reused [`GeoPlaneHandle`] carries the per-peer pull
/// threads (the connector side this plane spawns here).
///
/// # Errors
/// [`CliError::Internal`] if a local federation mirror log / cursor store cannot be opened (the only
/// synchronous failure; a dial failure is handled by the pull thread's reconnect/backoff, never a serve
/// failure).
#[cfg(unix)]
fn spawn_federation_plane(
    federation: &FederationConfig,
    data_dir: &Path,
    config: &ServeConfig,
) -> Result<GeoPlaneHandle, CliError> {
    let log_config = side_log_config(config)?;
    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut pullers = Vec::new();

    // Only the PEER-originated streams are mirrored (the connector side). A SELF-originated stream is
    // SERVED (the deferred accept side), never mirrored here — the loop-safety core: a gateway never
    // mirrors its own origin.
    for mirrored in federation.mirrored_streams() {
        let handle = spawn_federation_mirror_puller(&mirrored, data_dir, log_config, &shutdown)?;
        pullers.push(handle);
    }

    Ok(GeoPlaneHandle { shutdown, pullers })
}

/// Spawn ONE federation peer-mirror pull thread (#626): open the local read-only mirror log + durable
/// cursor under `<data_dir>/federation/<hex(local)>/`, then run the geo per-origin puller (dial the peer
/// gateway, pull, CRC-revalidate, apply, advance the cursor, reconnect on a drop) until shutdown. A
/// federation mirror IS a geo mirror of a peer origin, so [`run_geo_puller`] is REUSED VERBATIM — no new
/// connector code, no new wire frame.
///
/// # Errors
/// [`CliError::Internal`] if the local mirror log / cursor store cannot be opened, or the thread cannot
/// spawn.
#[cfg(unix)]
fn spawn_federation_mirror_puller(
    mirrored: &ironbus_server::cluster::MirroredStream,
    data_dir: &Path,
    log_config: LogConfig,
    shutdown: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<std::thread::JoinHandle<()>, CliError> {
    let dir = data_dir
        .join("federation")
        .join(hex_dir_name(&mirrored.local_stream));
    std::fs::create_dir_all(&dir)
        .map_err(|e| CliError::Internal(format!("mkdir {}: {e}", dir.display())))?;
    let log =
        ironbus_storage::log::Log::open(StdFs::new(dir.clone()), SystemClock::new(), log_config)
            .map_err(|e| {
                CliError::Internal(format!("open federation mirror log {}: {e}", dir.display()))
            })?;
    let cursors = OriginCursorStore::open(&StdFs::new(dir.clone())).map_err(|e| {
        CliError::Internal(format!(
            "open federation mirror cursor {}: {e}",
            dir.display()
        ))
    })?;
    // A federation mirror has exactly ONE origin, so the #799 next_offset reconciliation is safe.
    let applier = std::sync::Arc::new(std::sync::Mutex::new(MirrorApplier::new(
        log, cursors, true,
    )));
    let origin = mirrored.origin.clone();
    let key = origin.cursor_key();
    let local = mirrored.local_stream.clone();
    let shutdown_t = std::sync::Arc::clone(shutdown);
    std::thread::Builder::new()
        .name(format!("ib-fed-mirror-{local}"))
        .spawn(move || {
            run_geo_puller(&applier, &origin, &key, &shutdown_t);
        })
        .map_err(|e| CliError::Internal(format!("spawn federation mirror: {e}")))
}

/// Construct + spawn the cross-cluster GEO pull plane (#623, V2-C7-I1) — one async pull thread per
/// configured `(local_stream, origin)`. Called ONLY when a `--mirror`/`--source` was configured (the
/// caller checks `geo.is_empty()` first); with no geo config this is never called and the broker is
/// byte-for-byte today's.
///
/// Each pull thread owns its OWN local on-disk [`Log`](ironbus_storage::log::Log) + a durable
/// [`OriginCursorStore`] under `<data_dir>/geo/<hex(local_stream)>/`, so the geo applier is the local
/// stream's SOLE writer (single-writer preserved; the engine's append actor never touches this log). It
/// dials the origin (reconnecting + backing off on a drop), and on a live link runs the
/// [`pull_loop`](ironbus_server::cluster::pull_loop) — pull → CRC-revalidate → apply → durably advance
/// the resume cursor — until shutdown. An idle origin BLOCKS / BACKS OFF (the #726 ~0-idle-CPU
/// discipline). A SOURCE's N origins each get their OWN thread + cursor (independent fan-in); a MIRROR's
/// one origin gets one. All origins of one local stream apply into the SAME local log (the fan-in
/// interleaving), guarded by a shared mutex so the single-writer invariant holds across the threads.
///
/// # Errors
/// [`CliError::Internal`] if a local geo log / cursor store cannot be opened (the only synchronous
/// failure; a dial failure is handled by the pull thread's reconnect/backoff, never a serve failure).
#[cfg(unix)]
fn spawn_geo_plane(
    geo: &GeoConfig,
    data_dir: &Path,
    config: &ServeConfig,
) -> Result<GeoPlaneHandle, CliError> {
    let log_config = side_log_config(config)?;
    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut pullers = Vec::new();

    for stream in &geo.streams {
        // One local on-disk log + durable cursor per local stream, under `<data_dir>/geo/<hex(name)>/`
        // (the same hex-name layout the StreamSet uses, so a stream name with odd bytes is path-safe).
        let dir = data_dir
            .join("geo")
            .join(hex_dir_name(&stream.local_stream));
        std::fs::create_dir_all(&dir)
            .map_err(|e| CliError::Internal(format!("mkdir {}: {e}", dir.display())))?;
        let log = ironbus_storage::log::Log::open(
            StdFs::new(dir.clone()),
            SystemClock::new(),
            log_config,
        )
        .map_err(|e| CliError::Internal(format!("open geo log {}: {e}", dir.display())))?;
        let cursors = OriginCursorStore::open(&StdFs::new(dir.clone()))
            .map_err(|e| CliError::Internal(format!("open geo cursor {}: {e}", dir.display())))?;
        // The applier is shared across this stream's origins (a source fans N origins into ONE log), so
        // the single-writer invariant holds across the per-origin threads via the mutex. It is
        // single-origin (the #799 next_offset reconciliation is safe) iff this stream has exactly one
        // origin (a MIRROR, or a single-origin SOURCE); a multi-origin fan-in is not.
        let single_origin = stream.mode.origins().len() == 1;
        let applier = std::sync::Arc::new(std::sync::Mutex::new(MirrorApplier::new(
            log,
            cursors,
            single_origin,
        )));

        for origin in stream.mode.origins() {
            let applier = std::sync::Arc::clone(&applier);
            let shutdown = std::sync::Arc::clone(&shutdown);
            let key = origin.cursor_key();
            let local = stream.local_stream.clone();
            let handle = std::thread::Builder::new()
                .name(format!("ib-geo-pull-{local}"))
                .spawn(move || {
                    run_geo_puller(&applier, &origin, &key, &shutdown);
                })
                .map_err(|e| CliError::Internal(format!("spawn geo puller: {e}")))?;
            pullers.push(handle);
        }
    }

    Ok(GeoPlaneHandle { shutdown, pullers })
}

/// One per-origin GEO pull thread (#623): dial the origin, run the pull loop until the link breaks, then
/// reconnect + back off — until shutdown. The applier is shared (a source's origins fan into one log), so
/// each pull takes the mutex only to build the request + apply the response (never across a socket
/// read/write).
#[cfg(unix)]
fn run_geo_puller(
    applier: &std::sync::Mutex<MirrorApplier<StdFs, SystemClock>>,
    origin: &GeoOrigin,
    origin_key: &str,
    shutdown: &std::sync::atomic::AtomicBool,
) {
    use std::sync::atomic::Ordering;

    let addr: std::net::SocketAddr = match origin.addr.parse() {
        Ok(a) => a,
        Err(e) => {
            tracing::error!(origin = origin.addr, error = %e, "geo: bad origin address; not pulling this origin");
            return;
        }
    };
    while !shutdown.load(Ordering::Acquire) {
        if let Ok(stream) = std::net::TcpStream::connect_timeout(&addr, GEO_POLL) {
            let _ = stream.set_read_timeout(Some(GEO_POLL));
            let _ = stream.set_write_timeout(Some(GEO_POLL));
            // Disable Nagle on the outbound geo pull link (#1028): each pull round is a small request
            // frame the origin's response waits on, and geo links cross REAL networks (the exact case
            // Nagle + delayed-ACK penalizes). Best-effort — latency-only, never drops the link.
            let _ = stream.set_nodelay(true);
            let mut link = GeoLink::new(stream);
            // The pull loop owns the read/apply cadence; it reads the cursor + applies under the mutex
            // (off the socket IO), so the applier is never borrowed across a wire op.
            ironbus_server::cluster::pull_loop(
                &mut link,
                origin_key,
                &origin.stream,
                shutdown,
                || applier.lock().map_or(0, |a| a.cursor(origin_key)),
                |resp| {
                    let mut a = applier
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    a.apply_pull_response(origin_key, resp)
                },
            );
        } else {
            // Origin not reachable yet: back off and retry (interruptible by shutdown).
            let mut left = GEO_POLL;
            let slice = std::time::Duration::from_millis(20);
            while left > std::time::Duration::ZERO && !shutdown.load(Ordering::Acquire) {
                let this = slice.min(left);
                std::thread::sleep(this);
                left = left.checked_sub(this).unwrap_or(std::time::Duration::ZERO);
            }
        }
    }
}

/// The configuration of the logs that a broker has besides its own: the local copies of remote streams,
/// and what a leaf hub receives.
#[cfg(unix)]
fn side_log_config(config: &ServeConfig) -> Result<LogConfig, CliError> {
    let log_config = LogConfig::new(config.max_segment_bytes)
        .map_err(|e| CliError::Internal(format!("log config: {e}")))?;
    Ok(log_config
        .with_max_total_bytes(config.max_total_bytes)
        .with_min_free_bytes(config.min_free_bytes)
        .with_damaged_segments(config.damaged_segments))
}

/// The hex directory name for a geo local stream, matching the `StreamSet`'s `streams/<hex(name)>/`
/// layout so any byte in a stream name is filesystem-safe.
#[cfg(unix)]
fn hex_dir_name(name: &str) -> String {
    let mut s = String::with_capacity(name.len() * 2);
    for b in name.as_bytes() {
        s.push(char::from_digit(u32::from(b >> 4), 16).unwrap_or('0'));
        s.push(char::from_digit(u32::from(b & 0xf), 16).unwrap_or('0'));
    }
    s
}

/// The running EDGE LEAF-SPOKE plane (#625): the shared shutdown flag every leaf bridge thread polls, plus
/// the join handles. The broker's teardown calls [`stop`](LeafPlaneHandle::stop). A leaf is NOT a Raft
/// voter — this plane is purely outbound bridges, entirely separate from the metadata cluster.
#[cfg(unix)]
struct LeafPlaneHandle {
    shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
    workers: Vec<std::thread::JoinHandle<()>>,
}

#[cfg(unix)]
impl LeafPlaneHandle {
    /// Signal shutdown and join every leaf bridge thread (read-side pull + write-through push).
    /// Idempotent. Called by the broker's serve teardown so the leaf plane winds down deterministically.
    fn stop(&mut self) {
        self.shutdown
            .store(true, std::sync::atomic::Ordering::Release);
        for h in self.workers.drain(..) {
            let _ = h.join();
        }
    }
}

#[cfg(unix)]
impl Drop for LeafPlaneHandle {
    fn drop(&mut self) {
        // Best-effort: a caller that forgets `stop` (or a panic on the serve path) still signals the
        // bridge threads to wind down rather than leaking them. The deterministic join is `stop`.
        self.shutdown
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

/// Construct + spawn the EDGE LEAF-SPOKE plane (#625, V2-C7-I3) — one read-side PULL thread per
/// `--leaf-mirror` bridge and one write-through PUSH thread per `--leaf-forward` bridge. Called ONLY when
/// a `--leaf-hub` was configured (the caller checks `leaf.is_empty()` first); with no leaf config this is
/// never called and the broker is byte-for-byte today's.
///
/// Each thread DIALS the hub (the hub never dials the leaf), reconnecting + backing off on a drop.
///
/// A read-side (`--leaf-mirror`) thread owns a local on-disk mirror [`Log`](ironbus_storage::log::Log) +
/// a durable [`OriginCursorStore`] under `<data_dir>/leaf/mirror/<hex(local)>/`, and runs the geo
/// [`pull_loop`](ironbus_server::cluster::pull_loop) (pull, CRC-revalidate, apply, advance cursor) — the
/// read bridge IS a geo mirror of the hub stream, reused verbatim.
///
/// A write-through (`--leaf-forward`) thread reads the leaf's OWN local FORWARD stream's log (under
/// `<data_dir>/leaf/forward/<hex(local)>/`) and runs [`push_loop`](ironbus_server::cluster::push_loop)
/// (build-push from the durable push cursor, send, ack, advance push cursor). De-duplicated by the push
/// cursor so a record crosses the link once.
///
/// # Errors
/// [`CliError::Internal`] if a local leaf log / cursor store cannot be opened (the only synchronous
/// failure; a dial failure is handled by the bridge thread's reconnect/backoff, never a serve failure).
#[cfg(unix)]
fn spawn_leaf_plane(
    leaf: &LeafConfig,
    data_dir: &Path,
    config: &ServeConfig,
) -> Result<LeafPlaneHandle, CliError> {
    let log_config = side_log_config(config)?;
    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut workers = Vec::new();

    for bridge in &leaf.bridges {
        // READ-SIDE (DOWN): a leaf mirror of the hub stream. Reuse the geo applier + dialer verbatim.
        if let Some(local) = &bridge.mirror_local_stream {
            let dir = data_dir
                .join("leaf")
                .join("mirror")
                .join(hex_dir_name(local));
            std::fs::create_dir_all(&dir)
                .map_err(|e| CliError::Internal(format!("mkdir {}: {e}", dir.display())))?;
            let log = ironbus_storage::log::Log::open(
                StdFs::new(dir.clone()),
                SystemClock::new(),
                log_config,
            )
            .map_err(|e| {
                CliError::Internal(format!("open leaf mirror log {}: {e}", dir.display()))
            })?;
            let cursors = OriginCursorStore::open(&StdFs::new(dir.clone())).map_err(|e| {
                CliError::Internal(format!("open leaf mirror cursor {}: {e}", dir.display()))
            })?;
            // The hub is the leaf's ONE origin, so the #799 next_offset reconciliation is safe.
            let applier = std::sync::Arc::new(std::sync::Mutex::new(MirrorApplier::new(
                log, cursors, true,
            )));
            // The hub is the leaf's ONE origin (the read bridge IS a geo mirror); dial it outbound.
            let origin = GeoOrigin {
                addr: leaf.hub_addr.clone(),
                stream: bridge.hub_stream.clone(),
            };
            let key = origin.cursor_key();
            let shutdown_t = std::sync::Arc::clone(&shutdown);
            let local_name = local.clone();
            let handle = std::thread::Builder::new()
                .name(format!("ib-leaf-mirror-{local_name}"))
                .spawn(move || {
                    // Reuse the geo per-origin puller exactly: dial the hub, pull, apply, advance cursor,
                    // reconnect on a drop. A leaf's read bridge is operationally a geo mirror.
                    run_geo_puller(&applier, &origin, &key, &shutdown_t);
                })
                .map_err(|e| CliError::Internal(format!("spawn leaf mirror: {e}")))?;
            workers.push(handle);
        }
        // WRITE-THROUGH (UP): forward the leaf's local stream up to the hub stream.
        if let Some(local) = &bridge.forward_local_stream {
            let dir = data_dir
                .join("leaf")
                .join("forward")
                .join(hex_dir_name(local));
            std::fs::create_dir_all(&dir)
                .map_err(|e| CliError::Internal(format!("mkdir {}: {e}", dir.display())))?;
            // The leaf's LOCAL forward log: the leaf produces into it locally; the push thread reads its
            // sealed bytes and forwards them. (In this PR the forward stream is its OWN on-disk log under
            // the leaf data dir; threading a forward off the engine's primary default stream is the
            // FLAGGED follow-on — see the PR notes.)
            let log = ironbus_storage::log::Log::open(
                StdFs::new(dir.clone()),
                SystemClock::new(),
                log_config,
            )
            .map_err(|e| {
                CliError::Internal(format!("open leaf forward log {}: {e}", dir.display()))
            })?;
            let cursor = LeafPushCursor::open(&StdFs::new(dir.clone())).map_err(|e| {
                CliError::Internal(format!("open leaf push cursor {}: {e}", dir.display()))
            })?;
            let shared = std::sync::Arc::new(std::sync::Mutex::new((log, cursor)));
            let hub_addr = leaf.hub_addr.clone();
            let hub_stream = bridge.hub_stream.clone();
            // The durable push-cursor key is the `<hub_addr>/<hub_stream>` identity (stable across restart).
            let key = format!("{hub_addr}/{hub_stream}");
            let shutdown_t = std::sync::Arc::clone(&shutdown);
            let local_name = local.clone();
            let handle = std::thread::Builder::new()
                .name(format!("ib-leaf-forward-{local_name}"))
                .spawn(move || {
                    run_leaf_forwarder(&shared, &hub_addr, &hub_stream, &key, &shutdown_t);
                })
                .map_err(|e| CliError::Internal(format!("spawn leaf forward: {e}")))?;
            workers.push(handle);
        }
    }

    Ok(LeafPlaneHandle { shutdown, workers })
}

/// One per-bridge WRITE-THROUGH thread (#625): dial the hub OUTBOUND, run the push loop until the link
/// breaks, then reconnect + back off — until shutdown. The (log, cursor) pair is shared behind a mutex so
/// each push takes the lock only to read the leaf log's bytes + build the request + advance the cursor
/// (never across a socket read/write).
#[cfg(unix)]
fn run_leaf_forwarder(
    shared: &std::sync::Mutex<(
        ironbus_storage::log::Log<StdFs, SystemClock>,
        LeafPushCursor<StdFs>,
    )>,
    hub_addr: &str,
    hub_stream: &str,
    push_key: &str,
    shutdown: &std::sync::atomic::AtomicBool,
) {
    use std::sync::atomic::Ordering;

    let addr: std::net::SocketAddr = match hub_addr.parse() {
        Ok(a) => a,
        Err(e) => {
            tracing::error!(hub = hub_addr, error = %e, "leaf: bad hub address; not forwarding this bridge");
            return;
        }
    };
    while !shutdown.load(Ordering::Acquire) {
        if let Ok(stream) = std::net::TcpStream::connect_timeout(&addr, LEAF_PUSH_POLL) {
            let _ = stream.set_read_timeout(Some(LEAF_PUSH_POLL));
            let _ = stream.set_write_timeout(Some(LEAF_PUSH_POLL));
            // Disable Nagle on the outbound leaf push link (#1028): each push round is a request the
            // hub's ack gates, and leaf-to-hub links cross REAL networks (the exact case Nagle +
            // delayed-ACK penalizes). Best-effort — latency-only, never drops the link.
            let _ = stream.set_nodelay(true);
            let mut link = LeafLink::new(stream);
            push_loop(
                &mut link,
                shutdown,
                || {
                    // Build the next push under the lock: read the leaf's sealed local bytes from the push
                    // cursor (off the socket IO). The forwarder reads the leaf's OWN log — never a mirror's
                    // log — so a mirrored-down record is never forwarded back up (loop-free by construction).
                    let guard = shared
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    let (log, cursor) = &*guard;
                    let plane = log.read_plane().map_err(|e| {
                        ironbus_server::cluster::LeafError::Cursor {
                            what: format!("leaf forward read plane: {e}"),
                        }
                    })?;
                    let fwd = LeafForwarder::new(&plane);
                    fwd.next_push(hub_stream, cursor.cursor(push_key))
                },
                |acked| {
                    let mut guard = shared
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.1.commit(push_key, acked)
                },
            );
        } else {
            // Hub not reachable yet: back off and retry (interruptible by shutdown).
            let mut left = LEAF_PUSH_POLL;
            let slice = std::time::Duration::from_millis(20);
            while left > std::time::Duration::ZERO && !shutdown.load(Ordering::Acquire) {
                let this = slice.min(left);
                std::thread::sleep(this);
                left = left.checked_sub(this).unwrap_or(std::time::Duration::ZERO);
            }
        }
    }
}

#[cfg(not(unix))]
#[allow(clippy::needless_pass_by_value)]
fn cmd_serve(
    _parsed: &ParsedServe,
    _data_dir: Option<&Path>,
    _audit: ironbus_server::audit::AuditEmitter,
    _out: &mut impl Write,
) -> Result<(), CliError> {
    Err(CliError::Internal(
        "ironbus serve requires a Unix host in v1: on-disk storage is Unix-only".to_string(),
    ))
}

/// Opens (creating the directory if absent) the on-disk broker engine rooted at `data_dir`.
/// `key_shared_groups` (#64) are declared server-side: each is put into `key_shared` ordering when
/// a consumer first subscribes; an empty slice leaves every group plain competing (the default).
/// `broadcast_groups` (#288) are marked BROADCAST at open (a group-of-one that sees every record in
/// order), so each accepts the cumulative-ack verb; an empty slice leaves every group competing.
/// The engine construction itself is the fs-generic [`open_engine_with`] (#443), so the `disk` and
/// `memory` backends build the IDENTICAL `EngineConfig`; this wrapper adds only the disk concerns
/// (create the directory, root a `StdFs` at it).
#[cfg(unix)]
fn open_disk_engine(
    data_dir: &Path,
    config: &ServeConfig,
    key_shared_groups: &[String],
    broadcast_groups: &[String],
) -> Result<Engine<StdFs, SystemClock>, CliError> {
    std::fs::create_dir_all(data_dir)
        .map_err(|e| CliError::Internal(format!("cannot create {}: {e}", data_dir.display())))?;
    // Resolve the requested io-mode NOW that the data dir exists (the substrate probe needs it), ONCE
    // — the mode is COLD (open fds carry it; a change needs a restart). The resolver fails closed:
    // `direct`/`auto` degrade to buffered on any non-Linux / uncertain / local-volatile substrate,
    // and even a forced `direct` KEEPS the durability barrier, so this can never weaken durability.
    let resolution = ironbus_storage::substrate::resolve_for_dir(config.io_mode, data_dir);
    // Log the decision on stderr (the log stream, where the materialized-config line goes). Buffered
    // (the default) resolves with NO notes, so a zero-config broker and every test stay silent; only
    // an explicit `direct`/`auto` prints its INFO/WARN. `let _`: a broken stderr never kills serve.
    for note in &resolution.notes {
        let prefix = if note.warn {
            "WARN: io-mode: "
        } else {
            "io-mode: "
        };
        let _ = writeln!(std::io::stderr(), "{prefix}{}", note.message);
    }
    let fs = StdFs::with_io_mode(data_dir.to_path_buf(), resolution.mode);
    let place = format!("at {}", data_dir.display());
    let engine = open_engine_with(fs, config, key_shared_groups, broadcast_groups, &place);
    Ok(engine?)
}

/// Opens the OPT-IN ephemeral in-memory broker engine (#443): the SAME engine and, via the shared
/// [`open_engine_with`], the SAME `EngineConfig` the disk path builds, over a fresh
/// [`EphemeralFs::new()`]. No file is created and no fsync is issued; the stored format,
/// CRC-over-stored-bytes, retention, compression (#430), and the produce gate (#438) all hold
/// identically. The loss contract is enforced upstream by `validate_storage`:
/// this is only reachable with `--ephemeral-loss-ack` and a non-zero `--max-total-bytes`.
///
/// All streams share the memory ([`MemoryStore`]). What would only be needed after a restart is not stored.
///
/// The backend is [`EphemeralFs`], NOT the simulation's `InMemoryFs` (#492): an ephemeral broker
/// models no power loss, so the `durable` second copy `InMemoryFs`/`InMemoryFile` keep solely for
/// the crash-recovery simulation is pure waste here — it doubled RSS to ~2x the `--max-total-bytes`
/// cap (the production memory blowup) and made every `sync_*` clone the whole file/map. `EphemeralFs`
/// holds a single image, so RSS is ~1x the cap and `sync_*` is O(1). The crash-recovery simulation
/// keeps using `InMemoryFs` (which still carries the durable copy `simulate_power_loss` reverts to).
#[cfg(unix)]
fn open_memory_engine(
    config: &ServeConfig,
    key_shared_groups: &[String],
    broadcast_groups: &[String],
) -> Result<Engine<EphemeralFs, SystemClock>, CliError> {
    // Without a limit there is nothing to share.
    let store = MemoryStore::of(config);
    let (fs, min_free_bytes) = match store.messages {
        0 => (EphemeralFs::new(), None),
        _ => (EphemeralFs::with_size(store.total()), Some(store.kept())),
    };
    let config = ServeConfig {
        min_free_bytes,
        ..config.clone()
    };
    let place = "in memory";
    let engine = open_engine_with(fs, &config, key_shared_groups, broadcast_groups, place);
    Ok(engine?)
}

/// Reads a key for encryption at rest (#780).
///
/// # Errors
/// [`CliError::Usage`] if others have access to the file, or if there is no key in it.
#[cfg(all(unix, feature = "encryption"))]
fn read_encryption_key(
    path: &str,
    audit: Option<&ironbus_server::audit::AuditEmitter>,
) -> Result<ironbus_storage::crypto::AeadKey, CliError> {
    strict_mode_check_secret_file_audited(path, audit)?;
    ironbus_storage::crypto::load_key_file(Path::new(path))
        .map_err(|e| CliError::Usage(format!("cannot use the key in `{path}`: {e}")))
}

/// Loads the key for encryption at rest (#780), if there is one.
///
/// # Errors
/// As [`read_encryption_key`].
#[cfg(unix)]
fn load_encryption_key(
    config: &ServeConfig,
    audit: Option<&ironbus_server::audit::AuditEmitter>,
) -> Result<AtRestCrypto, CliError> {
    #[cfg(feature = "encryption")]
    if let Some((path, key_id)) = &config.encryption_key {
        let key = read_encryption_key(path, audit)?;
        return Ok(AtRestCrypto::with_key(*key_id, key));
    }
    let _ = (config, audit);
    Ok(AtRestCrypto::default())
}

/// Rebuilds the validated dead-letter EXCHANGE (#551/#710) from the resolved target list, or
/// `None` when the list is empty (no exchange: the fixed `dlq/` sink, byte-identical). The list
/// was already validated at parse by the SAME constructor, so a failure here is an internal
/// invariant break — surfaced as a typed error, never a panic.
#[cfg(unix)]
fn dead_letter_exchange_config(
    config: &ServeConfig,
) -> Result<Option<ironbus_storage::dlq::DeadLetterExchange>, CliError> {
    if config.dead_letter_exchange.is_empty() {
        return Ok(None);
    }
    ironbus_storage::dlq::DeadLetterExchange::new(config.dead_letter_exchange.clone())
        .map(Some)
        .map_err(|e| CliError::Internal(format!("dead-letter exchange: {e}")))
}

/// Why the files of a broker cannot be opened.
#[cfg(unix)]
#[derive(Debug)]
struct OpenError {
    error: CliError,
    /// Whether something in them is damaged.
    is_damage: bool,
}

#[cfg(unix)]
impl From<CliError> for OpenError {
    fn from(error: CliError) -> OpenError {
        let is_damage = false;
        OpenError { error, is_damage }
    }
}

#[cfg(unix)]
impl From<OpenError> for CliError {
    fn from(error: OpenError) -> CliError {
        error.error
    }
}

/// What to do about damage that keeps the broker from starting. If the files must be whole, this is a broker of a cluster, and others
/// have the same ones.
#[cfg(unix)]
fn damage_advice(
    error: &ironbus_server::engine::EngineError,
    setting: DamagedSegments,
    must_be_whole: bool,
) -> &'static str {
    use ironbus_server::engine::EngineError;

    if must_be_whole && error.is_damage() {
        return "; the other brokers of the cluster most likely have good files. To get them here, too, stop this broker, and \
                start it with an empty data directory and --cluster-join";
    }
    let EngineError::Storage(error) = error else {
        return "";
    };
    match (error, setting) {
        (StorageError::Damaged(_), DamagedSegments::Refuse) => {
            "; no segment was changed. Restore this one from a backup, or start once with \
             `--damaged-segments accept` to give these records up and keep all others"
        }
        (StorageError::BlankLog, DamagedSegments::Refuse) => {
            "; it was not changed. If this log was never used, start once with \
             `--damaged-segments accept` to begin it anew. Otherwise restore it from a backup"
        }
        (StorageError::Damaged(_) | StorageError::BlankLog, DamagedSegments::Accept) => {
            "; `--damaged-segments accept` does not apply to this log, because it needs every \
             record. Restore the segment from a backup"
        }
        _ => "",
    }
}

/// Builds the broker engine over ANY [`Filesystem`] (#443): the ONE place the resolved
/// [`ServeConfig`] becomes an `EngineConfig`, shared by [`open_disk_engine`] and
/// [`open_memory_engine`] so the two storage backends can never drift apart in engine behavior
/// (same caps, same retention, same durability mapping, same compression). `context` names the
/// store in an open error (e.g. `at /var/lib/ironbus`, `in memory`).
#[cfg(unix)]
#[allow(clippy::too_many_lines)] // one cohesive EngineConfig build + the at-rest open branch
fn open_engine_with<F: Filesystem + Clone>(
    fs: F,
    config: &ServeConfig,
    key_shared_groups: &[String],
    broadcast_groups: &[String],
    context: &str,
) -> Result<Engine<F, SystemClock>, OpenError> {
    // An explicit --backoff-ms wins; an empty schedule (the flag was not passed) uses the built-in
    // default. Each stage is milliseconds on the wire, nanoseconds in the engine; saturate rather
    // than overflow on an absurd value.
    let backoff_nanos: Vec<u64> = if config.backoff_ms.is_empty() {
        DEFAULT_NACK_BACKOFF_NANOS.to_vec()
    } else {
        config
            .backoff_ms
            .iter()
            .map(|ms| ms.saturating_mul(1_000_000))
            .collect()
    };
    let delivery = DeliveryConfig::new(
        config.max_deliver,
        config.allow_unlimited_deliver,
        backoff_nanos,
    )
    .map_err(|e| CliError::Internal(format!("delivery config: {e:?}")))?;
    let visibility_ms = config.visibility_ms;
    let engine_config = EngineConfig {
        // The named-stream STORAGE MODE (#597): `--storage-mode` selects per-stream logs (the
        // default, byte-for-byte) or the shared-WAL density fallback. Restart-only; the engine
        // fail-closed refuses a data dir laid out by the other mode.
        storage_mode: config.storage_mode.to_engine(),
        // Both caps are honored: `new` validates and sets the segment cap, the builder
        // layers on the durable-log total byte cap (the drop-new shed; `0` = unlimited).
        log: LogConfig::new(config.max_segment_bytes)
            .map_err(|e| CliError::Internal(format!("log config: {e}")))?
            .with_max_total_bytes(config.max_total_bytes)
            .with_min_free_bytes(config.min_free_bytes)
            .with_tindex_stride_records(config.tindex_stride_records)
            .with_damaged_segments(config.damaged_segments),
        lease: LeaseConfig::from_millis(visibility_ms, visibility_ms.max(DEFAULT_HARD_CAP_MS)),
        delivery,
        max_in_flight: config.max_in_flight,
        // V2-M4 routing richness (per-message/stream TTL + dead-letter exchanges, #549/#551),
        // wired from `--default-message-ttl-ms` / `--dead-letter-exchange` /
        // `--dead-letter-expired` (#710). Every knob defaults to its disabling value (no TTL,
        // no exchange, expired-routing off), so a zero-config broker keeps the historical
        // fixed-`dlq/` behavior byte-for-byte. The target list was already validated at parse;
        // re-constructing the typed exchange here cannot fail on a parsed config (surfaced as
        // an internal error, not a panic, if the invariant ever breaks).
        default_message_ttl_ms: config.default_message_ttl_ms,
        // The max accepted per-message delivery delay (V2-M4 #555), wired from
        // `--max-delay-ms` / `delivery.max_delay_ms`; `0` = unbounded.
        max_delay_ms: config.max_delay_ms,
        dead_letter_exchange: dead_letter_exchange_config(config)?,
        dead_letter_expired: config.dead_letter_expired,
        // The per-CONSUMER (per-connection) standing in-flight credit CEILING (#65, #552): the most
        // un-acked messages one connection may EVER hold — the ceiling the auto-tuning credit window
        // grows toward from a 64 floor as the consumer keeps draining. The effective Flow bound is
        // min(the current auto-tuned window, the byte budget, the per-group max_in_flight window).
        // Floored to 1 by the engine. Default 2048 (NOT 65535), the Kafka-class auto-tune ceiling.
        consumer_credit: config.consumer_credit,
        // The per-CONSUMER (per-connection) in-flight BYTE budget (#275): the RAM-side companion
        // to the message-count credit. The effective Flow bound is min(message credit, byte
        // budget) with a hard floor of one message. Default 8 MiB; `0` = unlimited (off).
        consumer_credit_bytes: config.consumer_credit_bytes,
        checkpoint_interval: config.checkpoint_interval,
        // The acked-ahead RANGE cap (#543) at the engine's safe default: bounds each
        // work-group cursor's out-of-order-ack memory to 16 KiB (1024 ranges), decoupled
        // from `--max-in-flight`. Deliberately not a CLI/profile knob yet (the default
        // never fires at any shipped profile's in-flight window); a
        // `delivery.max_acked_ahead_runs` knob is the follow-up if operators need it.
        max_acked_ahead_runs: ironbus_server::engine::DEFAULT_MAX_ACKED_AHEAD_RUNS,
        // Consumer-safe retention (#13, #80), each `0` = disabled (off), the default. Size in
        // record bytes, age in milliseconds (against the engine clock), count in messages; the
        // bounds compose, so a segment is reaped if ANY enabled bound trips.
        max_retained_bytes: config.max_retained_bytes,
        max_age_ms: config.max_age_ms,
        max_messages: config.max_messages,
        // The work-group cap (refs #240, #9, #10): bounds consumer-state memory once the wire
        // can name groups. `0` = unlimited (off); the default is non-zero (1024). A new named
        // group past the cap is rejected by the engine before it allocates.
        max_groups: config.max_groups,
        max_streams: config.max_streams,
        max_open_streams: config.max_open_streams,
        max_metric_streams: ironbus_server::engine::DEFAULT_MAX_METRIC_STREAMS,
        // Idle named-group eviction (refs #277, #240): the lifecycle reclaim that completes the
        // #240 cap. `0` = disabled (off, the default), a non-zero value is the idle window in ms
        // after which a fully-caught-up, lease-free named group is reclaimed. Never deletes a
        // durable checkpoint, so a re-subscribe resumes; only caught-up groups are evicted, so a
        // consumer's committed position is never lost.
        group_idle_evict_ms: config.group_idle_evict_ms,
        // The refuse-to-boot RAM ceiling (#115, #19), wired from `--ram-ceiling-bytes` (or the
        // profile preset: 0 = off for balanced/throughput, 64 MiB for edge-tiny). `0` leaves the
        // guard off and `ironbus_ram_headroom_bytes` at the `-1` sentinel; a set ceiling makes the
        // gauge report a real `ceiling - RSS` value AND is enforced before this point by
        // `validate_serve_config` (which refuses to boot when the worst-case bounded-buffer
        // footprint provably exceeds it).
        ram_ceiling_bytes: config.ram_ceiling_bytes,
        // The disk-full overflow policy (#82): drop-new (default) sheds, drop-oldest force-reaps
        // the oldest sealed segment then accepts. Honored only when `max_total_bytes` is set.
        disk_full_policy: match config.disk_full_policy {
            DiskFullPolicyArg::DropNew => DiskFullPolicy::DropNew,
            DiskFullPolicyArg::DropOldest => DiskFullPolicy::DropOldest,
        },
        // The OPT-IN effectively-once dedup window (#3, #33): the dual count + time bound on each
        // per-producer dedup ring, plus the cap on the NUMBER of distinct producer windows.
        // Dedup is OFF by default and activates per-producer only when a publish carries a
        // `msg_id`; these flags only SIZE the window when it does. `--dedup-max-ids` is the count
        // bound (default 100k), `--dedup-window-ms` the time bound in ms (default 2 min), and
        // `--dedup-max-producers` (default 4096) caps the producer windows so a flood of
        // attacker-chosen `producer_id`s cannot grow RAM without bound (LRU eviction).
        dedup: ironbus_core::dedup::DedupConfig {
            max_ids: config.dedup_max_ids,
            window_nanos: config.dedup_window_ms.saturating_mul(1_000_000),
            max_producers: config.dedup_max_producers,
        },
        // The DURABILITY LEVEL (#341, #379), wired from `--durability-level`. Default `sync`
        // (ack only after the covering fdatasync, I2, zero acked loss): a zero-config broker is
        // byte-for-byte the historical durable broker. The relaxed levels are strictly opt-in and
        // weaken I2 by a documented loss window; `async`/`none` are already gated behind the
        // explicit `--async-loss-ack` acknowledgement by `validate_serve_config`, so an engine can
        // only reach a loss-bearing level once the operator accepted the loss. The `interval`
        // triggers (time/bytes) only matter under `interval`.
        durability_level: match config.durability_level {
            DurabilityLevelArg::Sync => DurabilityLevel::Sync,
            DurabilityLevelArg::Interval => DurabilityLevel::Interval,
            DurabilityLevelArg::Async => DurabilityLevel::Async,
            DurabilityLevelArg::None => DurabilityLevel::None,
        },
        flush_interval_ms: config.flush_interval_ms,
        flush_max_bytes: config.flush_max_bytes,
        // The backpressure controls (#68, #69), wired from the serve flags. Every knob defaults
        // to its disabling value (CoDel off, retry budget off, fire-and-forget ungoverned, egress
        // at its floor), so a zero-config broker is byte-for-byte the historical broker. The
        // engine CLAMPS the CoDel values and bounds the egress limiter, never rejecting a value.
        codel_target_ms: config.codel_target_ms,
        codel_interval_ms: config.codel_interval_ms,
        retry_budget_ratio_per_million: config.retry_budget_ratio_per_million,
        retry_budget_window_ms: config.retry_budget_window_ms,
        fire_and_forget_msg_rate: config.fire_and_forget_msg_rate,
        fire_and_forget_byte_rate: config.fire_and_forget_byte_rate,
        fire_and_forget_refill_ms: config.fire_and_forget_refill_ms,
        egress_limit: config.egress_limit,
        consume_longpoll_ms: config.consume_longpoll_ms,
        // The `sendfile(2)` min-splice threshold (#1198), wired from `--min-splice-bytes`
        // (default 64 KiB): a spliceable run below this many bytes is served through the
        // byte-identical copy path, because the splice's fixed per-run costs only pay above it.
        // `0` splices every non-empty run; `--no-zero-copy-sendfile` remains the full kill-switch.
        min_splice_bytes: config.min_splice_bytes,
        // The fsync-headroom admission window (#378), wired from `--wal-fsync-headroom-bytes`.
        // Default `0` = OFF (the un-fsynced frontier is bounded only by the group-commit
        // drain under `sync` / the interval window under a relaxed level), so a zero-config
        // broker is unchanged; a non-zero value is the opt-in tight RAM / loss-window bound.
        wal_fsync_headroom_bytes: config.wal_fsync_headroom_bytes,
        // The pipelined sync tier's dirty-byte admission bound (#1040, INV-9), wired from
        // `--sync-max-dirty-bytes` (default 16 MiB; explicit `0` disables). Enforced by the
        // append actor's pipelined branch as a THROTTLE (block for the in-flight barrier's
        // completion), never a shed — the sync tier's semantics.
        sync_max_dirty_bytes: config.sync_max_dirty_bytes,
        // The per-record write-path compression codec (#430, ADR-0003), wired from
        // `--compression` (default `lz4`). `none` stores every record raw, byte-for-byte the
        // historical layout; `zstd` was already rejected at parse on this build, so the two
        // arms here are exhaustive.
        compression: match config.compression {
            CompressionArg::None => ironbus_core::compress::Codec::None,
            CompressionArg::Lz4 => ironbus_core::compress::Codec::Lz4,
        },
    };
    let at_rest = load_encryption_key(config, None)?;
    let must_be_whole = fs.must_be_whole();
    let opened = Engine::open_with_at_rest(fs, SystemClock::new(), engine_config, at_rest);
    let mut engine = opened.map_err(|e| {
        let advice = damage_advice(&e, config.damaged_segments, must_be_whole);
        OpenError {
            error: CliError::Internal(format!("opening broker {context}: {e}{advice}")),
            is_damage: e.is_damage(),
        }
    })?;
    if let Some((_, key_id)) = &config.encryption_key {
        let _ = writeln!(
            std::io::stderr(),
            "encryption: the messages on the disk are encrypted with the key {key_id}"
        );
    }
    // The estimate for `--ram-ceiling-bytes` counts on these limits (#909, #958).
    engine.set_txn_config(ironbus_core::txn::TxnConfig {
        max_prepared: config.max_prepared,
        max_prepared_bytes: config.max_prepared_bytes,
        max_results: ironbus_core::txn::TxnConfig::results_for(config.max_prepared),
        timeout_ms: config.txn_timeout_ms,
    });
    engine.set_compaction_config(compaction_config(config));
    engine.set_group_expiry(config.group_expiry_ms);
    // Declare the key_shared groups (#64) server-side: a configured group enters key_shared mode
    // when a consumer first subscribes. An empty slice is a no-op, so every group stays competing.
    engine.set_configured_key_shared_groups(key_shared_groups.iter().cloned());
    // Mark the declared broadcast groups (#288): each is a group-of-one that sees every record in
    // order, marked at open so it accepts the cumulative-ack verb. A bad name or the group cap is a
    // fatal misconfiguration here (the broker should not start with an unhonored broadcast group).
    // An empty slice is a no-op, so every group stays plain competing.
    for group in broadcast_groups {
        engine
            .set_broadcast_in(group, true)
            .map_err(|e| CliError::Usage(format!("--broadcast-group `{group}`: {e}")))?;
    }
    Ok(engine)
}

/// The default number of records `peek` shows when `--limit` is not given.
const DEFAULT_PEEK_LIMIT: u64 = 10;

/// Parses and runs `admin`: fetch a RUNNING broker's read-only `/admin` v1 JSON over HTTP and render
/// the segments, consumers (with incremental lag), and last-skip-offset views FROM THAT JSON ALONE
/// (#15, #99). This is the consumer that demonstrates the `/admin` contract is self-sufficient: the
/// human diagnostics never parse a metric name. The address comes from `--health-addr <host:port>` or the current
/// context (the health server is off by default, so there is no implicit default to dial); the endpoint must have been
/// started with `--enable-admin`.
///
/// # Errors
/// [`CliError::Usage`] for a missing/extra flag; [`CliError::Unreachable`] if the health server
/// cannot be reached; [`CliError::Internal`] if the response is not a usable admin v1 body (e.g.
/// `/admin` is not enabled, or the broker serves a different schema version).
fn run_admin(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    // The MUTATING offline admin subverbs (#299) are dispatched by a leading subcommand word, ahead
    // of the read-only `/admin` introspection (which takes only flags). The mutating WIRE verbs (an
    // online consumer-reset/dlq-redrive on a LIVE broker) and FORCE-REAP are DEFERRED to the authed
    // admin surface (#380/#106): a mutating surface over the wire needs connection-scoped auth, so
    // only the auth-free OFFLINE (broker-stopped, data-dir) subset ships here.
    match args.first().map(String::as_str) {
        Some("consumer-reset") => return groups::run_consumer_reset(&args[1..], out),
        Some("dlq-redrive") => {
            return dead_letters::run_redrive("admin dlq-redrive", &args[1..], out);
        }
        Some("force-reap") => {
            return Err(CliError::Usage(
                "admin force-reap reaps stuck leases on a LIVE broker, an online authenticated \
                 operation deferred to the authed admin surface (#380); there are no live leases \
                 to reap offline"
                    .to_string(),
            ));
        }
        _ => {}
    }
    // No mutating subverb: the read-only `/admin` introspection (#15, #99), which takes only flags.
    let mut health_addr: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--health-addr" | "--addr" => {
                health_addr = Some(take_value("--health-addr", args, &mut i)?);
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for admin")));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "admin takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let health_addr = context::resolve_health_addr("admin", health_addr)?;
    cmd_admin(&health_addr, out)
}

/// Parses an `admin consumer-reset --to` value: a bare unsigned offset, or the `earliest`/`latest`
/// keywords (case-insensitive), into a storage [`ResetTarget`]. A non-numeric, non-keyword value is
/// a usage error naming the offending input. Platform-independent (pure string parsing into a plain
/// enum); only the data-dir mutation it feeds is Unix-gated.
fn parse_reset_target(raw: &str) -> Result<ResetTarget, CliError> {
    match raw.to_ascii_lowercase().as_str() {
        "earliest" => Ok(ResetTarget::Earliest),
        "latest" => Ok(ResetTarget::Latest),
        _ => raw.parse::<u64>().map(ResetTarget::Offset).map_err(|_| {
            CliError::Usage(format!(
                "`--to` needs an offset, `earliest`, or `latest`, got `{raw}`"
            ))
        }),
    }
}

/// Fetches and renders the `/admin` v1 view (#15, #99). Kept apart from [`run_admin`] (the flag
/// parser) so the fetch-parse-render pipeline is callable directly.
fn cmd_admin(health_addr: &str, out: &mut impl Write) -> Result<(), CliError> {
    let body = admin::fetch_admin(health_addr).map_err(|e| match e {
        admin::AdminError::Unreachable(m) => CliError::Unreachable(m),
        admin::AdminError::Protocol(m) => CliError::Internal(m),
    })?;
    let view = admin::parse_admin_v1(&body).map_err(|e| CliError::Internal(e.to_string()))?;
    write!(out, "{}", admin::render_admin_view(&view))?;
    Ok(())
}

/// Parses and runs `peek`: show a bounded window of durable records from a data directory, with
/// no server running.
///
/// # Errors
/// Returns a [`CliError`] for a usage problem, a missing directory (not found), a corrupt
/// segment chain (corrupt), or an IO failure (internal).
fn run_peek(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut data_dir: Option<String> = None;
    let mut key_file = None;
    let mut from_offset: u64 = 0;
    let mut limit: u64 = DEFAULT_PEEK_LIMIT;
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--from-offset" | "--offset" => {
                let raw = take_value("--from-offset", args, &mut i)?;
                from_offset = raw.parse::<u64>().map_err(|_| {
                    CliError::Usage(format!("`--from-offset` needs a number, got `{raw}`"))
                })?;
            }
            "--limit" => {
                let raw = take_value("--limit", args, &mut i)?;
                limit = raw.parse::<u64>().map_err(|_| {
                    CliError::Usage(format!("`--limit` needs a number, got `{raw}`"))
                })?;
            }
            "--json" => {
                json = true;
                i += 1;
            }
            KEY_FILE => key_file = Some(take_value(KEY_FILE, args, &mut i)?),
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for peek")));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "peek takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let data_dir =
        data_dir.ok_or_else(|| CliError::Usage("peek requires `--data-dir <dir>`".to_string()))?;
    // `peek` has no `--raw`/`--require-dict` (the frozen #92 surface puts them on `dump` only),
    // so it always renders the DECODED logical message and degrades structurally on a
    // missing dictionary.
    cmd_inspect(
        Path::new(&data_dir),
        key_file.as_ref(),
        from_offset,
        Some(limit),
        json,
        InspectPayload::default(),
        out,
    )
}

/// Parses and runs `dump`: stream every durable record from a data directory, one per line
/// (NDJSON with `--json`), with no server running, honoring `--limit`.
///
/// # Errors
/// As [`run_peek`].
fn run_dump(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut data_dir: Option<String> = None;
    let mut key_file = None;
    let mut limit: Option<u64> = None;
    let mut json = false;
    let mut dlq = false;
    let mut selection = Selection::default();
    let mut raw = false;
    let mut require_dict = false;
    let mut digests = false;
    let mut i = 0;
    while i < args.len() {
        // Which dead letters are meant (#551, #710).
        if selection.take(args, &mut i)? {
            continue;
        }
        match args[i].as_str() {
            "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--limit" => {
                let raw = take_value("--limit", args, &mut i)?;
                limit = Some(raw.parse::<u64>().map_err(|_| {
                    CliError::Usage(format!("`--limit` needs a number, got `{raw}`"))
                })?);
            }
            "--json" => {
                json = true;
                i += 1;
            }
            "--digests" => {
                digests = true;
                i += 1;
            }
            "--dlq" => {
                dlq = true;
                i += 1;
            }
            // The committed compression-inspection surface (#92), LIVE since the write path was
            // wired (#430): `--raw` shows the on-disk frame of a compressed record (stored sizes,
            // no decode) and `--require-dict` fails strictly (exit 3) on a record whose
            // dictionary cannot be resolved, instead of the structured `decoded:false` degrade.
            "--raw" => {
                raw = true;
                i += 1;
            }
            "--require-dict" => {
                require_dict = true;
                i += 1;
            }
            KEY_FILE => key_file = Some(take_value(KEY_FILE, args, &mut i)?),
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for dump")));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "dump takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let data_dir =
        data_dir.ok_or_else(|| CliError::Usage("dump requires `--data-dir <dir>`".to_string()))?;
    if digests && (!json || raw || dlq) {
        return Err(CliError::Usage(
            "`--digests` requires `--json` and cannot combine with `--raw` or `--dlq`".to_string(),
        ));
    }
    // `--raw` and `--require-dict` are rejected with `--dlq` as a usage error rather than
    // silently ignored: the DLQ view renders the sink's own entry form, not the record frame,
    // so neither flag has an effect there. NOT because the sink is compression-free: a
    // compressed record CAN dead-letter (its flag intact), and the redrive preserves the flag
    // verbatim.
    if dlq && (raw || require_dict) {
        return Err(CliError::Usage(
            "`--raw`/`--require-dict` are not valid with `--dlq`".to_string(),
        ));
    }
    if selection != Selection::default() && !dlq {
        return Err(CliError::Usage(
            "`--stream`, `--partition` and `--exchange` are only valid with `--dlq`".to_string(),
        ));
    }
    if dlq {
        let flags = Flags {
            data_dir: data_dir.into(),
            selection,
            limit,
            json,
            key_file,
            ..Flags::default()
        };
        return dead_letters::peek(&flags, out);
    }
    cmd_inspect(
        Path::new(&data_dir),
        key_file.as_ref(),
        0,
        limit,
        json,
        InspectPayload {
            raw,
            require_dict,
            digests,
        },
        out,
    )
}

/// Parses and runs `scrub` (#92): a strictly READ-ONLY offline full integrity scan of the data dir,
/// sharing the recovery decode path. It reports every corruption/torn-tail/checksum issue it finds
/// (the plan) and marks, never hides, what recovery would quarantine; it NEVER writes.
///
/// # Errors
/// [`CliError::Usage`] for a bad flag or a missing `--data-dir`; [`CliError::NotFound`] (exit 2) if
/// the data dir is absent; [`CliError::Corrupt`] (exit 4) if the chain is structurally unreadable;
/// [`CliError::HandledCorruption`] (exit 3) if it found and reported real data-loss corruption (a
/// torn-tail-only result stays exit 0).
fn run_scrub(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut data_dir: Option<String> = None;
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--json" => {
                json = true;
                i += 1;
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for scrub")));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "scrub takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let data_dir =
        data_dir.ok_or_else(|| CliError::Usage("scrub requires `--data-dir <dir>`".to_string()))?;
    cmd_scrub(Path::new(&data_dir), json, out)
}

/// Parses and runs `repair` (#92): defaults to the SAME read-only plan as `scrub` (print what it
/// WOULD do, change nothing). `--apply` performs the repair under the exclusive data-dir lock:
/// quarantine-not-delete any corrupt span, truncate a torn or corrupt end and give up the damaged records
/// as recovery does, preserving the data dir's uid/gid/mode. Unix-only (the on-disk storage is Unix-only
/// in v1).
///
/// # Errors
/// [`CliError::Usage`] for a bad flag or a missing `--data-dir`; [`CliError::NotFound`] (exit 2) if
/// the data dir is absent; [`CliError::Unreachable`] (exit 5) if a broker holds the data-dir lock;
/// [`CliError::Corrupt`] (exit 4) if the chain is structurally unreadable; [`CliError::Internal`]
/// (exit 70) on an IO fault; [`CliError::HandledCorruption`] (exit 3) if it found and reported (plan)
/// or quarantined (`--apply`) real data-loss corruption (a torn-tail-only result stays exit 0).
fn run_repair(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut data_dir: Option<String> = None;
    let mut key_file = None;
    let mut json = false;
    let mut apply = false;
    let mut force = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--json" => {
                json = true;
                i += 1;
            }
            "--apply" => {
                apply = true;
                i += 1;
            }
            "--force" => {
                force = true;
                i += 1;
            }
            KEY_FILE => key_file = Some(take_value(KEY_FILE, args, &mut i)?),
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for repair")));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "repair takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let data_dir = data_dir
        .ok_or_else(|| CliError::Usage("repair requires `--data-dir <dir>`".to_string()))?;
    // The confirmation gate: a MUTATING --apply must carry --force, so a bare `repair --apply` never
    // silently quarantines-and-truncates. --force without --apply is a no-op on the read-only plan
    // (the plan changes nothing, so the gate is unnecessary there) but rejected as a usage error so
    // the operator is not misled into thinking they confirmed a mutation that never ran.
    if apply && !force {
        return Err(CliError::Usage(
            "repair --apply MUTATES the data dir (quarantine + truncate); pass --force to confirm \
             (a bare --apply is refused so repair never silently destroys)"
                .to_string(),
        ));
    }
    if force && !apply {
        return Err(CliError::Usage(
            "repair --force only applies with --apply (the read-only plan mutates nothing)"
                .to_string(),
        ));
    }
    cmd_repair(Path::new(&data_dir), key_file.as_ref(), apply, json, out)
}

/// Parses and runs `verify` (#601, M6-I17): the first-class READ-ONLY offline fsck. CRC-validates
/// every segment (reusing the recovery scan in read-only mode), then validates the layout marker,
/// every consumer cursor, and the DLQ, and reports the quarantine footprint — WITHOUT mutating a
/// byte. Unix-only (the on-disk storage is Unix-only in v1).
///
/// # Errors
/// [`CliError::Usage`] for a bad flag or a missing `--data-dir`; the verify-result exit mapping
/// otherwise (see [`cmd_verify`]).
fn run_verify(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut data_dir: Option<String> = None;
    let mut key_file = None;
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--json" => {
                json = true;
                i += 1;
            }
            KEY_FILE => key_file = Some(take_value(KEY_FILE, args, &mut i)?),
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for verify")));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "verify takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let data_dir = data_dir
        .ok_or_else(|| CliError::Usage("verify requires `--data-dir <dir>`".to_string()))?;
    cmd_verify(Path::new(&data_dir), key_file.as_ref(), json, out)
}

/// Parses and runs `bench` (#94): the publish / subscribe / round-trip load generator with the
/// production-safety and flash-endurance guards. Parsing (and the guards) are platform-neutral; the
/// load run is Unix-only (the on-disk broker is Unix-only in v1), so the run is dispatched through a
/// cfg-gated `cmd_bench`.
///
/// # Errors
/// Returns [`CliError::Usage`] for a bad flag, a missing required bound, an unacknowledged live
/// target, or an unacknowledged non-bench group; [`CliError::Unreachable`] if a live broker is
/// down; or [`CliError::Internal`] for a run failure or a synthetic-directory cleanup failure.
fn run_bench(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    // A fresh random suffix names the isolated synthetic data dir and consumer group, so two
    // concurrent bench runs never collide and the name is recognizable as bench-owned. Parsing and
    // rendering are cross-platform; the load run inside `bench::run` is the Unix-only seam (it errors
    // on a non-Unix host), so the renderers always have a live caller and the Windows build stays
    // warning-clean under `-D warnings` (the #99/#288 cfg(not(unix)) field-read footgun, avoided by
    // keeping the renderers' caller cross-platform rather than gating the whole module out).
    let config = bench::parse_bench(args, &random_suffix())?;
    bench::run(&config, out)
}

/// A short random-ish hex suffix for the synthetic bench namespace. Combines the process id, a
/// monotonic clock reading, and a per-call atomic counter, mixed with a small hash, so two runs in
/// the same process and two processes never collide on the temp-dir/group name. This is a
/// uniqueness aid for an isolated namespace, not a security primitive, so no `rand` dependency is
/// pulled onto the shipped binary's graph.
fn random_suffix() -> String {
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
    use std::time::{SystemTime, UNIX_EPOCH};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let pid = u64::from(std::process::id());
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    let seq = COUNTER.fetch_add(1, AtomicOrdering::Relaxed);
    // A cheap splitmix64-style mix so the suffix looks random and a coarse clock plus a small pid
    // still spread out.
    let mut x = pid
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(nanos)
        .wrapping_add(seq.wrapping_mul(0xBF58_476D_1CE4_E5B9));
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    format!("{x:016x}")
}

/// Parses and runs `upgrade`: atomically swap an already-verified new binary over the live one,
/// retaining the prior binary as `<dest>.prev` (#104; the retention is committed only after the
/// swap, and a byte-identical re-run is a no-op, #421/#422). The download/verify is the fail-closed
/// `scripts/install.sh`; this verb is the post-verify atomic swap, so it never weakens
/// verify-before-install. Unix-only (atomic `rename(2)`); the non-Unix `cmd_upgrade` stub errors.
///
/// # Errors
/// [`CliError::Usage`] for a missing `--new-binary`/`--dest` or a bad flag; [`CliError::Internal`]
/// on an IO fault during the swap.
fn run_upgrade(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut new_binary: Option<String> = None;
    let mut dest: Option<String> = None;
    let mut max_failed_starts: Option<u32> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--new-binary" => new_binary = Some(take_value("--new-binary", args, &mut i)?),
            "--dest" => dest = Some(take_value("--dest", args, &mut i)?),
            "--max-failed-starts" => {
                max_failed_starts = Some(take_number("--max-failed-starts", args, &mut i)?);
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!(
                    "unknown flag `{flag}` for upgrade"
                )));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "upgrade takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let new_binary = new_binary
        .ok_or_else(|| CliError::Usage("upgrade requires `--new-binary <path>`".to_string()))?;
    let dest =
        dest.ok_or_else(|| CliError::Usage("upgrade requires `--dest <path>`".to_string()))?;
    cmd_upgrade(
        Path::new(&new_binary),
        Path::new(&dest),
        max_failed_starts,
        out,
    )
}

/// Parses and runs `rollback`: restore `<dest>.prev` over the live binary (#104), the one-command
/// rollback to the last known-good bytes. Unix-only; the non-Unix `cmd_rollback` stub errors.
///
/// # Errors
/// [`CliError::Usage`] for a missing `--dest`; [`CliError::Internal`] if there is no `.prev` to
/// restore or on an IO fault during the swap.
fn run_rollback(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut dest: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--dest" => dest = Some(take_value("--dest", args, &mut i)?),
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!(
                    "unknown flag `{flag}` for rollback"
                )));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "rollback takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let dest =
        dest.ok_or_else(|| CliError::Usage("rollback requires `--dest <path>`".to_string()))?;
    cmd_rollback(Path::new(&dest), out)
}

/// The action `record-start` performs on the consecutive-failed-start counter (#104). Exactly one is
/// chosen per invocation; the systemd unit drives all three at the three lifecycle points.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum RecordStartMode {
    /// Bump the counter by one (`ExecStopPost` on a non-clean exit: the SINGLE increment source).
    Failed,
    /// Clear the counter (`ExecStartPost` once the broker is confirmed up: a healthy start).
    Ok,
    /// Consult the counter WITHOUT changing it (`ExecStartPre`: report whether to roll back). A
    /// consult never bumps, so a healthy node losing power uncleanly cannot accumulate a rollback.
    Check,
}

/// Parses and runs `record-start`: drive the consecutive-failed-start counter the systemd unit uses
/// to fall back after N failures (#104). `--failed` bumps it, `--ok` clears it, `--check` only
/// consults it (no mutation). Exactly one mode is required. Unix-only.
///
/// # Errors
/// [`CliError::Usage`] for a missing `--dest` or anything other than exactly one of
/// `--failed`/`--ok`/`--check`; [`CliError::Internal`] on an IO fault updating the counter.
fn run_record_start(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut dest: Option<String> = None;
    let mut failed = false;
    let mut ok = false;
    let mut check = false;
    let mut max_failed_starts: Option<u32> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--dest" => dest = Some(take_value("--dest", args, &mut i)?),
            "--failed" => {
                failed = true;
                i += 1;
            }
            "--ok" => {
                ok = true;
                i += 1;
            }
            "--check" => {
                check = true;
                i += 1;
            }
            "--max-failed-starts" => {
                max_failed_starts = Some(take_number("--max-failed-starts", args, &mut i)?);
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!(
                    "unknown flag `{flag}` for record-start"
                )));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "record-start takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let dest =
        dest.ok_or_else(|| CliError::Usage("record-start requires `--dest <path>`".to_string()))?;
    let mode = match (failed, ok, check) {
        (true, false, false) => RecordStartMode::Failed,
        (false, true, false) => RecordStartMode::Ok,
        (false, false, true) => RecordStartMode::Check,
        _ => {
            return Err(CliError::Usage(
                "record-start requires exactly one of `--failed`, `--ok`, or `--check`".to_string(),
            ));
        }
    };
    cmd_record_start(Path::new(&dest), mode, max_failed_starts, out)
}

/// Parses and runs `migrate`: gate an on-disk format bump so it is NEVER silent (#104, #132). Within
/// a major version the data dir opens with no migration; a future format bump is refused without an
/// explicit `--allow <to-version>`. Unix-only (it reads the on-disk segments); the non-Unix
/// `cmd_migrate` stub errors.
///
/// # Errors
/// [`CliError::Usage`] for a missing `--data-dir`, a bad `--allow` value, or a refused silent bump;
/// [`CliError::NotFound`] if the data dir is absent; [`CliError::Corrupt`] / [`CliError::Internal`]
/// per the offline read.
fn run_migrate(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut data_dir: Option<String> = None;
    let mut allow: Option<u8> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--allow" => allow = Some(take_number("--allow", args, &mut i)?),
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!(
                    "unknown flag `{flag}` for migrate"
                )));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "migrate takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let data_dir = data_dir
        .ok_or_else(|| CliError::Usage("migrate requires `--data-dir <dir>`".to_string()))?;
    cmd_migrate(Path::new(&data_dir), allow, out)
}

/// Dispatches the OPT-IN `dict` subcommand group (#357). On a build WITH the `zstd` feature it
/// delegates to [`dict_cmd::run_dict`] (`train` / `install` / `ls`); on a build WITHOUT it,
/// `dict` is not available and this returns a usage error naming the feature, so the default
/// pure-Rust binary neither carries the zstd dependency nor silently accepts the verb.
#[cfg(all(unix, feature = "zstd"))]
fn run_dict(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    dict_cmd::run_dict(args, out)
}

/// The `dict` verb is OPT-IN behind the `zstd` feature and Unix-only (it touches the on-disk
/// sidecar store). This stub keeps the default / non-Unix binary's subcommand table honest: it
/// names the feature rather than pretending the verb does not exist.
#[cfg(not(all(unix, feature = "zstd")))]
fn run_dict(_args: &[String], _out: &mut impl Write) -> Result<(), CliError> {
    Err(CliError::Usage(
        "`dict` requires a build with the `zstd` feature (the trained-dictionary lifecycle is a \
         zstd capability); rebuild with `--features zstd`"
            .to_string(),
    ))
}

#[derive(Clone, Copy, Default)]
struct InspectPayload {
    raw: bool,
    require_dict: bool,
    digests: bool,
}

/// Decodes a data directory offline and writes its durable records (from `from_offset`, at most
/// `limit` of them) to `out`, then a final note for the damaged records and any torn or corrupt tail,
/// so the holes are shown, not hidden. Shared by `peek` (a bounded window) and `dump`
/// (the whole log). Memory is bounded to one segment at a time; a per-record streaming reader
/// for a multi-GB segment within a fixed RAM ceiling is tracked in #92.
#[cfg(unix)]
fn cmd_inspect(
    data_dir: &Path,
    key_file: Option<&String>,
    from_offset: u64,
    limit: Option<u64>,
    json: bool,
    payload: InspectPayload,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let reader = OfflineReader::open(StdFs::read_only(data_dir.to_path_buf()))
        .map_err(|e| map_offline_err(data_dir, &e))?;
    let reader = reader.with_at_rest(selection::encryption_of(data_dir, key_file)?);
    let resolver = inspect_dict_resolver(data_dir);
    let mut shown: u64 = 0;
    'segments: for &id in reader.segment_ids() {
        if limit.is_some_and(|max| shown >= max) {
            break;
        }
        let records = reader
            .read_segment(id)
            .map_err(|e| map_offline_err(data_dir, &e))?;
        for record in &records {
            if record.offset.get() < from_offset {
                continue;
            }
            if limit.is_some_and(|max| shown >= max) {
                break 'segments;
            }
            write_record(record, json, payload, &resolver, out)?;
            shown += 1;
        }
    }
    let missing = Missing::from(&reader);
    write_loss(&missing, "", json, out)?;
    if payload.digests && !missing.is_empty() {
        return Err(CliError::HandledCorruption(
            "content digest inspection found record loss; discard partial output".to_string(),
        ));
    }
    missing.check()
}

/// What an offline command cannot show of a log.
#[cfg(unix)]
#[derive(Default)]
struct Missing {
    /// The damaged records, whether they were given up already or not.
    damaged: Vec<DamagedRange>,
    /// The end of the active segment, if it is torn or corrupt.
    tail: Option<LossEvent>,
}

#[cfg(unix)]
impl<F: Filesystem> From<&OfflineReader<F>> for Missing {
    fn from(reader: &OfflineReader<F>) -> Missing {
        let damaged: Vec<_> = reader.damaged().map(|(range, _)| *range).collect();
        let starts = |range: &DamagedRange, event: &LossEvent| {
            range.segment_id == event.segment_id && range.start_byte == event.byte_offset_start
        };
        let mut events = reader.loss_report().events.iter().copied();
        let tail = events.find(|event| !damaged.iter().any(|range| starts(range, event)));
        Missing { damaged, tail }
    }
}

#[cfg(unix)]
impl Missing {
    fn is_empty(&self) -> bool {
        self.damaged.is_empty() && self.tail.is_none()
    }

    /// How many records are damaged, except for those in a corrupt tail, whose number nobody knows.
    fn damaged_records(&self) -> u64 {
        self.damaged.iter().map(|range| range.records).sum()
    }

    /// Exit 3 if records are missing because they are damaged (#136). A torn tail is what a crash leaves
    /// behind, and stays 0.
    fn check(&self) -> Result<(), CliError> {
        let damaged_tail = self.tail.filter(LossEvent::is_data_loss);
        if self.damaged.is_empty() && damaged_tail.is_none() {
            return Ok(());
        }
        Err(CliError::HandledCorruption(
            "damaged records are missing in the output".to_string(),
        ))
    }
}

/// The dictionary resolver for an offline inspect pass (#430, the #92/#136 surface) on a `zstd`
/// build: every sidecar in the data directory's `dicts/` subdirectory, preloaded up front
/// (sidecar-first per `docs/DICTIONARY_LIFECYCLE.md` §4; the set is small and content-verified on
/// load). The store is opened only when `dicts/` ALREADY exists, because
/// [`DictSidecarStore::open`] creates the subdirectory on demand and dump/peek are strictly
/// READ-ONLY. An id outside the store stays unresolved, which is exactly the `missing-dict`
/// degrade (or the `--require-dict` strict failure).
#[cfg(all(unix, feature = "zstd"))]
fn inspect_dict_resolver(data_dir: &Path) -> CachingDictResolver {
    let fs = StdFs::read_only(data_dir.to_path_buf());
    let mut resolver = CachingDictResolver::new();
    if fs.subdir_exists(DICTS_SUBDIR).unwrap_or(false) {
        if let Ok(store) = DictSidecarStore::open(&fs) {
            let ids = store.list_ids();
            resolver.preload_from_store(&store, ids);
        }
    }
    resolver
}

/// The dictionary resolver for an offline inspect pass on the DEFAULT (pure-Rust) build: no
/// dictionary is ever resolvable. Correct by construction here, not a shortcut: the default
/// build's only writable codec is `lz4`, whose `dict_id` is always 0 (no dictionary), and a
/// `zstd` record is an unknown-codec POISON on this build before dictionary resolution is ever
/// consulted. The sidecar store itself is `zstd`-feature code, absent from this build.
#[cfg(all(unix, not(feature = "zstd")))]
fn inspect_dict_resolver(_data_dir: &Path) -> NoDictionaries {
    NoDictionaries
}

/// The human-readable name of a frozen on-disk codec id byte for the dump/peek `codec` field
/// (#430): the three allocated ids by name (`docs/compat/versions.md`; `zstd` renders by name
/// even on a default build, where it is decode-POISON, because the ID-SPACE allocation is
/// build-independent), any other id as its decimal number, so an unknown id is shown, not hidden.
#[cfg(unix)]
fn codec_name(codec_id: u8) -> String {
    match codec_id {
        CODEC_ID_NONE => "none".to_string(),
        CODEC_ID_LZ4 => "lz4".to_string(),
        CODEC_ID_ZSTD => "zstd".to_string(),
        other => other.to_string(),
    }
}

/// The structured-degrade `reason` string for a compressed record dump/peek could not decode
/// (#430, the #136 surface): `missing-dict:<id>` is the FROZEN #136 wording; the others name the
/// typed [`DecompressError`] they mirror. A degraded record is shown (`decoded:false` + reason),
/// never hidden and never a process failure (except under `--require-dict`, the strict gate).
#[cfg(unix)]
fn decode_failure_reason(e: &DecompressError) -> String {
    match e {
        DecompressError::PoisonUnresolvedDict(id) => format!("missing-dict:{id}"),
        DecompressError::PoisonUnknownCodec(id) => format!("unknown-codec:{id}"),
        DecompressError::DecompressedTooLarge { claimed, .. } => {
            format!("decompressed-too-large:{claimed}")
        }
        DecompressError::TruncatedDescriptor => "truncated-descriptor".to_string(),
        DecompressError::CorruptStream => "corrupt-stream".to_string(),
        DecompressError::BadRawLength => "bad-raw-length".to_string(),
        // The enum is `#[non_exhaustive]`: a future variant degrades generically rather than
        // breaking this build, and a record is still shown, never hidden.
        _ => "decode-error".to_string(),
    }
}

/// Writes one record as a human line or a single NDJSON object. `crc` is always `ok` because the
/// offline reader only yields records that passed their CRC (computed over the STORED bytes).
///
/// An UNCOMPRESSED record (the flag clear: every record of a `--compression none` broker, plus
/// the sub-threshold and never-expand raw stores of an lz4 one) renders exactly the historical
/// field set, byte-for-byte. A COMPRESSED record (#430, the frozen #92/#136 surface) renders the
/// REAL stored codec from its descriptor; the default (decoded) form decompresses the payload
/// back to the logical message (`bytes` is the ORIGINAL payload length, `decoded:true`), while
/// `--raw` shows the on-disk frame (`bytes` is the STORED descriptor+stream length, no decode is
/// attempted). A compressed record that cannot be decoded degrades to `decoded:false` plus a
/// `reason` (`missing-dict:<id>` for an unresolved dictionary, per #136) with the STORED length,
/// unless `--require-dict` is set, in which case an unresolved dictionary fails strictly (exit 3).
#[cfg(unix)]
fn write_record(
    record: &OwnedRecord,
    json: bool,
    options: InspectPayload,
    resolver: &impl DictResolver,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let InspectPayload {
        raw,
        require_dict,
        digests,
    } = options;
    // The strict dictionary gate (#92): an unresolvable non-zero `dict_id` is a hard failure
    // under `--require-dict`, checked from the descriptor alone so it gates `--raw` (which never
    // decodes) exactly like the decoded form.
    if require_dict && record.flags.contains(RecordFlags::COMPRESSED) {
        if let Ok((_, dict_id, _, _)) = read_descriptor(&record.payload) {
            if dict_id != DICT_ID_NONE && resolver.resolve(dict_id).is_none() {
                return Err(CliError::HandledCorruption(format!(
                    "offset {} references dictionary {dict_id}, which is not in the sidecar \
                     store; rerun without --require-dict to show it as decoded:false",
                    record.offset.get(),
                )));
            }
        }
    }
    // (codec, bytes, decoded): the historical surface for an uncompressed record; the real
    // stored codec plus the decode outcome for a compressed one. `decoded` is `None` where no
    // decode is involved (an uncompressed record, or `--raw`), keeping those lines byte-identical
    // to the pre-#430 output.
    let mut payload_digest = None;
    let (codec, bytes, decoded): (String, usize, Option<Result<(), String>>) =
        if record.flags.contains(RecordFlags::COMPRESSED) {
            let codec = match read_descriptor(&record.payload) {
                Ok((codec_id, _, _, _)) => codec_name(codec_id),
                // Shorter than a descriptor: nothing to name; the decode below degrades it.
                Err(_) => "?".to_string(),
            };
            if raw {
                (codec, record.payload.len(), None)
            } else {
                match decompress_payload(
                    record.flags,
                    &record.payload,
                    resolver,
                    DEFAULT_MAX_DECOMPRESSED_BYTES,
                ) {
                    Ok(payload) => {
                        if digests {
                            payload_digest = Some(inspect_sha256(&payload));
                        }
                        (codec, payload.len(), Some(Ok(())))
                    }
                    Err(e) => (
                        codec,
                        record.payload.len(),
                        Some(Err(decode_failure_reason(&e))),
                    ),
                }
            }
        } else {
            if digests {
                payload_digest = Some(inspect_sha256(&record.payload));
            }
            ("none".to_string(), record.payload.len(), None)
        };
    if digests && payload_digest.is_none() {
        return Err(CliError::HandledCorruption(format!(
            "offset {} cannot be decoded for content digest inspection",
            record.offset.get()
        )));
    }
    if json {
        write!(
            out,
            "{{\"offset\":{},\"ts_ms\":{},\"bytes\":{},\"key_bytes\":{},\"crc\":\"ok\",\"codec\":\"{codec}\"",
            record.offset.get(),
            record.timestamp_ms,
            bytes,
            record.key.len(),
        )?;
        match &decoded {
            None => {}
            Some(Ok(())) => write!(out, ",\"decoded\":true")?,
            Some(Err(reason)) => write!(out, ",\"decoded\":false,\"reason\":\"{reason}\"")?,
        }
        if let Some(digest) = payload_digest {
            write!(
                out,
                ",\"key_sha256\":\"{}\",\"payload_sha256\":\"{digest}\"",
                inspect_sha256(&record.key)
            )?;
        }
        writeln!(out, "}}")?;
    } else {
        write!(
            out,
            "offset={} ts_ms={} bytes={} key_bytes={} crc=ok codec={codec}",
            record.offset.get(),
            record.timestamp_ms,
            bytes,
            record.key.len(),
        )?;
        match &decoded {
            None => {}
            Some(Ok(())) => write!(out, " decoded=true")?,
            Some(Err(reason)) => write!(out, " decoded=false reason={reason}")?,
        }
        writeln!(out)?;
    }
    Ok(())
}

#[cfg(unix)]
fn inspect_sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

/// Writes a final summary of the records that are damaged and of a torn or corrupt tail (marking the
/// holes, not hiding them). Nothing is written for a clean directory, so a clean `dump --json`
/// stays pure record NDJSON.
#[cfg(unix)]
fn write_loss(
    missing: &Missing,
    names: &str,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    if missing.is_empty() {
        return Ok(());
    }
    let (damaged, tail) = (&missing.damaged, &missing.tail);
    let damaged_bytes = damaged.iter().map(DamagedRange::bytes).sum::<u64>();
    let tail_bytes = tail.map_or(0, |event| event.bytes_skipped);
    if json {
        let bytes = damaged_bytes + tail_bytes;
        write!(out, "{{{names}\"loss\":{{\"bytes\":{bytes},\"events\":[")?;
        for (n, range) in damaged.iter().enumerate() {
            let comma = if n > 0 { "," } else { "" };
            write!(
                out,
                "{comma}{{\"segment\":{},\"start\":{},\"end\":{},\"reason\":\"{}\",\"first_offset\":{},\"last_offset\":{}}}",
                range.segment_id,
                range.start_byte,
                range.end_byte,
                range.reason.metric_label(),
                range.from,
                range.to.saturating_sub(1),
            )?;
        }
        if let Some(e) = tail {
            let comma = if damaged.is_empty() { "" } else { "," };
            write!(
                out,
                "{comma}{{\"segment\":{},\"start\":{},\"end\":{},\"reason\":\"{}\"}}",
                e.segment_id,
                e.byte_offset_start,
                e.byte_offset_end,
                e.reason_code.metric_label(),
            )?;
        }
        writeln!(out, "]}}}}")?;
        return Ok(());
    }
    if !damaged.is_empty() {
        writeln!(
            out,
            "{names}note: {} record(s) are damaged and were not shown",
            missing.damaged_records(),
        )?;
        for range in damaged {
            writeln!(
                out,
                "  offsets {} to {} segment {} bytes [{}, {}) reason={}",
                range.from,
                range.to.saturating_sub(1),
                range.segment_id,
                range.start_byte,
                range.end_byte,
                range.reason.metric_label(),
            )?;
        }
    }
    if let Some(e) = tail {
        writeln!(
            out,
            "{names}note: {tail_bytes} byte(s) past the durable head are torn or corrupt and were not shown (1 event(s))",
        )?;
        writeln!(
            out,
            "  segment {} bytes [{}, {}) reason={}",
            e.segment_id,
            e.byte_offset_start,
            e.byte_offset_end,
            e.reason_code.metric_label(),
        )?;
    }
    Ok(())
}

/// Escapes a string for embedding in a JSON string literal (backslash, double-quote, and the
/// control characters the format requires). Group names are graphic ASCII today, but the escape is
/// unconditional so a future relaxation cannot produce invalid NDJSON.
#[cfg(unix)]
fn escape_json(value: &str) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            // A writeln/write into a String never fails, so the result is discarded.
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

/// Maps an offline-reader storage error to the frozen offline exit-code scheme: a missing data
/// directory is not-found (2), a broken segment chain or an undecodable header is corruption
/// (4), a missing or wrong key is a usage error (1), and anything else is an internal failure (70).
#[cfg(unix)]
fn map_offline_err(data_dir: &Path, e: &StorageError) -> CliError {
    let at = data_dir.display();
    match e {
        StorageError::Io(io) if io.kind() == io::ErrorKind::NotFound => {
            CliError::NotFound(format!("no data directory at {at}"))
        }
        StorageError::IncompatibleLayoutVersion {
            found: ironbus_storage::layout::NODE_OF_A_CLUSTER,
            ..
        } => CliError::Usage(format!("cannot use {at}: {e}")),
        // What a newer version has written is not damaged, but it cannot be read either. The same goes for a directory that a
        // restore has not finished.
        e if e.is_damage()
            || matches!(
                e,
                StorageError::Segment(_)
                    | StorageError::SegmentHeader { .. }
                    | StorageError::IncompatibleLayoutVersion { .. }
            ) =>
        {
            CliError::Corrupt(format!("corrupt data directory at {at}: {e}"))
        }
        StorageError::Io(io) => CliError::Internal(format!("reading {at}: {io}")),
        // Whoever has the right key can do it.
        StorageError::EncryptedSegmentNoKey { .. } => CliError::Usage(format!(
            "cannot read {at}: {e}. Name the file with the key (`{KEY_FILE}`)"
        )),
        #[cfg(feature = "encryption")]
        StorageError::Decrypt {
            error: ironbus_storage::crypto::DecryptError::WrongKey(_),
            ..
        } => CliError::Usage(format!("cannot read {at}: {e}")),
        other => CliError::Internal(format!("reading {at}: {other}")),
    }
}

/// The current schema version of the `scrub` `--json` result object (`ironbus.cli.scrub.vN`),
/// per [`docs/CLI_CONTRACT.md`]. A new OPTIONAL field is additive (no bump); a field
/// rename/removal/type-change bumps this. Registered in `docs/compat/versions.md`.
#[cfg(unix)]
const SCRUB_SCHEMA_VERSION: u32 = 1;
/// The current schema version of the `repair` `--json` result object (`ironbus.cli.repair.vN`),
/// per [`docs/CLI_CONTRACT.md`]. Same bump rule as [`SCRUB_SCHEMA_VERSION`].
#[cfg(unix)]
const REPAIR_SCHEMA_VERSION: u32 = 1;
/// The current schema version of the `verify` `--json` result object (`ironbus.cli.verify.vN`),
/// per [`docs/CLI_CONTRACT.md`]. Same bump rule as [`SCRUB_SCHEMA_VERSION`].
#[cfg(unix)]
const VERIFY_SCHEMA_VERSION: u32 = 1;

/// The structured result of a read-only `verify` fsck (#601): the segment-scan plan (the same loss
/// report `scrub` computes, so the two agree byte-for-byte on the log), plus the cursor, DLQ,
/// quarantine, and layout-marker findings the extra verify passes add. Built entirely from read-only
/// reads; constructing it mutates nothing.
#[cfg(unix)]
struct VerifyReport {
    /// The segment integrity plan (the loss that recovery would report, exactly as `scrub`).
    plan: ScrubPlan,
    /// The layout-marker (#670) finding: `Some(version)` for a present, valid marker; `None` for an
    /// absent/torn marker treated as v1 (verify never WRITES the marker, unlike recovery). A
    /// fully-valid FUTURE marker is a structural block surfaced as exit 4 before this is built.
    layout_version: Option<u32>,
    /// Every consumer cursor's committed offset and whether it is valid against the durable range of its log,
    /// with the path of the log as in [`ScrubEvent::log`].
    cursors: Vec<(String, CursorStatus)>,
    /// The number of cursors that are past the end of their log (a cursor-vs-log mismatch): a data-integrity
    /// finding that trips the non-zero exit even when the log itself is clean.
    cursor_mismatches: usize,
    /// The cursors that cannot be read, with their logs. A damaged one trips the non-zero exit too (#1206).
    unreadable_cursors: Vec<(String, UnreadableCursor)>,
    /// Whether the file with the bindings of subjects to streams is damaged. The broker starts without them then.
    are_bindings_lost: bool,
    /// The count of durable DLQ records the read-only DLQ scan decoded (an integrity signal: the DLQ
    /// opened and decoded cleanly; a corrupt DLQ surfaces as a structural error before this).
    dlq_records: u64,
    /// The persisted on-disk bytes of the forensic quarantine stores (`quarantine/`) of all logs. `> 0` means a
    /// prior recovery (or `repair`) preserved corrupt bytes; verify REPORTS it (quarantine-present)
    /// without touching the blobs.
    quarantine_bytes: u64,
}

#[cfg(unix)]
impl VerifyReport {
    /// `true` when verify found nothing wrong: the log is clean (or torn-tail-only, NOT data loss)
    /// AND no cursor is past the end of its log or damaged. A present quarantine store is NOT itself an issue (it is
    /// the expected forensic residue of a prior repair), so it does not flip this.
    fn is_clean(&self) -> bool {
        self.exit_code() == 0
    }

    /// The cursors that are lost, with their logs.
    fn damaged_cursors(&self) -> impl Iterator<Item = &(String, UnreadableCursor)> {
        let unreadable = self.unreadable_cursors.iter();
        unreadable.filter(|(_, cursor)| cursor.is_damaged)
    }

    /// Says how many groups have not confirmed records that are deleted, which is not an issue.
    fn write_cursor_note(&self, out: &mut impl Write) -> Result<(), CliError> {
        let is_behind = |(_, c): &&(String, CursorStatus)| !c.in_range && !c.is_past_end;
        let behind = self.cursors.iter().filter(is_behind).count();
        if behind > 0 {
            writeln!(
                out,
                "  note: {behind} cursor(s) are before the oldest record of their log: records were deleted that the group had not confirmed"
            )?;
        }
        Ok(())
    }

    /// The frozen exit code this verify run returns: 4 ([`EXIT_CORRUPT`]) if a log could not be read, else
    /// 3 ([`EXIT_HANDLED_CORRUPTION`]) when it found real data-loss corruption, a cursor-vs-log mismatch
    /// or a damaged cursor (the fsck found a problem), else 0. A torn-tail-only result stays 0 (recovery's data-loss boundary). A missing dir (2) and a future
    /// layout (4) are mapped before the report is built.
    fn exit_code(&self) -> u8 {
        let is_damaged = self.cursor_mismatches > 0
            || self.damaged_cursors().next().is_some()
            || self.are_bindings_lost;
        match self.plan.exit_code() {
            0 if is_damaged => EXIT_HANDLED_CORRUPTION,
            code => code,
        }
    }
}

/// Runs `verify` (#601, M6-I17): the first-class READ-ONLY offline fsck NATS lacks. It composes the
/// existing recovery-grade read-only machinery, MUTATING NOTHING:
///
/// 1. CRC-validate every segment of every log via [`OfflineReader::open`] (the same decode path
///    recovery uses, in read-only mode — it never truncates, quarantines, rolls, or creates a
///    segment), yielding the [`ScrubPlan`] (torn tails + damaged records, each with the log, the
///    segment id and the byte span).
/// 2. Check the layout marker (#670) READ-ONLY via [`check_layout_marker`], which (unlike recovery's
///    `open_or_upgrade`) NEVER writes the v1 marker on an absent dir; a fully-valid FUTURE marker is
///    a structural block (exit 4), exactly as the broker would refuse to open it.
/// 3. Validate every consumer cursor against the durable range of its log via [`cursors_of`] (read-only),
///    flagging one above `durable_head` as a mismatch, and list those that cannot be read
///    ([`unreadable_cursors`]).
/// 4. Count the dead letters of all streams ([`DeadLetterPlace`]) and report the forensic
///    [`quarantine`](ironbus_storage::quarantine) footprint
///    via [`ironbus_storage::quarantine::persisted_bytes`] (both read-only).
/// 5. Read the file with the bindings of subjects to streams.
///
/// It writes the structured result (human, or `--json` `ironbus.cli.verify.v1`) and returns the exit
/// code: 0 clean (or torn-tail-only), 3 it found and reported data-loss corruption, a cursor
/// mismatch, a damaged cursor or damaged bindings, 2 the data dir is missing, 4 the chain is structurally unreadable or a
/// future layout marker blocks the open. It is the read-only twin of `repair`: it detects + reports, never
/// repairs.
#[cfg(unix)]
fn cmd_verify(
    data_dir: &Path,
    key_file: Option<&String>,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let fs = selection::open_to_read(data_dir)?;
    let at_rest = selection::encryption_of(data_dir, key_file)?;
    // 1) The segment integrity scan: read-only, the same plan `scrub` computes (so the two agree). And
    // 3) every consumer cursor, validated against the durable range of its log. A cursor past the end
    //    is a cursor-vs-log mismatch the broker would clamp on next start; verify reports it.
    let mut cursors = Vec::new();
    let mut unreadable = Vec::new();
    let mut add_cursors = |log: &str, dir: &StdFs, range: &LogRange| {
        let found = cursors_of(dir, range)?.into_iter();
        cursors.extend(found.map(|cursor| (log.to_string(), cursor)));
        let found = unreadable_cursors(dir)?.into_iter();
        unreadable.extend(found.map(|cursor| (log.to_string(), cursor)));
        Ok(())
    };
    let mut plan = ScrubPlan::scan(data_dir, |log, reader| {
        add_cursors(log, reader.filesystem(), &LogRange::from(reader))
    })?;
    // If all named streams share one log, there are no messages next to their cursors, so the scan has not found these.
    if !plan.is_missing_records(SHARED_WAL_SUBDIR) {
        match StreamLog::in_shared_log(&fs, &at_rest) {
            Ok(streams) => {
                for (log, range) in streams.into_iter().flatten() {
                    if let Some(dir) = log.dir(&fs)? {
                        let added = add_cursors(&log.path(), &dir, &range);
                        added.map_err(|e| map_offline_err(data_dir, &e))?;
                    }
                }
            }
            Err(error) => plan.add_unreadable(data_dir, SHARED_WAL_SUBDIR, &error)?,
        }
    }
    let cursor_mismatches = cursors.iter().filter(|(_, c)| c.is_past_end).count();

    // 2) The layout marker (#670), read-only: a future marker is a structural block (exit 4), exactly
    //    as the broker would refuse the open; an absent/torn marker is treated as v1 WITHOUT writing.
    let marker = check_layout_marker(&fs).map_err(|e| map_offline_err(data_dir, &e))?;
    let layout_version = match marker {
        LayoutMarker::Present(v) => Some(v),
        LayoutMarker::AbsentTreatedAsV1 => None,
    };
    let (_, are_bindings_lost) = streams::open_bindings(&fs, data_dir)?;

    // 4) The dead letters of all streams (read-only count) and the forensic quarantine footprint
    //    (read-only). If some of the dead letters cannot be read, the plan says so.
    let map_err = |e: StorageError| map_offline_err(data_dir, &e);
    let mut dlq_records = 0;
    for place in DeadLetterPlace::all(&fs).map_err(map_err)? {
        if plan.is_unreadable(&place.path()) {
            continue;
        }
        if let Some(letters) = place.open(&fs, &at_rest).map_err(map_err)? {
            dlq_records += letters.count().map_err(map_err)?.records;
        }
    }
    let logs = find_logs(fs)
        .map_err(|e| map_offline_err(data_dir, &e))?
        .into_iter();
    let quarantine_bytes = logs
        .map(|(_, fs)| ironbus_storage::quarantine::persisted_bytes(&fs))
        .sum();

    let report = VerifyReport {
        plan,
        layout_version,
        cursors,
        cursor_mismatches,
        unreadable_cursors: unreadable,
        are_bindings_lost,
        dlq_records,
        quarantine_bytes,
    };
    write_verify_result(data_dir, &report, json, out)?;
    report.plan.check_unreadable()?;
    if report.exit_code() == EXIT_HANDLED_CORRUPTION {
        // The structured result is already on stdout; the non-zero return only carries the exit code.
        return Err(CliError::HandledCorruption(format!(
            "verify found {} data-loss corruption span(s) ({} byte(s)), {} cursor mismatch(es) and {} damaged cursor(s){}",
            report.plan.data_loss_spans,
            report.plan.data_loss_bytes,
            report.cursor_mismatches,
            report.damaged_cursors().count(),
            if report.are_bindings_lost { ", and the bindings of subjects are damaged" } else { "" },
        )));
    }
    Ok(())
}

/// Writes the `verify` result: the human report (or the `ironbus.cli.verify.v1` `--json` object). The
/// JSON object is emitted on EVERY exit path (clean exit 0 AND the exit-3 finding path), carrying the
/// `exit_code` it is about to return, so a script keys off the structured findings, never the wording.
#[cfg(unix)]
fn write_verify_result(
    data_dir: &Path,
    report: &VerifyReport,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    if json {
        write_verify_json(data_dir, report, out)
    } else {
        write_verify_human(data_dir, report, out)
    }
}

/// Renders the `verify` result as a human report: a clean/damage header, then the per-pass findings
/// (segments, cursors, DLQ, quarantine, layout). Wording is NOT a stability contract (only `--json`
/// is); a script should pass `--json` and key off `schema`.
#[cfg(unix)]
fn write_verify_human(
    data_dir: &Path,
    report: &VerifyReport,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let layout = report.layout_version.map_or_else(
        || "absent (treated as v1, not written)".to_string(),
        |v| format!("v{v}"),
    );
    if report.is_clean() {
        writeln!(
            out,
            "verify: {} is clean ({} segment(s) CRC-valid, {} cursor(s) in range, {} DLQ record(s), layout {})",
            data_dir.display(),
            report.plan.segments,
            report.cursors.iter().filter(|(_, c)| c.in_range).count(),
            report.dlq_records,
            layout,
        )?;
        if report.plan.torn_tail_bytes > 0 {
            writeln!(
                out,
                "  note: {} torn-tail byte(s) present (not data loss; run repair to truncate)",
                report.plan.torn_tail_bytes,
            )?;
        }
        report.plan.write_notes(false, out)?;
        report.write_cursor_note(out)?;
        if report.quarantine_bytes > 0 {
            writeln!(
                out,
                "  note: {} quarantined byte(s) present in quarantine/ (forensic residue of a prior repair)",
                report.quarantine_bytes,
            )?;
        }
        return Ok(());
    }
    writeln!(
        out,
        "verify: {} has issues: {} segment(s) scanned, {} byte(s) of data loss, {} torn-tail byte(s) (not data loss), {} cursor mismatch(es), {} damaged cursor(s)",
        data_dir.display(),
        report.plan.segments,
        report.plan.data_loss_bytes,
        report.plan.torn_tail_bytes,
        report.cursor_mismatches,
        report.damaged_cursors().count(),
    )?;
    report.plan.write_events(out)?;
    for (log, c) in report.cursors.iter().filter(|(_, c)| c.is_past_end) {
        let group = if c.group.is_empty() {
            "(default)"
        } else {
            &c.group
        };
        writeln!(
            out,
            "  {}cursor group={group} committed={} is past the end of the log (cursor-vs-log mismatch)",
            log_label(log),
            c.committed,
        )?;
    }
    for (log, cursor) in report.damaged_cursors() {
        let group = if cursor.group.is_empty() {
            "(default)"
        } else {
            &cursor.group
        };
        writeln!(
            out,
            "  {}cursor group={group} {}",
            log_label(log),
            lost_position(),
        )?;
    }
    if report.are_bindings_lost {
        writeln!(
            out,
            "  {BINDINGS_FILE}: damaged, so the broker does not know which subjects are bound to which streams"
        )?;
    }
    report.plan.write_notes(false, out)?;
    report.write_cursor_note(out)?;
    report.plan.write_refusal(out)?;
    // For damaged records in a finished segment, the lines above say what to do. No repair changes a cursor.
    let what_next = if report.plan.is_refused() || report.plan.events.is_empty() {
        ""
    } else {
        "; run `ironbus repair --apply --force` to quarantine + truncate"
    };
    writeln!(
        out,
        "  read-only fsck: nothing changed{what_next} (see docs/RECOVERY.md)",
    )?;
    Ok(())
}

/// Renders the `verify` result as the single versioned `--json` object (`ironbus.cli.verify.v1`): the
/// segment tallies + per-span `events` (the same field names the loss report and `scrub` use), the
/// `cursors` array (group / committed / `in_range` / `past_end`), the `unreadable_cursors`, the `dlq_records` count,
/// the `quarantine_bytes` footprint, the `layout_version`, the `exit_code` it is about to return, and
/// `ok` (clean exit-0).
#[cfg(unix)]
fn write_verify_json(
    data_dir: &Path,
    report: &VerifyReport,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let plan = &report.plan;
    let exit_code = report.exit_code();
    write!(
        out,
        "{{\"schema\":\"ironbus.cli.verify.v{VERIFY_SCHEMA_VERSION}\",\"data_dir\":\"{}\",\"segments\":{},\"skipped_spans\":{},\"data_loss_spans\":{},\"data_loss_bytes\":{},\"torn_tail_bytes\":{},",
        escape_json(&data_dir.display().to_string()),
        plan.segments,
        plan.events.len(),
        plan.data_loss_spans,
        plan.data_loss_bytes,
        plan.torn_tail_bytes,
    )?;
    plan.write_json(out)?;
    write!(out, ",\"cursors\":[")?;
    for (n, (log, c)) in report.cursors.iter().enumerate() {
        if n > 0 {
            write!(out, ",")?;
        }
        write!(
            out,
            "{{{}\"group\":\"{}\",\"committed\":{},\"in_range\":{},\"past_end\":{}}}",
            log_json(log),
            escape_json(&c.group),
            c.committed,
            c.in_range,
            c.is_past_end,
        )?;
    }
    write!(out, "],\"cursor_mismatches\":{},", report.cursor_mismatches)?;
    write!(out, "\"unreadable_cursors\":[")?;
    for (n, (log, cursor)) in report.unreadable_cursors.iter().enumerate() {
        let comma = if n > 0 { "," } else { "" };
        write!(
            out,
            "{comma}{{{}{}}}",
            log_json(log),
            unreadable_json(cursor)
        )?;
    }
    write!(out, "],")?;
    write!(out, "\"bindings_lost\":{},", report.are_bindings_lost)?;
    write!(out, "\"dlq_records\":{},", report.dlq_records)?;
    write!(out, "\"quarantine_bytes\":{},", report.quarantine_bytes)?;
    match report.layout_version {
        Some(v) => write!(out, "\"layout_version\":{v},")?,
        None => write!(out, "\"layout_version\":null,")?,
    }
    let ok = exit_code == 0;
    writeln!(out, "\"ok\":{ok},\"exit_code\":{exit_code}}}")?;
    Ok(())
}

/// `verify` requires Unix in v1, for the same reason as `scrub`/`repair` (the on-disk store uses
/// positioned IO the Windows path does not yet implement). The stub consumes every parameter so the
/// Windows `-D warnings` build stays clean (the #99/#288 cfg(not(unix)) field-read footgun).
#[cfg(not(unix))]
fn cmd_verify(
    data_dir: &Path,
    key_file: Option<&String>,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let _ = (data_dir, key_file, json, out);
    Err(CliError::Internal(
        "ironbus verify requires a Unix host in v1: on-disk storage is Unix-only".to_string(),
    ))
}

/// Runs `scrub` (#92): a strictly READ-ONLY offline full integrity scan of the data dir, sharing the
/// recovery decode path ([`OfflineReader`]). It opens the directory read-only (which NEVER mutates
/// it: no truncation, no roll, no segment creation), computes the loss report exactly as recovery
/// would, renders the plan (human or `--json` `ironbus.cli.scrub.v1`), and maps the outcome to the
/// frozen exit scheme.
///
/// Exit mapping (the exit-code-3 gate, `docs/CLI_CONTRACT.md`):
/// - `0`: the directory is clean, OR its only skip is an expected `TornTail` brownout truncation (a
///   reported skip that is NOT data loss, per [`ReasonCode::is_data_loss`]).
/// - `3` ([`CliError::HandledCorruption`]): the scan FINISHED and found one or more real data-loss
///   spans (a corruption skip). The plan is on stdout; the code communicates the degraded finding.
/// - `2` ([`CliError::NotFound`]): the data dir is missing.
/// - `4` ([`CliError::Corrupt`]): the chain is structurally unreadable (BLOCKED, distinct from 3).
///
/// It is strictly read-only: it only opens logs with [`OfflineReader::open`], which the storage
/// crate documents (and a test here proves) never writes.
#[cfg(unix)]
fn cmd_scrub(data_dir: &Path, json: bool, out: &mut impl Write) -> Result<(), CliError> {
    let plan = ScrubPlan::scan(data_dir, |_, _| Ok(()))?;
    write_scrub_result(data_dir, &plan, json, out)?;
    // The structured result has already been written above, so the non-zero return only carries the
    // exit code.
    plan.check("scrub", false)
}

/// Runs `repair` (#92). Without `--apply` it is `scrub` re-labeled: the SAME read-only plan (open
/// read-only, compute the loss report, print what it WOULD do, change nothing). With `--apply` it
/// performs the repair, which is recovery made explicit and offline:
///
/// 1. Acquire the EXCLUSIVE data-dir lock ([`dirlock::DirLock`], the same lock `serve` holds). If a
///    broker holds it, fail fast with exit 5 ([`CliError::Unreachable`]) and change nothing, so
///    `--apply` can never race a live writer and corrupt the MANIFEST.
/// 2. Run recovery via [`Log::open`] on the log of the data directory and on every other one below it
///    that needs it. It QUARANTINES (copies to `quarantine/`, never deletes) any
///    corrupt span BEFORE it changes a segment, truncates a torn or corrupt end of the newest one,
///    and uses the atomic write-temp+fsync+rename + dir-fsync discipline for every file it rewrites.
///    Damaged records are given up, those in a finished segment as with `serve --damaged-segments accept`:
///    they stay where they are, and only the segment's footer is written (#1133).
///    It NEVER makes the data less recoverable than such a start would (it IS recovery). The data
///    dir's uid/gid/mode are preserved because
///    recovery only truncates EXISTING files in place; it never recreates the directory.
///
/// The exit mapping matches [`cmd_scrub`]; additionally an apply that races a broker is exit 5, and
/// an IO fault during apply is exit 70.
#[cfg(unix)]
fn cmd_repair(
    data_dir: &Path,
    key_file: Option<&String>,
    apply: bool,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let at_rest = selection::encryption_of(data_dir, key_file)?;
    if !apply {
        // Read-only by default: the plan, computed exactly as scrub computes it, changing nothing.
        let plan = ScrubPlan::scan(data_dir, |_, _| Ok(()))?;
        write_repair_result(data_dir, &plan, false, json, out)?;
        return plan.check("repair", false);
    }

    // `--apply`: take the EXCLUSIVE lock FIRST, so a running broker (which holds it) blocks us with a
    // fail-fast exit 5 rather than letting two writers touch one log. `prepare_data_dir` rejects a
    // non-directory path and a missing dir maps to not-found (exit 2), matching scrub. The lock is
    // released by close(2) when `_lock` drops at the end of this function (or on any early return).
    if !data_dir.exists() {
        return Err(CliError::NotFound(format!(
            "no data directory at {}",
            data_dir.display()
        )));
    }
    dirlock::prepare_data_dir(data_dir).map_err(|e| map_dir_error(&e))?;
    let _lock = dirlock::DirLock::acquire(data_dir).map_err(|e| match e {
        // A broker holding the lock is the fail-fast contention case the issue maps to exit 5
        // (unreachable): repair refuses to touch a live broker's data dir. This is the ONE place
        // `AlreadyLocked` is exit 5 rather than `serve`'s exit-70 double-open guard.
        dirlock::DirError::AlreadyLocked(_) => CliError::Unreachable(format!(
            "cannot repair {}: a broker holds its exclusive lock (stop the broker first)",
            data_dir.display()
        )),
        other => map_dir_error(&other),
    })?;

    // Recovery made explicit: `Log::open` quarantines each corrupt span (copy, not move), truncates
    // a torn or corrupt end with the atomic fsync discipline, and preserves the directory in
    // place. The default config is the documented recovery baseline (64 MiB segment cap, the default
    // quarantine budget); repair never makes the data LESS recoverable than this. A structural fault
    // maps to exit 4 (blocked), an I3 cap breach the same (recovery itself would refuse), an IO
    // fault to exit 70.
    let mut plan = ScrubPlan::default();
    let logs = find_logs(StdFs::new(data_dir.to_path_buf()));
    for (log, fs) in logs.map_err(|e| map_offline_err(data_dir, &e))? {
        let needs_every_record = needs_every_record(&log);
        let (mut headers, mut footers) = (0, 0);
        let mut refused = Vec::new();
        match OfflineReader::open_as(fs.clone(), needs_every_record) {
            // The other logs are only opened if there is something to repair.
            Ok(reader) if !log.is_empty() && !needs_repair(&reader) => {
                plan.add_reader(&log, &reader);
                continue;
            }
            Ok(reader) => {
                footers = reader.damaged_footers().count();
                headers = reader.damaged_headers().count();
                let damaged = reader.damaged().filter(|(_, refused)| *refused);
                refused.extend(damaged.map(|(range, _)| *range));
            }
            // Opening it fails in the same way, unless it is a log without anything in it.
            Err(_) => {}
        }
        let config = LogConfig {
            cut_at_damage: needs_every_record,
            damaged_segments: if needs_every_record {
                DamagedSegments::Refuse
            } else {
                DamagedSegments::Accept
            },
            ..LogConfig::default()
        };
        let clock = SystemClock::new();
        match ironbus_storage::log::Log::open_with_at_rest(fs, clock, config, at_rest.clone()) {
            Ok(recovered) => {
                let damaged = recovered.damaged().into_iter();
                plan.add(
                    &log,
                    recovered.segment_count(),
                    recovered.loss_report(),
                    damaged.map(|range| (range, refused.contains(&range))),
                );
                plan.damaged_headers += headers;
                plan.damaged_footers += footers;
            }
            Err(e) => plan.add_unreadable(data_dir, &log, &e)?,
        }
    }
    write_repair_result(data_dir, &plan, true, json, out)?;
    plan.check("repair", true)
}

/// Whether opening the log would drop something or write a header or footer again.
#[cfg(unix)]
fn needs_repair<F: Filesystem>(reader: &OfflineReader<F>) -> bool {
    !reader.loss_report().is_empty()
        || reader.damaged_headers().next().is_some()
        || reader.damaged_footers().next().is_some()
}

/// Whether the log at the path `log` is the one that all named streams share. The broker opens it with
/// [`LogConfig::cut_at_damage`], and no record in it can be given up, so the broker refuses damage in it with
/// `--damaged-segments accept` too.
#[cfg(unix)]
fn needs_every_record(log: &str) -> bool {
    log == SHARED_WAL_SUBDIR
}

/// The structured plan a `scrub`/`repair` run produces: how many segments of all logs of the data directory it
/// scanned, and the loss that opening them would report, split into the data-loss total (corruption, the exit-3
/// trigger) and the torn-tail total (a reported skip that is NOT data loss). Built from the recovery
/// [`LossReport`]s so the offline plan and the broker's next-start recovery agree on every span.
#[cfg(unix)]
#[derive(Default)]
struct ScrubPlan {
    /// How many segments the scan walked.
    segments: usize,
    /// The total bytes of real DATA loss ([`LossEvent::is_data_loss`]).
    data_loss_bytes: u64,
    /// The total bytes of torn/unsynced tail skipped (a reported skip, NOT data loss).
    torn_tail_bytes: u64,
    /// The number of spans that are real data loss (corruption skips), the exit-3 trigger. Not the bytes,
    /// because the records of a file that was cut off have none left.
    data_loss_spans: usize,
    /// Every skip span (corruption + torn tail).
    events: Vec<ScrubEvent>,
    /// How many damaged records were given up earlier. There is nothing left to do about them.
    given_up: u64,
    /// How many segments have a damaged header that follows from the rest of the log.
    damaged_headers: usize,
    /// How many segments have a damaged footer, but only intact records.
    damaged_footers: usize,
    /// The logs that could not be read.
    unreadable: Vec<UnreadableLog>,
}

/// A log that a [`ScrubPlan`] says nothing else about.
#[cfg(unix)]
struct UnreadableLog {
    /// As in [`ScrubEvent::log`].
    log: String,
    /// Why it could not be read.
    message: String,
    /// Whether that is because its files are damaged. A newer version can also have written them.
    is_damaged: bool,
}

/// One loss span in a [`ScrubPlan`], flattened from a [`ironbus_storage::loss::LossEvent`] for
/// rendering (the log, the segment, the byte span, the reason label, and whether it counts as data loss).
#[cfg(unix)]
struct ScrubEvent {
    /// The directory of the log relative to the data directory. Empty for the log of the default stream.
    log: String,
    segment_id: u64,
    start: u64,
    end: u64,
    reason: &'static str,
    is_data_loss: bool,
    /// The first and the last of the damaged records, unless it is a tail that the log is cut off at.
    offsets: Option<(u64, u64)>,
    /// Whether they keep the broker from starting until somebody gives them up.
    is_refused: bool,
}

#[cfg(unix)]
impl ScrubPlan {
    /// Reads every log of a data directory and changes nothing. `each` gets each one that can be read.
    fn scan(
        data_dir: &Path,
        mut each: impl FnMut(&str, &OfflineReader<StdFs>) -> Result<(), StorageError>,
    ) -> Result<ScrubPlan, CliError> {
        let mut plan = ScrubPlan::default();
        let logs = find_logs(StdFs::read_only(data_dir.to_path_buf()));
        for (log, fs) in logs.map_err(|e| map_offline_err(data_dir, &e))? {
            let read = OfflineReader::open_as(fs, needs_every_record(&log)).and_then(|reader| {
                each(&log, &reader)?;
                plan.add_reader(&log, &reader);
                Ok(())
            });
            if let Err(e) = read {
                plan.add_unreadable(data_dir, &log, &e)?;
            }
        }
        Ok(plan)
    }

    fn add_reader(&mut self, log: &str, reader: &OfflineReader<StdFs>) {
        let damaged = reader.damaged();
        self.add(
            log,
            reader.segment_ids().len(),
            reader.loss_report(),
            damaged.map(|(range, is_refused)| (*range, is_refused)),
        );
        self.damaged_headers += reader.damaged_headers().count();
        self.damaged_footers += reader.damaged_footers().count();
    }

    /// Adds what was found in one log. `damaged` says of each run of damaged records whether the broker refuses
    /// to start because of it. A torn-tail-only report leaves `data_loss_spans == 0` (exit 0) while any
    /// corruption span trips the exit-3 total.
    fn add(
        &mut self,
        log: &str,
        segments: usize,
        report: &LossReport,
        damaged: impl Iterator<Item = (DamagedRange, bool)>,
    ) {
        let mut damaged: std::collections::BTreeMap<(u64, u64), (DamagedRange, bool)> = damaged
            .map(|damaged| ((damaged.0.segment_id, damaged.0.start_byte), damaged))
            .collect();
        for e in &report.events {
            let range = damaged.remove(&(e.segment_id, e.byte_offset_start));
            let is_data_loss = e.is_data_loss();
            self.data_loss_spans += usize::from(is_data_loss);
            self.events.push(ScrubEvent {
                log: log.to_string(),
                segment_id: e.segment_id,
                start: e.byte_offset_start,
                end: e.byte_offset_end,
                reason: e.reason_code.metric_label(),
                is_data_loss,
                offsets: range.map(|(range, _)| (range.from, range.to.saturating_sub(1))),
                is_refused: range.is_some_and(|(_, is_refused)| is_refused),
            });
        }
        self.segments += segments;
        self.data_loss_bytes += report.data_loss_bytes();
        self.torn_tail_bytes += report
            .total_bytes_skipped()
            .saturating_sub(report.data_loss_bytes());
        // The report only has the ones that nobody has given up yet.
        let given_up = damaged.values().map(|(range, _)| range.records);
        self.given_up += given_up.sum::<u64>();
    }

    /// Notes down a log that cannot be read because it is damaged. Any other error ends the command.
    fn add_unreadable(
        &mut self,
        data_dir: &Path,
        log: &str,
        error: &StorageError,
    ) -> Result<(), CliError> {
        match map_offline_err(&data_dir.join(log), error) {
            CliError::Corrupt(mut message) => {
                if matches!(error, StorageError::BlankLog) && !needs_every_record(log) {
                    message.push_str(
                        "; if this log was never used, begin it anew with `ironbus repair --apply --force`. \
                         Otherwise restore it from a backup",
                    );
                }
                self.unreadable.push(UnreadableLog {
                    log: log.to_string(),
                    message,
                    is_damaged: error.is_damage(),
                });
            }
            other => return Err(other),
        }
        Ok(())
    }

    fn is_unreadable(&self, log: &str) -> bool {
        self.unreadable
            .iter()
            .any(|unreadable| unreadable.log == log)
    }

    /// Whether the scan has found that the broker cannot open the log at the path `log`.
    fn is_missing_records(&self, log: &str) -> bool {
        self.is_unreadable(log) || self.events.iter().any(|e| e.is_refused && e.log == log)
    }

    /// `true` if the scan found nothing to report (a clean directory).
    fn is_clean(&self) -> bool {
        self.events.is_empty() && self.unreadable.is_empty()
    }

    /// 4 if a log could not be read. Else 3 ONLY for real data loss; a torn-tail-only result stays 0 (the
    /// loss-report data-loss boundary, the same one recovery and the quarantine store use).
    fn exit_code(&self) -> u8 {
        if !self.unreadable.is_empty() {
            EXIT_CORRUPT
        } else if self.data_loss_spans > 0 {
            EXIT_HANDLED_CORRUPTION
        } else {
            0
        }
    }

    fn check_unreadable(&self) -> Result<(), CliError> {
        match self.unreadable.first() {
            Some(log) => Err(CliError::Corrupt(log.message.clone())),
            None => Ok(()),
        }
    }

    /// The error that carries the exit code, if it is not 0.
    fn check(&self, command: &str, applied: bool) -> Result<(), CliError> {
        self.check_unreadable()?;
        if self.data_loss_spans > 0 {
            return Err(CliError::HandledCorruption(self.summary(command, applied)));
        }
        Ok(())
    }

    /// A one-line informational summary for the [`CliError::HandledCorruption`] message (exit 3) and
    /// the human stdout line. `applied` distinguishes a repair that quarantined-and-truncated from a
    /// scrub/plan that only reported.
    fn summary(&self, command: &str, applied: bool) -> String {
        let verb = if applied {
            "quarantined"
        } else {
            "would quarantine"
        };
        format!(
            "{command} {verb} {} corrupt span(s), {} byte(s) of data loss ({} torn-tail byte(s) excluded)",
            self.data_loss_spans, self.data_loss_bytes, self.torn_tail_bytes,
        )
    }

    /// One indented line per span and per log that could not be read.
    fn write_events(&self, out: &mut impl Write) -> Result<(), CliError> {
        for e in &self.events {
            let kind = if e.is_data_loss {
                "data-loss"
            } else if e.start < e.end {
                "torn-tail (no data loss)"
            } else {
                "unfinished segment (no data loss)"
            };
            write!(
                out,
                "  {}segment {} bytes [{}, {}) reason={} {kind}",
                log_label(&e.log),
                e.segment_id,
                e.start,
                e.end,
                e.reason,
            )?;
            if let Some((first, last)) = e.offsets {
                write!(out, " offsets {first} to {last}")?;
            }
            if e.is_refused {
                write!(out, " (in a finished segment)")?;
            }
            writeln!(out)?;
        }
        for log in &self.unreadable {
            writeln!(out, "  cannot be read: {}", log.message)?;
        }
        Ok(())
    }

    /// What is worth knowing although nothing has to be done about it. `applied` is whether the repair is done.
    fn write_notes(&self, applied: bool, out: &mut impl Write) -> Result<(), CliError> {
        if self.given_up > 0 {
            writeln!(
                out,
                "  note: {} damaged record(s) were given up earlier",
                self.given_up,
            )?;
        }
        let what_next = if applied {
            "they have been written again"
        } else {
            "the next start writes them again"
        };
        for (what, count) in [
            ("header", self.damaged_headers),
            ("footer", self.damaged_footers),
        ] {
            if count > 0 {
                writeln!(
                    out,
                    "  note: {count} segment {what}(s) are damaged, which costs no record; {what_next}"
                )?;
            }
        }
        Ok(())
    }

    /// Whether there are damaged records that the broker does not accept unless it is told to.
    fn is_refused(&self) -> bool {
        self.events.iter().any(|e| e.is_refused)
    }

    /// Whether the broker does not start because of them. In a log of a named stream they only make that stream
    /// unavailable.
    fn is_start_refused(&self) -> bool {
        self.events
            .iter()
            .any(|e| e.is_refused && stream_of_log(&e.log).is_none())
    }

    /// The named streams that the broker cannot serve with what was found.
    fn unavailable_streams(&self) -> std::collections::BTreeSet<String> {
        let refused = self.events.iter().filter(|e| e.is_refused).map(|e| &e.log);
        let damaged = self.unreadable.iter().filter(|log| log.is_damaged);
        refused
            .chain(damaged.map(|log| &log.log))
            .filter_map(|log| stream_of_log(log))
            .collect()
    }

    /// What the broker cannot do with what was found, and what to do about it.
    fn write_refusal(&self, out: &mut impl Write) -> Result<(), CliError> {
        let refused = self.events.iter().filter(|e| e.is_refused);
        let (needed, others): (Vec<_>, Vec<_>) = refused.partition(|e| needs_every_record(&e.log));
        if others.iter().any(|e| stream_of_log(&e.log).is_none()) {
            writeln!(
                out,
                "  the broker does not start while there are damaged records in a finished segment"
            )?;
        }
        for stream in self.unavailable_streams() {
            writeln!(
                out,
                "  the stream {stream:?} is not available while its files are damaged"
            )?;
        }
        if !others.is_empty() {
            writeln!(
                out,
                "  restore the segment with the damaged records from a backup, or give them up and keep all others: \
                 `ironbus repair --apply --force`, or start once with `ironbus serve --damaged-segments accept`",
            )?;
        }
        if let Some(e) = needed.first() {
            writeln!(
                out,
                "  the broker needs every record of the log in {}, so the damaged ones cannot be given up. Restore \
                 the segment from a backup",
                e.log,
            )?;
        }
        Ok(())
    }

    /// The members that `scrub`, `repair` and `verify` have in common, from `events` on.
    fn write_json(&self, out: &mut impl Write) -> Result<(), CliError> {
        write!(out, "\"events\":[")?;
        for (n, e) in self.events.iter().enumerate() {
            let comma = if n > 0 { "," } else { "" };
            write!(
                out,
                "{comma}{{{}\"segment\":{},\"start\":{},\"end\":{},\"reason\":\"{}\",\"data_loss\":{}",
                log_json(&e.log),
                e.segment_id,
                e.start,
                e.end,
                e.reason,
                e.is_data_loss,
            )?;
            if let Some((first, last)) = e.offsets {
                write!(out, ",\"first_offset\":{first},\"last_offset\":{last}")?;
            }
            write!(out, "}}")?;
        }
        write!(out, "],\"unreadable\":[")?;
        for (n, unreadable) in self.unreadable.iter().enumerate() {
            let comma = if n > 0 { "," } else { "" };
            write!(
                out,
                "{comma}{{{}\"error\":\"{}\"}}",
                log_json(&unreadable.log),
                escape_json(&unreadable.message),
            )?;
        }
        let unavailable: Vec<_> = self
            .unavailable_streams()
            .iter()
            .map(|stream| format!("\"{}\"", escape_json(stream)))
            .collect();
        write!(
            out,
            "],\"given_up_records\":{},\"damaged_headers\":{},\"damaged_footers\":{},\"start_refused\":{},\"unavailable_streams\":[{}]",
            self.given_up,
            self.damaged_headers,
            self.damaged_footers,
            self.is_start_refused(),
            unavailable.join(","),
        )?;
        Ok(())
    }
}

/// The name of the stream that the log at the path `log` belongs to, if the path has one.
#[cfg(unix)]
fn stream_of_log(log: &str) -> Option<String> {
    use ironbus_storage::layout::{
        PARTITIONED_STREAMS_SUBDIR, PRIORITY_STREAMS_SUBDIR, STREAMS_SUBDIR,
    };
    let mut dirs = log.split('/');
    let parent = dirs.next()?;
    [
        STREAMS_SUBDIR,
        PARTITIONED_STREAMS_SUBDIR,
        PRIORITY_STREAMS_SUBDIR,
    ]
    .contains(&parent)
    .then(|| ironbus_storage::naming::parse_stream_subdir_name(dirs.next()?))?
}

/// Names a log in front of what a line says about it. Nothing for the log of the default stream.
#[cfg(unix)]
fn log_label(log: &str) -> String {
    match stream_of_log(log) {
        _ if log.is_empty() => String::new(),
        Some(stream) => format!("stream {stream:?} in {log}: "),
        None => format!("log in {log}: "),
    }
}

/// The same as the first members of a JSON object, with a comma behind them.
#[cfg(unix)]
fn log_json(log: &str) -> String {
    match stream_of_log(log) {
        _ if log.is_empty() => String::new(),
        Some(stream) => format!(
            "\"log\":\"{}\",\"stream\":\"{}\",",
            escape_json(log),
            escape_json(&stream),
        ),
        None => format!("\"log\":\"{}\",", escape_json(log)),
    }
}

/// What a damaged cursor checkpoint means, for people.
#[cfg(unix)]
fn lost_position() -> &'static str {
    "is damaged: its position is lost, and it gets all messages again unless \
     `ironbus admin consumer-reset` sets one"
}

/// The members of the JSON object for a cursor that cannot be read.
#[cfg(unix)]
fn unreadable_json(cursor: &UnreadableCursor) -> String {
    format!(
        "\"group\":\"{}\",\"damaged\":{}",
        escape_json(&cursor.group),
        cursor.is_damaged
    )
}

/// Writes the `scrub` result: the human plan (or the `ironbus.cli.scrub.v1` `--json` object). The
/// JSON object is emitted on EVERY exit path (clean exit 0 AND the exit-3 data-loss path), per the
/// `--json` contract, carrying the `exit_code` it is about to return.
#[cfg(unix)]
fn write_scrub_result(
    data_dir: &Path,
    plan: &ScrubPlan,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let exit_code = plan.exit_code();
    if json {
        write_plan_json(
            out,
            "ironbus.cli.scrub",
            SCRUB_SCHEMA_VERSION,
            data_dir,
            plan,
            None,
            exit_code,
        )
    } else {
        write_plan_human(out, "scrub", data_dir, plan, None)
    }
}

/// Writes the `repair` result: the human plan (or the `ironbus.cli.repair.v1` `--json` object),
/// labeling whether `--apply` mutated the directory. `applied=false` is the read-only plan (what it
/// WOULD do); `applied=true` reports what it DID (quarantined and truncated under the lock).
#[cfg(unix)]
fn write_repair_result(
    data_dir: &Path,
    plan: &ScrubPlan,
    applied: bool,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let exit_code = plan.exit_code();
    if json {
        write_plan_json(
            out,
            "ironbus.cli.repair",
            REPAIR_SCHEMA_VERSION,
            data_dir,
            plan,
            Some(applied),
            exit_code,
        )
    } else {
        write_plan_human(out, "repair", data_dir, plan, Some(applied))
    }
}

/// Renders a scrub/repair plan as a human report: a header line (clean or a damage count), then one
/// indented line per span, then for `repair` an applied/plan line. Wording is NOT a stability
/// contract (only `--json` is); a script should pass `--json` and key off `schema`.
#[cfg(unix)]
fn write_plan_human(
    out: &mut impl Write,
    command: &str,
    data_dir: &Path,
    plan: &ScrubPlan,
    applied: Option<bool>,
) -> Result<(), CliError> {
    if plan.is_clean() {
        writeln!(
            out,
            "{command}: {} is clean ({} segment(s) scanned, no corruption or torn tail)",
            data_dir.display(),
            plan.segments,
        )?;
        plan.write_notes(applied == Some(true), out)?;
        if let Some(false) = applied {
            writeln!(
                out,
                "  nothing to repair (read-only plan; pass --apply to act)"
            )?;
        }
        return Ok(());
    }
    writeln!(
        out,
        "{command}: {} segment(s) scanned, {} skip span(s): {} byte(s) of data loss, {} torn-tail byte(s) (not data loss)",
        plan.segments,
        plan.events.len(),
        plan.data_loss_bytes,
        plan.torn_tail_bytes,
    )?;
    plan.write_events(out)?;
    plan.write_notes(applied == Some(true), out)?;
    if applied != Some(true) {
        plan.write_refusal(out)?;
    }
    match applied {
        None => {}
        Some(true) => {
            writeln!(
                out,
                "  applied: quarantined the corrupt span(s) to quarantine/ and truncated a torn or corrupt end",
            )?;
            if plan.events.iter().any(|e| e.offsets.is_some()) {
                writeln!(
                    out,
                    "  gave up the damaged records: the broker starts without them",
                )?;
            }
        }
        Some(false) => {
            writeln!(
                out,
                "  read-only plan: --apply would quarantine the corrupt span(s) to quarantine/, truncate a torn or corrupt end and give up the damaged records (nothing changed)",
            )?;
        }
    }
    Ok(())
}

/// Renders a scrub/repair plan as the single versioned `--json` result object
/// (`ironbus.cli.<command>.vN`). It carries the `schema`, the source `data_dir`, the segment count,
/// the skip/data-loss/torn-tail tallies, the per-span `events` array (the same field names as the
/// `ironbus.loss-report.v1` events so the CLI and recovery agree), the `exit_code` it is about to
/// return, and `ok` (true only on a clean exit-0 run). `repair` additionally carries `applied`.
#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
fn write_plan_json(
    out: &mut impl Write,
    schema_command: &str,
    schema_version: u32,
    data_dir: &Path,
    plan: &ScrubPlan,
    applied: Option<bool>,
    exit_code: u8,
) -> Result<(), CliError> {
    write!(
        out,
        "{{\"schema\":\"{schema_command}.v{schema_version}\",\"data_dir\":\"{}\",\"segments\":{},\"skipped_spans\":{},\"data_loss_spans\":{},\"data_loss_bytes\":{},\"torn_tail_bytes\":{},",
        escape_json(&data_dir.display().to_string()),
        plan.segments,
        plan.events.len(),
        plan.data_loss_spans,
        plan.data_loss_bytes,
        plan.torn_tail_bytes,
    )?;
    if let Some(applied) = applied {
        write!(out, "\"applied\":{applied},")?;
    }
    plan.write_json(out)?;
    let ok = exit_code == 0;
    writeln!(out, ",\"ok\":{ok},\"exit_code\":{exit_code}}}")?;
    Ok(())
}

/// `scrub`/`repair` require Unix in v1 (the on-disk storage uses positioned IO the Windows path does
/// not yet implement), matching `serve`/`peek`/`dump`. The non-Unix stub consumes every parameter so
/// the Windows `-D warnings` build stays clean (the #99/#288 cfg(not(unix)) field-read footgun).
#[cfg(not(unix))]
fn cmd_scrub(data_dir: &Path, json: bool, out: &mut impl Write) -> Result<(), CliError> {
    let _ = (data_dir, json, out);
    Err(CliError::Internal(
        "ironbus scrub requires a Unix host in v1: on-disk storage is Unix-only".to_string(),
    ))
}

/// `repair` requires Unix in v1, for the same reason as `scrub` (and the exclusive `flock(2)` lock
/// and atomic `rename(2)` recovery discipline are POSIX). The stub consumes every parameter.
#[cfg(not(unix))]
fn cmd_repair(
    data_dir: &Path,
    key_file: Option<&String>,
    apply: bool,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let _ = (data_dir, key_file, apply, json, out);
    Err(CliError::Internal(
        "ironbus repair requires a Unix host in v1: on-disk storage is Unix-only".to_string(),
    ))
}

/// Takes the exclusive data-dir lock the way `repair --apply` does, so an offline mutating admin
/// verb (#299) can never race a LIVE broker: a running broker holds the lock, so this fails fast
/// with exit 5 and changes nothing (the broker-stopped contract). A missing dir is exit 2, a
/// non-directory or unwritable path the usual `map_dir_error` mapping. Returns the held lock, kept
/// alive for the caller's mutation and released by `close(2)` on drop.
#[cfg(unix)]
fn lock_stopped_broker(data_dir: &Path, verb: &str) -> Result<dirlock::DirLock, CliError> {
    if !data_dir.exists() {
        return Err(CliError::NotFound(format!(
            "no data directory at {}",
            data_dir.display()
        )));
    }
    dirlock::prepare_data_dir(data_dir).map_err(|e| map_dir_error(&e))?;
    dirlock::DirLock::acquire(data_dir).map_err(|error| map_lock_err(data_dir, verb, &error))
}

#[cfg(unix)]
fn map_lock_err(data_dir: &Path, verb: &str, error: &dirlock::DirError) -> CliError {
    match error {
        dirlock::DirError::AlreadyLocked(_) => CliError::Unreachable(format!(
            "cannot {verb} {}: a broker holds its exclusive lock (stop the broker first)",
            data_dir.display()
        )),
        other => map_dir_error(other),
    }
}

// ---------------------------------------------------------------------------
// backup / restore (#607): a point-consistent snapshot of the log + cursors +
// DLQ, and a fail-closed restore. Offline data-dir ops reusing the
// broker-stopped, exclusive-lock discipline. The flag parsers are
// cross-platform; the data-dir mutation is Unix-gated (the on-disk storage and
// the `flock(2)` lock are POSIX), with non-unix stubs of IDENTICAL signatures.
// ---------------------------------------------------------------------------

/// The `--json` result schema version of `backup` (`ironbus.cli.backup.vN`, `docs/CLI_CONTRACT.md`).
/// Append-only: an additive field is no bump; a rename/removal bumps.
#[cfg(unix)]
const BACKUP_SCHEMA_VERSION: u32 = 1;
/// The `--json` result schema version of `restore` (`ironbus.cli.restore.vN`). Same bump rule.
#[cfg(unix)]
const RESTORE_SCHEMA_VERSION: u32 = 1;

/// Parses and runs `backup` (#607): the OFFLINE point-consistent snapshot. It captures a STOPPED
/// broker's `--data-dir` (the log + the consumer cursors + the DLQ, and every other durable artifact)
/// into a backup directory tree at `--out`, under the same exclusive data-dir lock `serve` holds, so
/// the on-disk state is a single consistent point and the backup can never race a live writer.
///
/// # Errors
/// [`CliError::Usage`] for a bad flag or a missing `--data-dir`/`--out`; [`CliError::NotFound`] (exit
/// 2) if the data dir is absent; [`CliError::Unreachable`] (exit 5) if a broker holds the lock;
/// [`CliError::Corrupt`] (exit 4) if the source chain is unreadable; [`CliError::Internal`] (exit 70)
/// on an IO fault.
fn run_backup(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut data_dir: Option<String> = None;
    let mut backup_out: Option<String> = None;
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--out" => backup_out = Some(take_value("--out", args, &mut i)?),
            "--json" => {
                json = true;
                i += 1;
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!("unknown flag `{flag}` for backup")));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "backup takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let data_dir = data_dir
        .ok_or_else(|| CliError::Usage("backup requires `--data-dir <dir>`".to_string()))?;
    let backup_out = backup_out
        .ok_or_else(|| CliError::Usage("backup requires `--out <backup-dir>`".to_string()))?;
    cmd_backup(Path::new(&data_dir), Path::new(&backup_out), json, out)
}

/// Parses and runs `restore` (#607): the OFFLINE fail-closed restore. It validates a `--from` backup
/// WHOLE (the manifest version + every file's CRC32C/length) and materializes a `--data-dir` from it,
/// under the exclusive lock on the target. A corrupt/incomplete/wrong-version backup is rejected with
/// nothing written; a non-empty target is refused without `--force`. With `--cluster-id`, the target is
/// the data directory of that node, and a new cluster begins with what is in the backup.
///
/// # Errors
/// [`CliError::Usage`] for a bad flag, a missing `--from`/`--data-dir`, an untrustworthy backup, or a
/// non-empty target without `--force`; [`CliError::NotFound`] (exit 2) if the backup is absent;
/// [`CliError::Unreachable`] (exit 5) if a broker holds the target's lock; [`CliError::Internal`]
/// (exit 70) on an IO fault.
fn run_restore(args: &[String], out: &mut impl Write) -> Result<(), CliError> {
    let mut from: Option<String> = None;
    let mut data_dir: Option<String> = None;
    let mut node: Option<u64> = None;
    let mut force = false;
    let mut json = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--from" => from = Some(take_value("--from", args, &mut i)?),
            "--data-dir" => data_dir = Some(take_value("--data-dir", args, &mut i)?),
            "--cluster-id" => node = Some(take_number("--cluster-id", args, &mut i)?),
            "--force" | "--yes" => {
                force = true;
                i += 1;
            }
            "--json" => {
                json = true;
                i += 1;
            }
            flag if flag.starts_with("--") => {
                return Err(CliError::Usage(format!(
                    "unknown flag `{flag}` for restore"
                )));
            }
            other => {
                return Err(CliError::Usage(format!(
                    "restore takes no positional arguments, got `{other}`"
                )));
            }
        }
    }
    let from =
        from.ok_or_else(|| CliError::Usage("restore requires `--from <backup-dir>`".to_string()))?;
    let data_dir = data_dir
        .ok_or_else(|| CliError::Usage("restore requires `--data-dir <dir>`".to_string()))?;
    if node == Some(0) {
        let text = "the nodes of a cluster have the numbers from 1 on (`--cluster-id`)";
        return Err(CliError::Usage(text.to_owned()));
    }
    cmd_restore(
        Path::new(&from),
        Path::new(&data_dir),
        node,
        force,
        json,
        out,
    )
}

/// Maps a storage [`ironbus_storage::admin::BackupError`] onto the frozen CLI exit-code scheme: a
/// fail-closed validation rejection (invalid/corrupt/wrong-version backup) or a non-empty target is a
/// USAGE error (exit 1, the operator handed a bad backup or an unforced clobber), and a storage fault
/// is classified exactly as the read-only offline verbs classify it (missing dir -> 2, corrupt chain
/// -> 4, IO fault -> 70). `from` is the directory that was read, `to` the one that was written.
#[cfg(unix)]
fn map_backup_err(from: &Path, to: &Path, e: ironbus_storage::admin::BackupError) -> CliError {
    use ironbus_storage::admin::BackupError;
    let to = to.display();
    match e {
        BackupError::InvalidManifest(_)
        | BackupError::IncompatibleVersion { .. }
        | BackupError::CorruptBackup(_)
        | BackupError::BackupExists
        | BackupError::TargetNotEmpty(_) => CliError::Usage(e.to_string()),
        BackupError::Log { path, error } => map_offline_err(&from.join(path), &error),
        BackupError::Storage(e) => map_offline_err(from, &e),
        BackupError::Write(StorageError::Io(e)) => CliError::Internal(format!("writing {to}: {e}")),
        BackupError::Write(e) => CliError::Internal(format!("writing {to}: {e}")),
    }
}

/// Whether `path` is the directory `dir`, or is somewhere in it. It does not have to exist yet.
#[cfg(unix)]
fn is_inside(path: &Path, dir: &Path) -> bool {
    let Ok(dir) = std::fs::canonicalize(dir) else {
        return false;
    };
    let mut existing = path.ancestors().filter_map(|path| {
        let is_here = path.as_os_str().is_empty();
        std::fs::canonicalize(if is_here { Path::new(".") } else { path }).ok()
    });
    existing.next().is_some_and(|path| path.starts_with(dir))
}

/// Runs `backup` (#607): takes the exclusive lock on the data directory (exit 5 if a broker is running, because its files change all the
/// time), prepares the `--out` directory, and copies everything into it with [`ironbus_storage::admin::snapshot_data_dir`].
///
/// The files of a node of a cluster can lack something that is only in its log. So the backup has the changes from there, too.
#[cfg(unix)]
fn cmd_backup(
    data_dir: &Path,
    backup_out: &Path,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    // Take the SOURCE lock FIRST so a running broker blocks the backup (exit 5) before any read: a
    // live writer's data dir is not a consistent point.
    if !data_dir.exists() {
        return Err(CliError::NotFound(format!(
            "no data directory at {}",
            data_dir.display()
        )));
    }
    // These can be the files of a node of a cluster, which holds a lock on the directory above them.
    let of_a_node = node_dir::node_of(data_dir);
    let whole = of_a_node.as_deref().unwrap_or(data_dir);
    let lock = dirlock::DirLock::acquire_to_read(whole);
    let _lock = lock.map_err(|error| map_lock_err(whole, "back up", &error))?;
    // Every backup would have all earlier ones in it, and a restore would delete them.
    if is_inside(backup_out, whole) {
        return Err(CliError::Usage(format!(
            "the backup must be outside of the data directory, but {} is in {}",
            backup_out.display(),
            whole.display()
        )));
    }
    let (files, last) = if let Some(node) = &of_a_node {
        let found = offline::find(&StdFs::read_only(node.clone()));
        let found = found.map_err(|error| map_files_err(node, &error))?;
        (found.files, found.last)
    } else {
        let files = StdFs::read_only(data_dir.to_path_buf());
        (Overlay::new(Some(files)), None)
    };
    // Prepare the destination directory (create at 0700 if absent, reject a non-directory / unwritable
    // path) so the snapshot writes into a real, owner-only directory.
    dirlock::prepare_data_dir(backup_out).map_err(|e| map_dir_error(&e))?;
    let dst = StdFs::new(backup_out.to_path_buf());
    let outcome = ironbus_storage::admin::snapshot_data_dir(&files, &dst)
        .map_err(|e| map_backup_err(data_dir, backup_out, e))?;
    write_backup_result(data_dir, backup_out, &outcome, last, json, out)
}

/// Maps why nobody can say what the node with the data directory `node` has.
#[cfg(unix)]
fn map_files_err(node: &Path, error: &offline::FilesError) -> CliError {
    use offline::FilesError;
    let at = node.display();
    match error {
        FilesError::Log(RaftLogError::Storage(error)) => {
            map_offline_err(&node.join(RAFT_DIR), error)
        }
        FilesError::Files(error) if error.kind() != io::ErrorKind::InvalidData => {
            CliError::Internal(format!("reading {at}: {error}"))
        }
        FilesError::Nothing => CliError::NotFound(format!("nothing at {at}: {error}")),
        FilesError::Log(_)
        | FilesError::Files(_)
        | FilesError::Incomplete
        | FilesError::LogIsGone => {
            CliError::Corrupt(format!("cannot use the files at {at}: {error}"))
        }
    }
}

/// Writes the `backup` result: the human lines or the versioned `ironbus.cli.backup.v1` `--json`
/// object (exit 0 on success). `last` is the last entry in the log of a node.
#[cfg(unix)]
fn write_backup_result(
    data_dir: &Path,
    backup_out: &Path,
    outcome: &ironbus_storage::admin::BackupOutcome,
    last: Option<EntryId>,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    if json {
        let last = last.map(|last| format!("\"term\":{},\"change\":{},", last.term, last.index));
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.backup.v{BACKUP_SCHEMA_VERSION}\",\"data_dir\":\"{}\",\"out\":\"{}\",\"files\":{},\"bytes\":{},\"durable_head\":{},\"earliest_retained\":{},\"cursors\":{},\"dlq_records\":{},{}\"ok\":true,\"exit_code\":0}}",
            escape_json(&data_dir.display().to_string()),
            escape_json(&backup_out.display().to_string()),
            outcome.files,
            outcome.bytes,
            outcome.durable_head,
            outcome.earliest_retained,
            outcome.cursors,
            outcome.dlq_records,
            last.unwrap_or_default(),
        )?;
    } else {
        writeln!(
            out,
            "backup: captured {} file(s) ({} byte(s)) from {} to {} (durable range [{}, {}], {} cursor(s), {} DLQ record(s))",
            outcome.files,
            outcome.bytes,
            data_dir.display(),
            backup_out.display(),
            outcome.earliest_retained,
            outcome.durable_head,
            outcome.cursors,
            outcome.dlq_records,
        )?;
        if let Some(EntryId { index, term }) = last {
            writeln!(
                out,
                "backup: the last change of this node has the number {index}, and is from term {term}"
            )?;
        }
    }
    Ok(())
}

/// Runs `restore` (#607): validate the `--from` backup and materialize the `--data-dir` from it,
/// fail-closed. It takes the EXCLUSIVE lock on the TARGET (exit 5 if a broker holds it — never restore
/// under a live broker), then calls [`ironbus_storage::admin::restore_data_dir`], which validates the
/// whole backup (manifest version + every file's CRC) BEFORE writing a byte and refuses a non-empty
/// target without `--force`. After this the target PASSES `verify`. For a `node` of a new cluster, it does
/// the same with [`ironbus_server::replicated::restore::restore`].
#[cfg(unix)]
fn cmd_restore(
    from: &Path,
    data_dir: &Path,
    node: Option<u64>,
    force: bool,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    // The backup must exist (a missing --from is not-found, exit 2). The backup itself is validated by
    // the storage op; here we only surface a missing path early with the right exit code.
    if !from.exists() {
        return Err(CliError::NotFound(format!(
            "no backup at {}",
            from.display()
        )));
    }
    // With `--force`, the restore deletes what is in the data directory. That must not be the backup.
    if is_inside(from, data_dir) || is_inside(data_dir, from) {
        return Err(CliError::Usage(format!(
            "the backup and the data directory must not be in each other, because a restore deletes what was in the data \
             directory: {}, {}",
            from.display(),
            data_dir.display()
        )));
    }
    // Prepare + lock the TARGET data dir (create at 0700 if absent). The lock blocks a running broker
    // from being restored over (exit 5); the prepare makes the target a real, writable directory.
    let _lock = lock_stopped_broker_create(data_dir, "restore into")?;
    let backup_fs = StdFs::read_only(from.to_path_buf());
    let dst = StdFs::new(data_dir.to_path_buf());
    let outcome = match node {
        Some(node) => ironbus_server::replicated::restore::restore(&backup_fs, &dst, node, force),
        None => ironbus_storage::admin::restore_data_dir(&backup_fs, &dst, force),
    };
    let outcome = outcome.map_err(|e| map_backup_err(from, data_dir, e))?;
    write_restore_result(from, data_dir, node, &outcome, json, out)
}

/// Like [`lock_stopped_broker`] but for a target that may not yet exist: it PREPARES (creates at 0700)
/// the data dir before locking, so a restore can materialize into a fresh path. A running broker on an
/// EXISTING target still blocks with exit 5 (the lock), so a restore never clobbers a live broker.
#[cfg(unix)]
fn lock_stopped_broker_create(data_dir: &Path, verb: &str) -> Result<dirlock::DirLock, CliError> {
    dirlock::prepare_data_dir(data_dir).map_err(|e| map_dir_error(&e))?;
    dirlock::DirLock::acquire(data_dir).map_err(|error| map_lock_err(data_dir, verb, &error))
}

/// Writes the `restore` result: the human line or the versioned `ironbus.cli.restore.v1` `--json`
/// object (exit 0 on success).
#[cfg(unix)]
fn write_restore_result(
    from: &Path,
    data_dir: &Path,
    node: Option<u64>,
    outcome: &ironbus_storage::admin::RestoreOutcome,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    if json {
        let node = node.map_or(String::new(), |node| format!("\"cluster_id\":{node},"));
        writeln!(
            out,
            "{{\"schema\":\"ironbus.cli.restore.v{RESTORE_SCHEMA_VERSION}\",\"from\":\"{}\",\"data_dir\":\"{}\",{node}\"files\":{},\"bytes\":{},\"durable_head\":{},\"earliest_retained\":{},\"cursors\":{},\"dlq_records\":{},\"ok\":true,\"exit_code\":0}}",
            escape_json(&from.display().to_string()),
            escape_json(&data_dir.display().to_string()),
            outcome.files,
            outcome.bytes,
            outcome.durable_head,
            outcome.earliest_retained,
            outcome.cursors,
            outcome.dlq_records,
        )?;
    } else {
        writeln!(
            out,
            "restore: materialized {} file(s) ({} byte(s)) from {} into {} (durable range [{}, {}], {} cursor(s), {} DLQ record(s))",
            outcome.files,
            outcome.bytes,
            from.display(),
            data_dir.display(),
            outcome.earliest_retained,
            outcome.durable_head,
            outcome.cursors,
            outcome.dlq_records,
        )?;
        if let Some(node) = node {
            writeln!(
                out,
                "restore: this is the data directory of node {node} of a new cluster now; start all of its brokers, the others \
                 with empty data directories"
            )?;
        }
    }
    Ok(())
}

/// `backup` requires Unix in v1 (the on-disk storage and the exclusive `flock(2)` lock are POSIX),
/// like `verify`/`repair`. The stub consumes every parameter so the Windows `-D warnings` build stays
/// clean (the recurring #288/#99 footgun: identical signatures to the Unix handler).
#[cfg(not(unix))]
fn cmd_backup(
    data_dir: &Path,
    backup_out: &Path,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let _ = (data_dir, backup_out, json, out);
    Err(CliError::Internal(
        "ironbus backup requires a Unix host in v1: on-disk storage is Unix-only".to_string(),
    ))
}

/// `restore` requires Unix in v1, for the same reason as `backup`. The stub consumes every parameter
/// and mirrors the Unix signature exactly.
#[cfg(not(unix))]
fn cmd_restore(
    from: &Path,
    data_dir: &Path,
    node: Option<u64>,
    force: bool,
    json: bool,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let _ = (from, data_dir, node, force, json, out);
    Err(CliError::Internal(
        "ironbus restore requires a Unix host in v1: on-disk storage is Unix-only".to_string(),
    ))
}

/// Maps an upgrade/rollback error to the frozen exit-code scheme: a missing rollback copy is a
/// usage error (1; the operator asked to roll back where nothing was upgraded), an IO fault is
/// internal (70).
#[cfg(unix)]
fn map_upgrade_err(e: &upgrade::UpgradeError) -> CliError {
    match e {
        // Both refusals (no rollback copy, or a copy recorded as known-bad) are usage-level: the
        // verb declined to act and left the binary in a safe state, it did not fault (exit 1).
        upgrade::UpgradeError::NoPrev(_) | upgrade::UpgradeError::PrevIsKnownBad(_) => {
            CliError::Usage(e.to_string())
        }
        upgrade::UpgradeError::Io(..) => CliError::Internal(e.to_string()),
    }
}

/// Atomically swaps the already-verified `new_binary` over `dest`, retaining the prior binary as
/// `<dest>.prev` (#104). Never overwrites the live binary in place: it stages to a sibling temp,
/// fsyncs, performs the single atomic rename (POSIX), and only then commits the staged copy of the
/// prior bytes onto `<dest>.prev`, so no failure can strand the host without a binary or destroy a
/// pre-existing rollback copy (#421). A byte-identical new binary is a no-op that touches neither
/// `dest` nor `.prev` (#422). The caller has ALREADY verified `new_binary` (the fail-closed
/// `scripts/install.sh`), so this never weakens verify-before-install.
#[cfg(unix)]
fn cmd_upgrade(
    new_binary: &Path,
    dest: &Path,
    max_failed_starts: Option<u32>,
    out: &mut impl Write,
) -> Result<(), CliError> {
    if !new_binary.exists() {
        return Err(CliError::Usage(format!(
            "no new binary at {} (run the fail-closed scripts/install.sh to download and verify it \
             first; upgrade only performs the post-verify atomic swap)",
            new_binary.display()
        )));
    }
    let had_prior = dest.exists();
    let outcome =
        upgrade::atomic_swap_with_prev(new_binary, dest).map_err(|e| map_upgrade_err(&e))?;
    if outcome == upgrade::SwapOutcome::SkippedSameVersion {
        // SAME-VERSION no-op (#422): NOTHING was changed, deliberately including the start-attempt
        // counter; a re-run of the version already live must not clear the failure budget of a
        // binary that may be mid-failure-streak, and must not clobber the rollback copy.
        writeln!(
            out,
            "{} already holds the new binary's exact bytes (same version); nothing to do (the \
             rollback copy at {}, if any, is untouched)",
            dest.display(),
            upgrade::prev_path(dest).display()
        )?;
        return Ok(());
    }
    // A new binary is a fresh start budget: clear any stale failed-start count so a prior version's
    // failures do not trip the fall-back for this one.
    upgrade::record_successful_start(dest)
        .map_err(|e| CliError::Internal(format!("resetting the start counter: {e}")))?;
    let n = max_failed_starts.unwrap_or(upgrade::DEFAULT_MAX_FAILED_STARTS);
    if had_prior {
        writeln!(
            out,
            "upgraded {} (prior binary retained as {} for rollback; falls back after {n} failed \
             starts)",
            dest.display(),
            upgrade::prev_path(dest).display()
        )?;
    } else {
        writeln!(
            out,
            "installed {} (fresh install, no prior binary to retain)",
            dest.display()
        )?;
    }
    Ok(())
}

/// Restores `<dest>.prev` over the live binary (#104): the one-command rollback to the last
/// known-good bytes, via the same atomic swap, also clearing the start-attempt counter.
#[cfg(unix)]
fn cmd_rollback(dest: &Path, out: &mut impl Write) -> Result<(), CliError> {
    upgrade::rollback_to_prev(dest).map_err(|e| map_upgrade_err(&e))?;
    writeln!(
        out,
        "rolled back {} to the retained previous binary (start counter cleared)",
        dest.display()
    )?;
    Ok(())
}

/// Drives the consecutive-failed-start counter the systemd unit uses to fall back after N failures
/// (#104). The three modes are the three lifecycle points the unit wires, and they keep the count
/// honest so a HEALTHY node never rolls back on power loss:
///
/// - [`RecordStartMode::Failed`] (`ExecStopPost` on a non-clean exit) is the SINGLE place the counter
///   is bumped, so one crash cycle increments by exactly one.
/// - [`RecordStartMode::Ok`] (`ExecStartPost`, run only once the broker is confirmed up) clears it,
///   so a genuine successful start resets the budget.
/// - [`RecordStartMode::Check`] (`ExecStartPre`) only CONSULTS the count and reports whether to roll
///   back; it never mutates the counter, so consulting on every boot (including after an unclean
///   power loss of a healthy binary) cannot itself accumulate toward a spurious rollback.
///
/// `Check`/`Failed` report whether [`upgrade::should_fall_back`] holds (the count has reached N AND a
/// `<dest>.prev` exists); the unit greps the "fall-back threshold reached" line and runs `rollback`.
/// The decision (`should_fall_back`) is pure and unit-tested in the `upgrade` module.
#[cfg(unix)]
fn cmd_record_start(
    dest: &Path,
    mode: RecordStartMode,
    max_failed_starts: Option<u32>,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let n = max_failed_starts.unwrap_or(upgrade::DEFAULT_MAX_FAILED_STARTS);
    match mode {
        RecordStartMode::Failed => {
            let count = upgrade::record_failed_start(dest, n)
                .map_err(|e| CliError::Internal(format!("recording a failed start: {e}")))?;
            report_fall_back(dest, count, n, out)?;
        }
        RecordStartMode::Check => {
            // Consult only: read the current count, never write it.
            let count = upgrade::read_failed_starts(dest);
            report_fall_back(dest, count, n, out)?;
        }
        RecordStartMode::Ok => {
            upgrade::record_successful_start(dest)
                .map_err(|e| CliError::Internal(format!("clearing the start counter: {e}")))?;
            writeln!(out, "healthy start: start counter cleared")?;
        }
    }
    Ok(())
}

/// Reports whether the node should fall back at the given `count` (the shared `--failed`/`--check`
/// output): the "fall-back threshold reached" line the systemd unit greps when `should_fall_back`
/// holds, otherwise a no-op line. Writes only; never touches the counter.
#[cfg(unix)]
fn report_fall_back(dest: &Path, count: u32, n: u32, out: &mut impl Write) -> Result<(), CliError> {
    if upgrade::should_fall_back(dest, count, n) {
        writeln!(
            out,
            "failed start {count}/{n}: fall-back threshold reached and a rollback copy exists; \
             run `ironbus rollback --dest {}`",
            dest.display()
        )?;
    } else {
        writeln!(out, "failed start {count}/{n}: no fall-back yet")?;
    }
    Ok(())
}

/// Gates an on-disk format bump so it is NEVER silent (#104, #132). Reads the data dir's on-disk
/// format version (the first segment header's version byte, read RAW so a future version is
/// detectable even though this build's decoder would reject it), and:
///
/// - An EMPTY/absent-segments data dir, or one whose version this build reads (also that of a compacted
///   or an encrypted segment), needs no migration. Reports "no migration needed", exits 0.
/// - A data dir at any other format version is a format bump. Without an explicit `--allow
///   <to-version>` naming this build's version it is REFUSED (a usage error), so an upgrade can
///   never silently reinterpret on-disk bytes under a layout it does not know. With a matching
///   `--allow` it still cannot migrate (no in-place migration path exists in v1), so it reports the
///   honest state and the operator's options rather than faking a migration.
#[cfg(unix)]
fn cmd_migrate(data_dir: &Path, allow: Option<u8>, out: &mut impl Write) -> Result<(), CliError> {
    use ironbus_core::format::{
        FORMAT_VERSION, FORMAT_VERSION_COMPACTED, FORMAT_VERSION_ENCRYPTED,
    };
    if !data_dir.exists() {
        return Err(CliError::NotFound(format!(
            "no data directory at {}",
            data_dir.display()
        )));
    }
    let on_disk = read_on_disk_format_version(data_dir)?;
    let current = FORMAT_VERSION;
    match on_disk {
        None => {
            writeln!(
                out,
                "no migration needed: {} holds no segments yet (a fresh data dir opens at format v{current})",
                data_dir.display()
            )?;
            Ok(())
        }
        Some(v @ (FORMAT_VERSION | FORMAT_VERSION_COMPACTED | FORMAT_VERSION_ENCRYPTED)) => {
            writeln!(
                out,
                "no migration needed: {} is on-disk format v{v}, which this build reads",
                data_dir.display()
            )?;
            Ok(())
        }
        Some(v) => {
            // A different on-disk format version: a bump that must NEVER be silent.
            match allow {
                Some(to) if to == current => Err(CliError::Usage(format!(
                    "{} is on-disk format v{v}, but this build writes format v{current}, and no \
                     in-place migration path from v{v} to v{current} exists yet. A format bump \
                     within a major version is forward/backward compatible (see \
                     docs/COMPATIBILITY.md); a major bump needs a dedicated migrator, not an \
                     in-place reinterpretation. Refusing rather than corrupting the log.",
                    data_dir.display()
                ))),
                _ => Err(CliError::Usage(format!(
                    "REFUSING a silent format bump: {} is on-disk format v{v} but this build writes \
                     format v{current}. Re-run with `--allow {current}` to acknowledge the bump \
                     explicitly (it is still gated; an on-disk format change is never applied \
                     silently, see docs/COMPATIBILITY.md).",
                    data_dir.display()
                ))),
            }
        }
    }
}

/// Reads the on-disk format version stamped in the data dir's first segment header, RAW (the
/// version byte at [`ironbus_core::format::segment_header_offsets::VERSION`]), so a FUTURE version
/// is detectable even though this build's `SegmentHeader::decode` would reject it. Returns `None`
/// for a data dir with no segments yet (a fresh dir needs no migration).
#[cfg(unix)]
fn read_on_disk_format_version(data_dir: &Path) -> Result<Option<u8>, CliError> {
    use ironbus_core::format::{segment_header_offsets, SEGMENT_HEADER_LEN};
    use ironbus_storage::fs::Filesystem;
    use ironbus_storage::io::RandomAccessFile;
    use ironbus_storage::naming::{segment_file_name, segment_ids};
    let fs = StdFs::read_only(data_dir.to_path_buf());
    let ids = segment_ids(&fs)
        .map_err(|e| CliError::Internal(format!("listing {}: {e}", data_dir.display())))?;
    let Some(&first) = ids.first() else {
        return Ok(None);
    };
    let name = segment_file_name(first);
    let file = fs
        .open(&name)
        .map_err(|e| CliError::Internal(format!("opening {name}: {e}")))?;
    let mut header = [0u8; SEGMENT_HEADER_LEN];
    file.read_exact_at(&mut header, 0).map_err(|e| {
        CliError::Corrupt(format!(
            "{} is too short to hold a segment header: {e}",
            data_dir.display()
        ))
    })?;
    Ok(Some(header[segment_header_offsets::VERSION]))
}

/// `peek` / `dump` require Unix in v1 (the on-disk storage uses positioned IO the Windows path
/// does not yet implement), matching `serve`.
#[cfg(not(unix))]
fn cmd_inspect(
    data_dir: &Path,
    key_file: Option<&String>,
    from_offset: u64,
    limit: Option<u64>,
    json: bool,
    payload: InspectPayload,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let _ = (
        data_dir,
        key_file,
        from_offset,
        limit,
        json,
        payload.raw,
        payload.require_dict,
        payload.digests,
        out,
    );
    Err(CliError::Internal(
        "ironbus peek/dump require a Unix host in v1: on-disk storage is Unix-only".to_string(),
    ))
}

/// `upgrade` requires Unix in v1: the atomic `rename(2)` swap and the directory fsync are POSIX
/// guarantees. The non-Unix stub consumes every parameter (so the Windows `-D warnings` build is
/// clean, per the #288 footgun note) and errors before any swap.
#[cfg(not(unix))]
fn cmd_upgrade(
    new_binary: &Path,
    dest: &Path,
    max_failed_starts: Option<u32>,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let _ = (new_binary, dest, max_failed_starts, out);
    Err(CliError::Internal(
        "ironbus upgrade requires a Unix host in v1: the atomic rename(2) swap is POSIX-only"
            .to_string(),
    ))
}

/// `rollback` requires Unix in v1, for the same reason as `upgrade` (the atomic `rename(2)` swap).
#[cfg(not(unix))]
fn cmd_rollback(dest: &Path, out: &mut impl Write) -> Result<(), CliError> {
    let _ = (dest, out);
    Err(CliError::Internal(
        "ironbus rollback requires a Unix host in v1: the atomic rename(2) swap is POSIX-only"
            .to_string(),
    ))
}

/// `record-start` requires Unix in v1 (it is the systemd fall-back helper, and `serve` is Unix-only).
#[cfg(not(unix))]
fn cmd_record_start(
    dest: &Path,
    mode: RecordStartMode,
    max_failed_starts: Option<u32>,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let _ = (dest, mode, max_failed_starts, out);
    Err(CliError::Internal(
        "ironbus record-start requires a Unix host in v1 (the systemd fall-back helper)"
            .to_string(),
    ))
}

/// `migrate` requires Unix in v1 (it reads the on-disk segments, which use positioned IO the Windows
/// path does not yet implement, matching `peek`/`dump`).
#[cfg(not(unix))]
fn cmd_migrate(data_dir: &Path, allow: Option<u8>, out: &mut impl Write) -> Result<(), CliError> {
    let _ = (data_dir, allow, out);
    Err(CliError::Internal(
        "ironbus migrate requires a Unix host in v1: on-disk storage is Unix-only".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_core::delivery::DeliveryConfig;
    use ironbus_core::lease::LeaseConfig;
    #[cfg(unix)]
    use ironbus_core::types::RecordFlags;
    use ironbus_server::actor::{spawn_actor, DEFAULT_CHANNEL_BOUND};
    use ironbus_server::engine::{DiskFullPolicy, Engine, EngineConfig};
    use ironbus_server::server::serve;
    use ironbus_storage::fs::InMemoryFs;
    #[cfg(unix)]
    use ironbus_storage::log::Append;
    use ironbus_storage::log::{DamagedSegments, LogConfig};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    #[test]
    fn tindex_stride_default_matches_the_storage_default() {
        // The CLI default is a LITERAL (the `LogConfig` import is `#[cfg(unix)]`-gated, so a path
        // reference would not build on Windows); pin it to the storage source of truth so they can
        // never silently drift (#772).
        assert_eq!(
            DEFAULT_TINDEX_STRIDE_RECORDS,
            LogConfig::DEFAULT_TINDEX_STRIDE_RECORDS
        );
    }

    /// Spawns the append actor over `engine` and a wire server bound to an ephemeral port, returning
    /// the address, the shutdown flag, the server join handle, and the actor join handle (so the test
    /// can recover the engine after a clean stop). The actor owns the engine; the server reaches it
    /// through the handle.
    #[allow(clippy::type_complexity)]
    fn serve_engine<F, C>(
        engine: Engine<F, C>,
        max_connections: usize,
    ) -> (
        std::net::SocketAddr,
        Arc<AtomicBool>,
        std::thread::JoinHandle<()>,
        std::thread::JoinHandle<Engine<F, C>>,
    )
    where
        F: ironbus_storage::fs::Filesystem + Clone + 'static,
        C: ironbus_core::clock::Clock + Clone + Default + 'static,
    {
        let (handle, actor) = spawn_actor(engine, DEFAULT_CHANNEL_BOUND);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let server = std::thread::spawn({
            let shutdown = Arc::clone(&shutdown);
            move || {
                // These wire-only helpers do not start a health server, so the liveness beacon (#95)
                // is unread; the serve loop still ticks it, so give it a fresh beacon on a default
                // clock of the matching type.
                let clock = C::default();
                let beacon =
                    ironbus_server::liveness::LivenessBeacon::new(clock.now_monotonic_nanos());
                serve(
                    &listener,
                    &handle,
                    &shutdown,
                    max_connections,
                    &clock,
                    &beacon,
                )
                .unwrap();
            }
        });
        (addr, shutdown, server, actor)
    }

    /// Recovers the engine from the actor after the server has been stopped: the server thread has
    /// already dropped its handle, so an explicit shutdown drains the actor and the join yields the
    /// owned engine.
    fn recover_engine<F, C>(actor: std::thread::JoinHandle<Engine<F, C>>) -> Engine<F, C>
    where
        F: ironbus_storage::fs::Filesystem + 'static,
        C: ironbus_core::clock::Clock + Clone + 'static,
    {
        actor.join().unwrap()
    }

    /// A [`ServeConfig`] for a disk-engine test: the given in-flight window and checkpoint
    /// interval, every other knob the production default (retention and the total cap both off).
    #[cfg(unix)]
    fn test_serve_config(max_in_flight: u32, checkpoint_interval: u64) -> ServeConfig {
        ServeConfig {
            consume_longpoll_ms: 0,
            zero_copy_sendfile: true,
            min_splice_bytes: ironbus_server::engine::DEFAULT_MIN_SPLICE_BYTES,
            // V2-M4 routing (#549/#551) at its inert defaults: no TTL, no exchange, no
            // expired-routing — the historical fixed-`dlq/` broker.
            default_message_ttl_ms: 0,
            max_delay_ms: DEFAULT_MAX_DELAY_MS,
            dead_letter_exchange: Vec::new(),
            dead_letter_expired: false,
            profile: Profile::Balanced,
            profile_schema_version: PROFILE_SCHEMA_VERSION,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            checkpoint_interval,
            max_deliver: DEFAULT_MAX_DELIVER,
            allow_unlimited_deliver: false,
            backoff_ms: Vec::new(),
            max_in_flight,
            consumer_credit: DEFAULT_CONSUMER_CREDIT,
            consumer_credit_bytes: DEFAULT_CONSUMER_CREDIT_BYTES,
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            max_total_bytes: DEFAULT_MAX_TOTAL_BYTES,
            min_free_bytes: None,
            tindex_stride_records: DEFAULT_TINDEX_STRIDE_RECORDS,
            max_retained_bytes: DEFAULT_MAX_RETAINED_BYTES,
            max_age_ms: DEFAULT_MAX_AGE_MS,
            max_messages: DEFAULT_MAX_MESSAGES,
            // Key compaction (#337) is OFF by default.
            compact: false,
            max_groups: DEFAULT_MAX_GROUPS,
            shares_keys: false,
            max_streams: DEFAULT_MAX_STREAMS,
            max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
            group_idle_evict_ms: DEFAULT_GROUP_IDLE_EVICT_MS,
            group_expiry_ms: DEFAULT_GROUP_EXPIRY_MS,
            ram_ceiling_bytes: DEFAULT_RAM_CEILING_BYTES,
            disk_full_policy: DiskFullPolicyArg::DropNew,
            storage_mode: StorageModeArg::PerStream,
            // A single append shard = today's single-actor write plane (#811, the inert K=1 default).
            append_shards: 1,
            visibility_ms: DEFAULT_VISIBILITY_MS,
            enable_admin: false,
            enable_otlp_export: false,
            otlp_endpoint: None,
            otlp_sample_ratio: DEFAULT_OTLP_SAMPLE_RATIO,
            health_liveness_window_ms: DEFAULT_HEALTH_LIVENESS_WINDOW_MS,
            actor_watchdog_bound_ms: DEFAULT_ACTOR_WATCHDOG_BOUND_MS,
            health_allow_public: false,
            dedup_max_ids: DEFAULT_DEDUP_MAX_IDS,
            dedup_window_ms: DEFAULT_DEDUP_WINDOW_MS,
            dedup_max_producers: DEFAULT_DEDUP_MAX_PRODUCERS,
            // #909: the shipped default prepared cap (the guard is off unless a ceiling is set).
            max_prepared: DEFAULT_MAX_PREPARED,
            max_prepared_bytes: 0,
            txn_timeout_ms: DEFAULT_TXN_TIMEOUT_MS,
            // The default durable level (#341): a test config that does not opt in stays power-loss
            // safe (ack-implies-durable), so an unrelated test never accidentally relaxes durability.
            durability_level: DurabilityLevelArg::Sync,
            // The default compression codec (#387): lz4 per ADR-0003.
            io_mode: ironbus_storage::substrate::IoMode::Buffered,
            compression: CompressionArg::Lz4,
            flush_interval_ms: DEFAULT_FLUSH_INTERVAL_MS,
            flush_max_bytes: DEFAULT_FLUSH_MAX_BYTES,
            commit_gather_us: 0,
            // The pipelined tier's dirty-byte bound (#1040) OFF in the test configs: the
            // validation/serve tests pin behavior independent of the throttle.
            sync_max_dirty_bytes: 0,
            async_loss_ack: false,
            // The default storage backend (#443): the durable on-disk store, no ephemeral consent.
            storage: StorageArg::Disk,
            ephemeral_loss_ack: false,
            // Backpressure controls (#68, #69) default to inert in this config builder.
            codel_target_ms: 0,
            codel_interval_ms: DEFAULT_CODEL_INTERVAL_MS,
            retry_budget_ratio_per_million: 0,
            retry_budget_window_ms: DEFAULT_RETRY_BUDGET_WINDOW_MS,
            fire_and_forget_msg_rate: 0,
            fire_and_forget_byte_rate: 0,
            fire_and_forget_refill_ms: DEFAULT_FIRE_AND_FORGET_REFILL_MS,
            egress_limit: DEFAULT_EGRESS_LIMIT,
            wal_fsync_headroom_bytes: DEFAULT_WAL_FSYNC_HEADROOM_BYTES,
            // #637 drain timeout + #635 audit sink: the test broker uses the shipped defaults (the
            // drain timeout) / off (no audit sink), so these validation/precedence tests are unaffected.
            drain_timeout_ms: DEFAULT_DRAIN_TIMEOUT_MS,
            audit_log: None,
            log_level: LogLevel::default(),
            damaged_segments: DamagedSegments::default(),
            encryption_key: None,
        }
    }

    /// Builds a `serve` arg vector from string slices, the convenience the profile/precedence tests
    /// use to drive the hand-rolled parser.
    fn serve_args(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|s| (*s).to_string()).collect()
    }

    /// Scale a GENEROUS base wait by the observed host slowdown (#618): a local copy of the cluster
    /// tests' `host_scaled` (max-of-3-probes + a 24x cap), so a real-socket integration test's timing
    /// waits stay truthful and flake-free on a contended host WITHOUT weakening what they prove. On an
    /// unloaded host the factor is ~1 and the wait stays the base (the test exits the instant its
    /// predicate holds).
    #[cfg(unix)]
    fn host_scaled(base: std::time::Duration) -> std::time::Duration {
        fn probe_busy_nanos() -> u128 {
            const ITERS: u64 = 2_000_000;
            let start = std::time::Instant::now();
            let mut acc: u64 = 0x9E37_79B9_7F4A_7C15;
            for i in 0..ITERS {
                acc = acc
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(i | 1);
                acc ^= acc >> 29;
            }
            std::hint::black_box(acc);
            start.elapsed().as_nanos().max(1)
        }
        const REFERENCE_BUSY_NANOS: u128 = 4_000_000;
        const MAX_SCALE: u32 = 24;
        let mut samples = [probe_busy_nanos(), probe_busy_nanos(), probe_busy_nanos()];
        samples.sort_unstable();
        let observed = samples[2];
        let factor = (observed / REFERENCE_BUSY_NANOS).clamp(1, u128::from(MAX_SCALE));
        let factor = u32::try_from(factor).unwrap_or(MAX_SCALE);
        base * factor
    }

    // ---- #382 TOML config-FILE layer + flag > env > FILE > default precedence ----

    /// Parses `serve` flags with an injected env map AND an injected config-file reader, so the
    /// file-precedence and strict-validation tests are deterministic (no real filesystem).
    fn parse_with_env_and_file(
        args: &[String],
        env: &std::collections::HashMap<String, String>,
        file: &'static str,
    ) -> Result<ParsedServe, CliError> {
        let env_fn = |name: &str| env.get(name).cloned();
        let read = move |_path: &str| Ok(file.to_string());
        parse_serve_flags_with_env_and_reader(args, &env_fn, &read)
    }

    #[test]
    fn a_config_file_sets_a_knob_below_the_default() {
        // THE FILE > default teeth: with no flag and no env, the FILE value wins over the compiled
        // default. The file sets a 32 MiB segment; the default is 64 MiB.
        let env = std::collections::HashMap::new();
        let doc = "[storage]\nsegment_size = \"32MiB\"\n";
        let parsed =
            parse_with_env_and_file(&serve_args(&["--config", "/x.toml"]), &env, doc).unwrap();
        assert_eq!(
            parsed.config.max_segment_bytes,
            32 * 1024 * 1024,
            "FILE beats default"
        );
    }

    #[test]
    fn env_overrides_the_config_file() {
        // THE env > FILE teeth: an env var beats the FILE value for the same knob.
        let mut env = std::collections::HashMap::new();
        env.insert(
            "IRONBUS_MAX_SEGMENT_BYTES".to_string(),
            (16 * 1024 * 1024).to_string(),
        );
        let doc = "[storage]\nsegment_size = \"32MiB\"\n";
        let parsed =
            parse_with_env_and_file(&serve_args(&["--config", "/x.toml"]), &env, doc).unwrap();
        assert_eq!(
            parsed.config.max_segment_bytes,
            16 * 1024 * 1024,
            "env beats FILE"
        );
    }

    #[test]
    fn a_flag_overrides_both_env_and_the_config_file() {
        // THE flag > env > FILE teeth: the flag wins over BOTH the env var and the FILE value.
        let mut env = std::collections::HashMap::new();
        env.insert(
            "IRONBUS_MAX_SEGMENT_BYTES".to_string(),
            (16 * 1024 * 1024).to_string(),
        );
        let doc = "[storage]\nsegment_size = \"32MiB\"\n";
        let parsed = parse_with_env_and_file(
            &serve_args(&[
                "--config",
                "/x.toml",
                "--max-segment-bytes",
                &(8 * 1024 * 1024).to_string(),
            ]),
            &env,
            doc,
        )
        .unwrap();
        assert_eq!(
            parsed.config.max_segment_bytes,
            8 * 1024 * 1024,
            "flag beats env and FILE"
        );
    }

    #[test]
    fn the_no_config_default_path_is_unchanged() {
        // THE critical invariant: with NO `--config`, resolution is byte-for-byte the historical
        // flag > env > default. A zero-config broker is exactly the `balanced` default set.
        let parsed = parse_serve_flags(&serve_args(&[])).unwrap();
        assert_eq!(parsed.config.max_segment_bytes, DEFAULT_MAX_SEGMENT_BYTES);
        assert_eq!(parsed.config.consumer_credit, DEFAULT_CONSUMER_CREDIT);
        assert!(parsed.config_warnings.is_empty(), "no file, no warnings");
        assert!(parsed.reload.is_none());
    }

    // ---- #710 V2-M4 routing serve surface: TTL + dead-letter-exchange flags / env / file ----

    #[test]
    fn the_dead_letter_serve_flags_parse_and_default_to_the_inert_historical_broker() {
        // Zero-config: no TTL, no exchange, no expired-routing — byte-identical serve.
        let parsed = parse_serve_flags(&serve_args(&[])).unwrap();
        assert_eq!(parsed.config.default_message_ttl_ms, 0);
        assert!(parsed.config.dead_letter_exchange.is_empty());
        assert!(!parsed.config.dead_letter_expired);
        // Flags: the TTL number, the exchange comma-list (order preserved, whitespace trimmed,
        // the classic `dlq` addressable), and the bare expired-routing bool.
        let parsed = parse_serve_flags(&serve_args(&[
            "--default-message-ttl-ms",
            "60000",
            "--dead-letter-exchange",
            "dead-a, dead-b,dlq",
            "--dead-letter-expired",
        ]))
        .unwrap();
        assert_eq!(parsed.config.default_message_ttl_ms, 60_000);
        assert_eq!(
            parsed.config.dead_letter_exchange,
            vec!["dead-a", "dead-b", "dlq"]
        );
        assert!(parsed.config.dead_letter_expired);
        assert!(
            parsed.config_warnings.is_empty(),
            "expired WITH an exchange draws no warning"
        );
    }

    #[test]
    fn a_bad_dead_letter_exchange_target_is_a_usage_error_naming_its_source() {
        // A traversal-shaped target from the FLAG names the flag.
        let err =
            parse_serve_flags(&serve_args(&["--dead-letter-exchange", "../escape"])).unwrap_err();
        match err {
            CliError::Usage(m) => {
                assert!(m.contains("--dead-letter-exchange"), "{m}");
                assert!(m.contains("../escape"), "{m}");
            }
            other => panic!("expected Usage, got {other:?}"),
        }
        // A RESERVED storage-layout name is refused (it would root a sink inside another tree).
        let err =
            parse_serve_flags(&serve_args(&["--dead-letter-exchange", "streams"])).unwrap_err();
        match err {
            CliError::Usage(m) => assert!(m.contains("reserved"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
        // The same bad value from the ENV names the env var (the source discipline).
        let env =
            |name: &str| (name == "IRONBUS_DEAD_LETTER_EXCHANGE").then(|| "bad name".to_string());
        let err = parse_serve_flags_with_env(&serve_args(&[]), &env).unwrap_err();
        match err {
            CliError::Usage(m) => assert!(m.contains("IRONBUS_DEAD_LETTER_EXCHANGE"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn the_dead_letter_keys_resolve_from_env_and_the_config_file() {
        // ENV layer: the IRONBUS_<FLAG> grammar covers all three knobs.
        let mut env = std::collections::HashMap::new();
        env.insert(
            "IRONBUS_DEFAULT_MESSAGE_TTL_MS".to_string(),
            "1500".to_string(),
        );
        env.insert(
            "IRONBUS_DEAD_LETTER_EXCHANGE".to_string(),
            "dead-env".to_string(),
        );
        env.insert(
            "IRONBUS_DEAD_LETTER_EXPIRED".to_string(),
            "true".to_string(),
        );
        let env_fn = |name: &str| env.get(name).cloned();
        let parsed = parse_serve_flags_with_env(&serve_args(&[]), &env_fn).unwrap();
        assert_eq!(parsed.config.default_message_ttl_ms, 1_500);
        assert_eq!(parsed.config.dead_letter_exchange, vec!["dead-env"]);
        assert!(parsed.config.dead_letter_expired);

        // FILE layer: the `[delivery]` keys flow through the same resolution (file < env < flag).
        let doc = "[delivery]\ndefault_message_ttl_ms = \"2s\"\n\
                   dead_letter_exchange = \"dead-file,audit\"\ndead_letter_expired = true\n";
        let parsed = parse_with_env_and_file(
            &serve_args(&["--config", "/x.toml"]),
            &std::collections::HashMap::new(),
            doc,
        )
        .unwrap();
        assert_eq!(parsed.config.default_message_ttl_ms, 2_000);
        assert_eq!(
            parsed.config.dead_letter_exchange,
            vec!["dead-file", "audit"]
        );
        assert!(parsed.config.dead_letter_expired);
    }

    #[test]
    fn dead_letter_expired_without_an_exchange_draws_a_coupled_set_warning() {
        // The no-op combination is surfaced loudly (never silently swallowed) but does not fail
        // the start: the operator may be staging a rollout that adds the exchange next.
        let parsed = parse_serve_flags(&serve_args(&["--dead-letter-expired"])).unwrap();
        assert!(parsed.config.dead_letter_expired);
        assert!(parsed.config.dead_letter_exchange.is_empty());
        assert!(
            parsed
                .config_warnings
                .iter()
                .any(|w| w.contains("dead_letter_expired")),
            "expected the coupled-set warning, got {:?}",
            parsed.config_warnings
        );
    }

    #[test]
    fn every_link_between_clusters_draws_a_warning() {
        let warning = |flags: &[&str]| {
            let parsed = parse_serve_flags(&serve_args(flags)).unwrap();
            let mut warnings = parsed.config_warnings.into_iter();
            warnings.find(|w| w.contains("links between clusters are not finished"))
        };
        assert_eq!(warning(&[]), None);

        let hub = "--leaf-hub";
        let peer = [
            "--gateway-domain",
            "here",
            "--gateway",
            "east=10.0.0.2:7600",
        ];
        let unread: [&[&str]; 5] = [
            &["--mirror", "copy=10.0.0.1:7500/orders"],
            &["--source", "all=10.0.0.1:7500/a,10.0.0.2:7500/b"],
            &[hub, "10.0.0.1:7500", "--leaf-mirror", "copy=orders"],
            &["--leaf-hub-serve", "inbox"],
            &[&peer[..], &["--federate", "copy=@east/orders"]].concat(),
        ];
        for flags in unread {
            let warning = warning(flags).unwrap();
            assert!(warning.contains("clients cannot read"), "{warning}");
            assert!(!warning.contains(';'), "{warning}");
        }

        let forward = warning(&[hub, "10.0.0.1:7500", "--leaf-forward", "up=inbox"]).unwrap();
        assert!(
            forward.contains("does not send what clients publish"),
            "{forward}"
        );
        let served = [&peer[..], &["--federate", "orders=@here/orders"]].concat();
        let served = warning(&served).unwrap();
        assert!(served.contains("serves the default stream"), "{served}");
        assert!(!served.contains("clients cannot read"), "{served}");
    }

    #[test]
    fn a_size_limit_without_anything_that_makes_room_draws_a_warning() {
        let is_warned = |more: &[&str]| {
            let flags = [&["--max-total-bytes", "1000000"], more].concat();
            let parsed = parse_serve_flags(&serve_args(&flags)).unwrap();
            let mut warnings = parsed.config_warnings.iter();
            warnings.any(|w| w.contains("nothing is ever deleted"))
        };
        assert!(is_warned(&[]));
        assert!(!is_warned(&["--max-retained-bytes", "1000000"]));
        assert!(!is_warned(&["--compact"]));
        assert!(!is_warned(&["--disk-full-policy", "drop-oldest"]));
    }

    #[test]
    fn a_broken_config_file_is_a_usage_error_with_the_path_and_location() {
        let env = std::collections::HashMap::new();
        let doc = "[storage\nsegment_size = \"32MiB\"\n"; // missing ]
        let err =
            parse_with_env_and_file(&serve_args(&["--config", "/etc/ironbus.toml"]), &env, doc)
                .unwrap_err();
        match err {
            CliError::Usage(m) => {
                assert!(m.contains("/etc/ironbus.toml"), "names the path: {m}");
                assert!(m.contains("line"), "names a location: {m}");
            }
            other => panic!("a broken file is a usage error, got {other:?}"),
        }
    }

    #[test]
    fn an_unknown_config_key_is_a_usage_error_with_a_suggestion() {
        let env = std::collections::HashMap::new();
        let doc = "[storage]\nsegmnet_size = \"32MiB\"\n";
        let err =
            parse_with_env_and_file(&serve_args(&["--config", "/x.toml"]), &env, doc).unwrap_err();
        match err {
            CliError::Usage(m) => {
                assert!(m.contains("segmnet_size"), "echoes the bad key: {m}");
                assert!(
                    m.contains("storage.segment_size"),
                    "suggests the right key: {m}"
                );
            }
            other => panic!("an unknown key is a usage error, got {other:?}"),
        }
    }

    #[test]
    fn an_unknown_config_key_is_a_warning_under_allow_unknown_config() {
        let env = std::collections::HashMap::new();
        let doc = "[storage]\nsegmnet_size = \"32MiB\"\n";
        let parsed = parse_with_env_and_file(
            &serve_args(&["--config", "/x.toml", "--allow-unknown-config"]),
            &env,
            doc,
        )
        .unwrap();
        assert!(
            parsed
                .config_warnings
                .iter()
                .any(|w| w.contains("segmnet_size")),
            "the downgraded key is a warning: {:?}",
            parsed.config_warnings
        );
        // The unknown key did NOT change the segment size (it stays the default).
        assert_eq!(parsed.config.max_segment_bytes, DEFAULT_MAX_SEGMENT_BYTES);
    }

    #[test]
    fn a_coupled_set_violation_in_the_file_is_a_usage_error() {
        // retention requested (a retention key is set) but every limit resolves to 0 is rejected.
        let env = std::collections::HashMap::new();
        let doc = "[retention]\nmax_retained_bytes = 0\n";
        let err =
            parse_with_env_and_file(&serve_args(&["--config", "/x.toml"]), &env, doc).unwrap_err();
        match err {
            CliError::Usage(m) => assert!(
                m.contains("retention requested but every limit is 0"),
                "names the coupled-set violation: {m}"
            ),
            other => panic!("a coupled-set violation is a usage error, got {other:?}"),
        }
    }

    #[test]
    fn a_setting_that_is_hardly_meant_that_way_is_a_warning_and_no_failure() {
        let warnings = |doc| {
            let env = std::collections::HashMap::new();
            let args = serve_args(&["--config", "/x.toml"]);
            let parsed = parse_with_env_and_file(&args, &env, doc).unwrap();
            parsed.config_warnings
        };
        let full_for_good = warnings("[storage]\nmax_total_bytes = \"1MiB\"\n");
        assert_eq!(full_for_good.len(), 1, "{full_for_good:?}");
        assert!(full_for_good[0].contains("nothing is ever deleted"));
        let without_a_cap = warnings("[backpressure]\ndisk_full_policy = \"drop-oldest\"\n");
        assert!(without_a_cap.is_empty(), "{without_a_cap:?}");
    }

    #[test]
    fn a_unitless_duration_in_the_file_is_a_usage_error() {
        let env = std::collections::HashMap::new();
        let doc = "[delivery]\nvisibility_timeout_ms = \"45\"\n";
        let err =
            parse_with_env_and_file(&serve_args(&["--config", "/x.toml"]), &env, doc).unwrap_err();
        assert!(matches!(err, CliError::Usage(_)), "{err:?}");
        assert_eq!(
            err.exit_code(),
            EXIT_USAGE,
            "a bad config is a clean usage exit, never a panic"
        );
    }

    // ---- #87 compiled-in profiles + materialized-config logging ----

    #[test]
    fn edge_tiny_profile_resolves_to_its_exact_values() {
        // Every `edge-tiny` knob is the `docs/CONFIG.md` section 6 / `docs/EDGE_CONSTRAINTS.md`
        // value, asserted exactly so a drift between the code and the doc fails this test.
        let parsed = parse_serve_flags(&serve_args(&["--profile", "edge-tiny"])).unwrap();
        let c = &parsed.config;
        assert_eq!(c.profile, Profile::EdgeTiny);
        assert_eq!(c.profile_schema_version, PROFILE_SCHEMA_VERSION);
        assert_eq!(c.max_segment_bytes, 8 * 1024 * 1024, "8 MiB segments");
        assert_eq!(c.consumer_credit, 8);
        assert_eq!(c.consumer_credit_bytes, 256 * 1024, "256 KiB");
        assert_eq!(c.max_connections, 32);
        assert_eq!(c.max_groups, 64);
        assert_eq!(c.max_in_flight, 256);
        assert_eq!(c.disk_full_policy, DiskFullPolicyArg::DropNew);
        assert_eq!(c.checkpoint_interval, 1024);
        assert_eq!(c.visibility_ms, 30_000);
        assert_eq!(c.max_deliver, 5);
        // #878: edge-tiny LOWERS the dedup caps so the charged dedup RAM fits its 64 MiB ceiling.
        assert_eq!(
            c.dedup_max_ids, 256,
            "edge-tiny lowers the dedup window depth (#878)"
        );
        assert_eq!(
            c.dedup_max_producers, 64,
            "edge-tiny lowers the dedup producer cap (#878)"
        );
    }

    #[test]
    fn balanced_profile_resolves_to_its_exact_values() {
        // `balanced` is the default set; assert it is exactly the compiled `DEFAULT_*` constants
        // (the source of truth the `BALANCED_PRESET` is written against).
        let parsed = parse_serve_flags(&serve_args(&["--profile", "balanced"])).unwrap();
        let c = &parsed.config;
        assert_eq!(c.profile, Profile::Balanced);
        assert_eq!(c.max_segment_bytes, DEFAULT_MAX_SEGMENT_BYTES);
        assert_eq!(c.consumer_credit, DEFAULT_CONSUMER_CREDIT);
        assert_eq!(c.consumer_credit_bytes, DEFAULT_CONSUMER_CREDIT_BYTES);
        assert_eq!(c.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(c.max_groups, DEFAULT_MAX_GROUPS);
        assert_eq!(c.max_in_flight, DEFAULT_MAX_IN_FLIGHT);
        assert_eq!(c.disk_full_policy, DiskFullPolicyArg::DropNew);
        assert_eq!(c.checkpoint_interval, DEFAULT_CHECKPOINT_INTERVAL);
        assert_eq!(c.visibility_ms, DEFAULT_VISIBILITY_MS);
        assert_eq!(c.max_deliver, DEFAULT_MAX_DELIVER);
        // #878: balanced is the default set, so it keeps the shipped default dedup caps (a zero-config
        // broker is byte-identical; the guard is off so their ~269 GiB worst case is not charged).
        assert_eq!(c.dedup_max_ids, DEFAULT_DEDUP_MAX_IDS);
        assert_eq!(c.dedup_max_producers, DEFAULT_DEDUP_MAX_PRODUCERS);
    }

    #[test]
    fn throughput_profile_resolves_to_its_exact_values() {
        // Every `throughput` knob is the `docs/CONFIG.md` section 6 value, asserted exactly.
        let parsed = parse_serve_flags(&serve_args(&["--profile", "throughput"])).unwrap();
        let c = &parsed.config;
        assert_eq!(c.profile, Profile::Throughput);
        assert_eq!(c.max_segment_bytes, 256 * 1024 * 1024, "256 MiB segments");
        assert_eq!(c.consumer_credit, 512);
        assert_eq!(c.consumer_credit_bytes, 64 * 1024 * 1024, "64 MiB");
        assert_eq!(c.max_connections, 1024);
        assert_eq!(c.max_groups, 4096);
        assert_eq!(c.max_in_flight, 8192);
        assert_eq!(c.disk_full_policy, DiskFullPolicyArg::DropOldest);
        assert_eq!(c.checkpoint_interval, 4096);
        assert_eq!(c.visibility_ms, 30_000);
        assert_eq!(c.max_deliver, 5);
        // #878: a hub sizes RAM out of band (guard off), so it keeps the shipped default dedup caps.
        assert_eq!(c.dedup_max_ids, DEFAULT_DEDUP_MAX_IDS);
        assert_eq!(c.dedup_max_producers, DEFAULT_DEDUP_MAX_PRODUCERS);
    }

    #[test]
    fn edge_tiny_with_restored_default_dedup_caps_refuses_to_boot() {
        // #878 end-to-end through the real parse -> validate path: `--profile edge-tiny` boots, but if
        // an operator OVERRIDES the lowered caps back to the shipped defaults the ~269 GiB dedup worst
        // case provably exceeds the 64 MiB ceiling, so validation refuses (exit 1) and names the knob.
        let boots = parse_serve_flags(&serve_args(&["--profile", "edge-tiny"])).unwrap();
        assert!(
            validate_serve_config(&boots.config).is_ok(),
            "edge-tiny with its lowered dedup caps must boot"
        );
        let overridden = parse_serve_flags(&serve_args(&[
            "--profile",
            "edge-tiny",
            "--dedup-max-ids",
            "100000",
            "--dedup-max-producers",
            "4096",
        ]))
        .unwrap();
        assert_eq!(
            overridden.config.dedup_max_ids, 100_000,
            "the flag overrides the preset"
        );
        assert_eq!(overridden.config.dedup_max_producers, 4096);
        match validate_serve_config(&overridden.config) {
            Err(CliError::Usage(m)) => {
                assert!(m.contains("--ram-ceiling-bytes"), "{m}");
                assert!(m.contains("refuses to boot"), "{m}");
            }
            other => panic!(
                "default dedup caps under the edge-tiny 64 MiB ceiling must refuse, got {other:?}"
            ),
        }
    }

    #[test]
    fn default_profile_is_byte_identical_to_the_compiled_defaults() {
        // No `--profile` MUST resolve to exactly the same config as `--profile balanced`, which is
        // the shipped default set: existing zero-config behavior is unchanged. Compare every knob.
        let none = parse_serve_flags(&serve_args(&[])).unwrap().config;
        let balanced = parse_serve_flags(&serve_args(&["--profile", "balanced"]))
            .unwrap()
            .config;
        assert_eq!(
            none.profile,
            Profile::Balanced,
            "default profile is balanced"
        );
        assert_eq!(none.max_segment_bytes, balanced.max_segment_bytes);
        assert_eq!(none.consumer_credit, balanced.consumer_credit);
        assert_eq!(none.consumer_credit_bytes, balanced.consumer_credit_bytes);
        assert_eq!(none.max_connections, balanced.max_connections);
        assert_eq!(none.max_groups, balanced.max_groups);
        assert_eq!(none.max_in_flight, balanced.max_in_flight);
        assert_eq!(none.disk_full_policy, balanced.disk_full_policy);
        assert_eq!(none.checkpoint_interval, balanced.checkpoint_interval);
        assert_eq!(none.visibility_ms, balanced.visibility_ms);
        assert_eq!(none.max_deliver, balanced.max_deliver);
        // And each is the raw compiled default, the other anchor of the zero-config guarantee.
        assert_eq!(none.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(none.max_segment_bytes, DEFAULT_MAX_SEGMENT_BYTES);
        assert_eq!(none.consumer_credit, DEFAULT_CONSUMER_CREDIT);
    }

    #[test]
    fn an_explicit_flag_overrides_the_profile() {
        // Precedence proof, the override half: `--profile edge-tiny` sets max_connections to 32,
        // then an explicit `--max-connections 64` MUST win (profile < flag).
        let parsed = parse_serve_flags(&serve_args(&[
            "--profile",
            "edge-tiny",
            "--max-connections",
            "64",
        ]))
        .unwrap();
        assert_eq!(parsed.config.profile, Profile::EdgeTiny);
        assert_eq!(
            parsed.config.max_connections, 64,
            "the flag wins over the profile"
        );
        // The non-overridden edge-tiny knobs are untouched, so the override is surgical.
        assert_eq!(parsed.config.consumer_credit, 8);
        assert_eq!(parsed.config.max_segment_bytes, 8 * 1024 * 1024);
    }

    #[test]
    fn an_env_var_overrides_the_profile_and_a_flag_overrides_the_env_var() {
        // Full precedence proof: profile < env < flag, on one knob set at all three layers.
        // edge-tiny -> max_connections 32; env -> 50; flag -> 64. The flag must win, and with the
        // flag removed the env (50) must win over the profile (32).
        let env_map = |name: &str| -> Option<String> {
            if name == "IRONBUS_MAX_CONNECTIONS" {
                Some("50".to_string())
            } else {
                None
            }
        };
        let with_flag = parse_serve_flags_with_env(
            &serve_args(&["--profile", "edge-tiny", "--max-connections", "64"]),
            &env_map,
        )
        .unwrap();
        assert_eq!(
            with_flag.config.max_connections, 64,
            "flag beats env beats profile"
        );
        let env_over_profile =
            parse_serve_flags_with_env(&serve_args(&["--profile", "edge-tiny"]), &env_map).unwrap();
        assert_eq!(
            env_over_profile.config.max_connections, 50,
            "env beats profile when no flag is given"
        );
    }

    #[test]
    fn the_profile_itself_is_selectable_via_env() {
        // `IRONBUS_PROFILE` selects the profile (env layer), and an explicit `--profile` flag still
        // wins over it. With only the env var, edge-tiny is selected.
        let env_map = |name: &str| -> Option<String> {
            if name == "IRONBUS_PROFILE" {
                Some("edge-tiny".to_string())
            } else {
                None
            }
        };
        let from_env = parse_serve_flags_with_env(&serve_args(&[]), &env_map).unwrap();
        assert_eq!(from_env.config.profile, Profile::EdgeTiny);
        assert_eq!(from_env.config.max_connections, 32);
        let flag_wins =
            parse_serve_flags_with_env(&serve_args(&["--profile", "throughput"]), &env_map)
                .unwrap();
        assert_eq!(
            flag_wins.config.profile,
            Profile::Throughput,
            "the flag beats the env profile"
        );
    }

    #[test]
    fn an_unknown_profile_is_a_usage_error() {
        let e = parse_serve_flags(&serve_args(&["--profile", "tiny"])).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        // The error names the accepted values so the operator can fix it.
        let msg = format!("{e:?}");
        assert!(
            msg.contains("edge-tiny"),
            "names the accepted profiles: {msg}"
        );
    }

    #[test]
    fn the_profile_never_overrides_a_knob_it_does_not_set() {
        // A profile sets only its tuning knobs; retention and the total-byte cap are NOT in the
        // preset, so even `throughput` leaves them at their compiled defaults (off).
        let c = parse_serve_flags(&serve_args(&["--profile", "throughput"]))
            .unwrap()
            .config;
        assert_eq!(c.max_total_bytes, DEFAULT_MAX_TOTAL_BYTES);
        assert_eq!(c.max_retained_bytes, DEFAULT_MAX_RETAINED_BYTES);
        assert_eq!(c.max_age_ms, DEFAULT_MAX_AGE_MS);
        assert_eq!(c.max_messages, DEFAULT_MAX_MESSAGES);
        assert_eq!(c.group_idle_evict_ms, DEFAULT_GROUP_IDLE_EVICT_MS);
    }

    #[test]
    fn the_materialized_config_line_carries_the_profile_version_and_resolved_knobs() {
        // The materialized-config dump must contain the active profile, the profile schema version,
        // and the resolved knob values, so an operator can read exactly what is running. Resolve an
        // edge-tiny profile with one flag override and assert the line reflects the EFFECTIVE config.
        let config = parse_serve_flags(&serve_args(&[
            "--profile",
            "edge-tiny",
            "--max-connections",
            "64",
        ]))
        .unwrap()
        .config;
        let line = materialized_config_line(
            &config,
            "127.0.0.1:7777",
            Some(Path::new("/var/lib/ironbus")),
        );
        assert!(
            line.contains("materialized-config"),
            "is the dump line: {line}"
        );
        assert!(
            line.contains("profile=edge-tiny"),
            "the active profile: {line}"
        );
        assert!(
            line.contains(&format!("profile_schema_version={PROFILE_SCHEMA_VERSION}")),
            "the schema version: {line}"
        );
        // The resolved (overridden) value, not the profile's 32.
        assert!(
            line.contains("max_connections=64"),
            "the resolved override: {line}"
        );
        // A profile-supplied value carried through.
        assert!(
            line.contains("consumer_credit=8"),
            "the profile value: {line}"
        );
        assert!(
            line.contains("consumer_credit_bytes=262144"),
            "256 KiB: {line}"
        );
        assert!(
            line.contains("disk_full_policy=drop-new"),
            "the policy: {line}"
        );
        // The edge-tiny RAM ceiling (#115) carried through: 64 MiB, the refuse-to-boot guard's bound.
        assert!(
            line.contains("ram_ceiling_bytes=67108864"),
            "the edge-tiny 64 MiB RAM ceiling: {line}"
        );
        assert!(line.contains("addr=127.0.0.1:7777"), "the addr: {line}");
        assert!(
            line.contains("data_dir=/var/lib/ironbus"),
            "the data dir: {line}"
        );
        // The edge-tiny LOWERED named-stream cap (#863) carried through: 64, not the default 1024.
        assert!(
            line.contains("max_streams=64"),
            "the edge-tiny stream cap: {line}"
        );
        // One single line (no embedded newline), so it is one structured log record.
        assert!(!line.contains('\n'), "a single line: {line}");
    }

    #[test]
    fn the_three_presets_are_distinct_and_balanced_equals_the_default_set() {
        // Guard the table: the three presets differ from each other, and `balanced` IS the default
        // set. A copy-paste that made two profiles identical, or that drifted balanced from the
        // defaults, fails here.
        assert_ne!(EDGE_TINY_PRESET, BALANCED_PRESET);
        assert_ne!(BALANCED_PRESET, THROUGHPUT_PRESET);
        assert_ne!(EDGE_TINY_PRESET, THROUGHPUT_PRESET);
        assert_eq!(Profile::Balanced.preset(), BALANCED_PRESET);
        assert_eq!(BALANCED_PRESET.max_connections, DEFAULT_MAX_CONNECTIONS);
        assert_eq!(BALANCED_PRESET.max_segment_bytes, DEFAULT_MAX_SEGMENT_BYTES);
        // The RAM ceiling (#115): only edge-tiny opts into the 64 MiB refuse-to-boot guard; the
        // server-sized balanced/throughput presets leave it OFF (0).
        assert_eq!(EDGE_TINY_PRESET.ram_ceiling_bytes, EDGE_TINY_RAM_CEILING);
        assert_eq!(EDGE_TINY_PRESET.ram_ceiling_bytes, 64 * 1024 * 1024);
        assert_eq!(BALANCED_PRESET.ram_ceiling_bytes, 0);
        assert_eq!(THROUGHPUT_PRESET.ram_ceiling_bytes, 0);
    }

    /// Builds a real on-disk data directory with `n` durable records via the engine, for
    /// the offline `peek` / `dump` verbs to read back.
    #[cfg(unix)]
    fn make_data_dir(tag: &str, n: usize) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("ironbus-cli-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut engine = open_disk_engine(&dir, &test_serve_config(64, 1), &[], &[]).unwrap();
        for i in 0..n {
            let payload = format!("msg-{i}");
            engine
                .produce(&Append {
                    timestamp_ms: 100 + u64::try_from(i).unwrap(),
                    flags: RecordFlags::EMPTY,
                    key: b"k",
                    headers: b"",
                    payload: payload.as_bytes(),
                })
                .unwrap();
        }
        drop(engine);
        // Starting again gives back the space that is reserved for more records, so that the file ends with the
        // last one. The tests damage it there.
        drop(open_disk_engine(&dir, &test_serve_config(64, 1), &[], &[]).unwrap());
        dir
    }

    #[cfg(unix)]
    #[test]
    fn a_broker_can_be_set_up_to_keep_all_messages() {
        let keeps_all = |options: &[&str]| {
            let parsed = parse_serve_flags(&serve_args(options)).unwrap();
            keeps_all_messages(&parsed.config)
        };
        assert!(keeps_all(&[]));
        assert!(!keeps_all(&["--max-retained-bytes", "1"]));
        assert!(!keeps_all(&["--max-age-ms", "1"]));
        assert!(!keeps_all(&["--max-messages", "1"]));
        assert!(!keeps_all(&["--compact"]));
    }

    // --- offline mutating admin verbs (#299) ---

    /// A reset/redrive run over `args`, capturing stdout and the exit code, for the admin tests.
    #[cfg(unix)]
    fn run_admin_verb(args: &[&str]) -> (String, u8) {
        let owned: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
        let mut buf = Vec::new();
        match run(&owned, &mut buf) {
            Ok(()) => (String::from_utf8(buf).unwrap(), 0),
            Err(e) => (String::from_utf8(buf).unwrap(), e.exit_code()),
        }
    }

    /// Reads a group's durable committed offset back from its cursor checkpoint, proving the broker
    /// (or an `OfflineReader`) resumes from where the reset wrote it.
    #[cfg(unix)]
    fn read_committed_offset(dir: &std::path::Path, group: &str) -> Option<u64> {
        use ironbus_core::cursor::AckCursor;
        use ironbus_storage::checkpoint::Checkpoint;
        use ironbus_storage::fs::Filesystem;
        use ironbus_storage::naming::cursor_checkpoint_name;
        let fs = StdFs::new(dir.to_path_buf());
        let name = cursor_checkpoint_name(group);
        if !fs.exists(&name).unwrap() {
            return None;
        }
        let (_, recovered) = Checkpoint::open(fs.open(&name).unwrap()).unwrap();
        let payload = recovered.into_option()?;
        Some(
            AckCursor::decode_snapshot(&payload)
                .unwrap()
                .committed()
                .get(),
        )
    }

    #[cfg(unix)]
    #[test]
    fn admin_consumer_reset_rewrites_the_cursor_and_emits_the_versioned_json() {
        let dir = make_data_dir("admin-reset", 10);
        let (out, code) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "orders",
            "--to",
            "4",
            "--json",
        ]);
        assert_eq!(code, 0, "{out}");
        assert!(
            out.contains("\"schema\":\"ironbus.cli.admin-consumer-reset.v2\""),
            "carries the versioned schema: {out}"
        );
        assert!(out.contains("\"committed\":4"), "{out}");
        assert!(out.contains("\"head\":10"), "{out}");
        assert!(out.contains("\"ok\":true,\"exit_code\":0"), "{out}");
        // The cursor the broker resumes from is now exactly 4.
        assert_eq!(read_committed_offset(&dir, "orders"), Some(4));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn the_broker_resumes_a_named_group_from_the_reset_offset() {
        // The teeth: after an offline reset of a NAMED group, the REAL engine rediscovers the group
        // at open and resumes it from the rewritten cursor (clamped to the durable range). This
        // proves the reset wrote a cursor the broker reads natively, not just bytes we can decode.
        let dir = make_data_dir("admin-reset-resume", 12);
        let (_o, code) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "orders",
            "--to",
            "7",
        ]);
        assert_eq!(code, 0);

        let engine = open_disk_engine(&dir, &test_serve_config(64, 1), &[], &[]).unwrap();
        assert_eq!(
            engine.committed_offset_in("orders"),
            ironbus_core::types::Offset::new(7),
            "the broker resumes the named group from the reset offset"
        );
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn admin_consumer_reset_earliest_and_latest_hit_the_range_ends() {
        let dir = make_data_dir("admin-reset-ends", 6);
        let (_o, c1) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "g",
            "--to",
            "latest",
        ]);
        assert_eq!(c1, 0);
        assert_eq!(
            read_committed_offset(&dir, "g"),
            Some(6),
            "latest is the head"
        );
        let (_o, c2) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "g",
            "--to",
            "earliest",
        ]);
        assert_eq!(c2, 0);
        assert_eq!(
            read_committed_offset(&dir, "g"),
            Some(0),
            "earliest is offset 0"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn admin_consumer_reset_out_of_range_is_a_usage_error_and_writes_nothing() {
        let dir = make_data_dir("admin-reset-oor", 5);
        let (out, code) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "g",
            "--to",
            "99",
            "--json",
        ]);
        assert_eq!(code, EXIT_USAGE, "out-of-range is a usage error: {out}");
        // A rejected reset wrote no cursor file (no stdout JSON either, since it failed before write).
        assert_eq!(
            read_committed_offset(&dir, "g"),
            None,
            "no cursor was written"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn admin_consumer_reset_rejects_a_group_name_the_broker_would_skip() {
        // A non-graphic group name (here, a space) is one the engine's group discovery would skip,
        // so the reset refuses it as a usage error rather than writing an ignored cursor.
        let dir = make_data_dir("admin-reset-badgroup", 4);
        let (out, code) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "bad name",
            "--to",
            "0",
        ]);
        assert_eq!(code, EXIT_USAGE, "{out}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn admin_consumer_reset_refuses_a_running_broker() {
        // A broker holds the exclusive data-dir lock: the offline reset must fail fast with exit 5
        // (unreachable / stop-the-broker-first), never touching the cursor.
        let dir = make_data_dir("admin-reset-locked", 5);
        dirlock::prepare_data_dir(&dir).unwrap();
        let held = dirlock::DirLock::acquire(&dir).unwrap();
        let (out, code) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "g",
            "--to",
            "2",
        ]);
        assert_eq!(
            code, EXIT_UNREACHABLE,
            "a running broker blocks the reset: {out}"
        );
        assert_eq!(
            read_committed_offset(&dir, "g"),
            None,
            "the cursor was not touched"
        );
        drop(held);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- backup / restore (#607) ---

    /// A scratch path under the temp dir, removed first so a prior run never taints the case.
    #[cfg(unix)]
    fn scratch_path(tag: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "ironbus-cli-{tag}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        p
    }

    #[cfg(unix)]
    #[test]
    fn a_restore_can_make_the_directory_of_a_node() {
        let temp = tempfile::tempdir().unwrap();
        let path = |name: &str| temp.path().join(name).display().to_string();
        let (data, backup, node) = (path("data"), path("backup"), path("node"));
        std::fs::rename(make_data_dir("restore-node", 3), &data).unwrap();
        for command in [
            ["stream", "create", "orders", "--data-dir", &data],
            ["backup", "--data-dir", &data, "--out", &backup],
        ] {
            assert_eq!(run_admin_verb(&command).1, 0, "{command:?}");
        }
        let restore = ["restore", "--json", "--from", &backup, "--data-dir", &node];
        let restore = |more: &[&str]| run_admin_verb(&[&restore, more].concat());
        assert_eq!(restore(&["--cluster-id", "0"]).1, EXIT_USAGE);
        assert!(!Path::new(&node).exists());
        let (out, code) = restore(&["--cluster-id", "2"]);
        assert_eq!(code, 0, "{out}");
        assert!(out.contains("\"cluster_id\":2,"), "{out}");

        // The commands find the files of the node, and only the same command can replace them.
        let (out, code) = run_admin_verb(&["stream", "ls", "--data-dir", &node]);
        assert!(code == 0 && out.contains("orders"), "{out}");
        assert_eq!(restore(&["--force"]).1, EXIT_USAGE);
        assert_eq!(restore(&["--cluster-id", "3"]).1, EXIT_USAGE);
        assert_eq!(restore(&["--cluster-id", "3", "--force"]).1, 0);

        // It has no log yet. After the first start, that would mean that something is lost.
        let again = path("again");
        let command = ["backup", "--data-dir", &node, "--out", &again];
        let (out, code) = run_admin_verb(&command);
        assert!(code == 0 && !out.contains("term"), "{out}");
        std::fs::remove_file(Path::new(&node).join("node.ckpt")).unwrap();
        std::fs::remove_dir_all(&again).unwrap();
        assert_eq!(run_admin_verb(&command).1, EXIT_CORRUPT);
        assert!(!Path::new(&again).exists());
    }

    #[cfg(unix)]
    #[test]
    fn backup_then_restore_round_trips_and_the_restored_dir_passes_verify() {
        // A real data dir with records + a reset cursor, backed up and restored into a fresh dir; the
        // restored dir must pass `verify` clean (point-consistent) and round-trip the cursor.
        let src = make_data_dir("backup-src", 12);
        let (_o, rc) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            src.to_str().unwrap(),
            "--group",
            "g",
            "--to",
            "5",
        ]);
        assert_eq!(rc, 0);

        let backup = scratch_path("backup-out");
        let (bout, bcode) = run_admin_verb(&[
            "backup",
            "--data-dir",
            src.to_str().unwrap(),
            "--out",
            backup.to_str().unwrap(),
            "--json",
        ]);
        assert_eq!(bcode, 0, "backup succeeded: {bout}");
        assert!(
            bout.contains("\"schema\":\"ironbus.cli.backup.v1\""),
            "{bout}"
        );
        // The engine's default cursor plus the reset group "g" cursor: 2 captured.
        assert!(
            bout.contains("\"cursors\":2"),
            "captured both cursors: {bout}"
        );
        assert!(
            bout.contains("\"durable_head\":12"),
            "captured the head: {bout}"
        );

        let restored = scratch_path("restore-dst");
        let (rout, rcode) = run_admin_verb(&[
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--data-dir",
            restored.to_str().unwrap(),
            "--json",
        ]);
        assert_eq!(rcode, 0, "restore succeeded: {rout}");
        assert!(
            rout.contains("\"schema\":\"ironbus.cli.restore.v1\""),
            "{rout}"
        );

        // The restored dir passes verify CLEAN (the consistency oracle: no cursor past the head, no
        // dangling DLQ ref, every segment CRC-valid).
        let (vout, vcode) = run_admin_verb(&["verify", "--data-dir", restored.to_str().unwrap()]);
        assert_eq!(vcode, 0, "restored dir is verify-clean: {vout}");
        assert!(vout.contains("is clean"), "{vout}");

        // The restored cursor matches the source.
        assert_eq!(read_committed_offset(&restored, "g"), Some(5));

        let _ = std::fs::remove_dir_all(&src);
        let _ = std::fs::remove_dir_all(&backup);
        let _ = std::fs::remove_dir_all(&restored);
    }

    #[cfg(unix)]
    #[test]
    fn backup_refuses_a_running_broker_with_exit_5() {
        // A broker holds the exclusive lock on the source: backup must fail fast with exit 5 (a
        // running broker's data dir is not a consistent point) and write no backup.
        let src = make_data_dir("backup-locked", 4);
        dirlock::prepare_data_dir(&src).unwrap();
        let held = dirlock::DirLock::acquire(&src).unwrap();
        let backup = scratch_path("backup-locked-out");
        let (out, code) = run_admin_verb(&[
            "backup",
            "--data-dir",
            src.to_str().unwrap(),
            "--out",
            backup.to_str().unwrap(),
        ]);
        assert_eq!(
            code, EXIT_UNREACHABLE,
            "a running broker blocks backup: {out}"
        );
        drop(held);
        let _ = std::fs::remove_dir_all(&src);
        let _ = std::fs::remove_dir_all(&backup);
    }

    #[cfg(unix)]
    #[test]
    fn restore_refuses_a_non_empty_target_without_force_then_succeeds_with_force() {
        let src = make_data_dir("restore-clobber-src", 6);
        let backup = scratch_path("restore-clobber-backup");
        let (_o, bc) = run_admin_verb(&[
            "backup",
            "--data-dir",
            src.to_str().unwrap(),
            "--out",
            backup.to_str().unwrap(),
        ]);
        assert_eq!(bc, 0);

        // The target already holds a DIFFERENT data dir.
        let target = make_data_dir("restore-clobber-target", 99);
        let (out, code) = run_admin_verb(&[
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--data-dir",
            target.to_str().unwrap(),
        ]);
        assert_eq!(
            code, EXIT_USAGE,
            "a non-empty target without --force is refused: {out}"
        );

        // With --force it succeeds and the target passes verify.
        let (out2, code2) = run_admin_verb(&[
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--data-dir",
            target.to_str().unwrap(),
            "--force",
        ]);
        assert_eq!(code2, 0, "force overwrote the target: {out2}");
        let (_v, vc) = run_admin_verb(&["verify", "--data-dir", target.to_str().unwrap()]);
        assert_eq!(vc, 0, "the force-restored target is verify-clean");

        let _ = std::fs::remove_dir_all(&src);
        let _ = std::fs::remove_dir_all(&backup);
        let _ = std::fs::remove_dir_all(&target);
    }

    #[cfg(unix)]
    #[test]
    fn restore_rejects_a_corrupt_backup_fail_closed_no_partial_dir() {
        use ironbus_storage::fs::Filesystem;
        use ironbus_storage::io::RandomAccessFile;
        let src = make_data_dir("restore-corrupt-src", 5);
        let backup = scratch_path("restore-corrupt-backup");
        let (_o, bc) = run_admin_verb(&[
            "backup",
            "--data-dir",
            src.to_str().unwrap(),
            "--out",
            backup.to_str().unwrap(),
        ]);
        assert_eq!(bc, 0);

        // Flip a byte in a captured segment so its CRC no longer matches the manifest.
        let data = StdFs::new(backup.join("data"));
        let seg = data
            .list()
            .unwrap()
            .into_iter()
            .find(|n| n.starts_with("seg-"))
            .unwrap();
        let f = data.open(&seg).unwrap();
        let mut b = vec![0u8; usize::try_from(f.len().unwrap()).unwrap()];
        f.read_exact_at(&mut b, 0).unwrap();
        b[0] ^= 0xff;
        f.write_all_at(&b, 0).unwrap();
        f.sync_all().unwrap();

        let target = scratch_path("restore-corrupt-target");
        let (out, code) = run_admin_verb(&[
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--data-dir",
            target.to_str().unwrap(),
        ]);
        assert_eq!(code, EXIT_USAGE, "a corrupt backup is rejected: {out}");
        // NO partial restore: the target holds no segment (only the lock file the restore lock created,
        // if any). It must NOT contain a restored segment.
        let target_fs = StdFs::new(target.clone());
        let has_seg = target_fs
            .list()
            .is_ok_and(|l| l.iter().any(|n| n.starts_with("seg-")));
        assert!(!has_seg, "a rejected restore left no partial data");

        let _ = std::fs::remove_dir_all(&src);
        let _ = std::fs::remove_dir_all(&backup);
        let _ = std::fs::remove_dir_all(&target);
    }

    #[cfg(unix)]
    #[test]
    fn backup_and_restore_require_their_flags() {
        let (_o, c1) = run_admin_verb(&["backup", "--data-dir", "/tmp/whatever"]);
        assert_eq!(c1, EXIT_USAGE, "backup requires --out");
        let (_o, c2) = run_admin_verb(&["restore", "--data-dir", "/tmp/whatever"]);
        assert_eq!(c2, EXIT_USAGE, "restore requires --from");
        let (_o, c3) = run_admin_verb(&["restore", "--from", "/tmp/whatever"]);
        assert_eq!(c3, EXIT_USAGE, "restore requires --data-dir");
    }

    #[cfg(unix)]
    #[test]
    fn restore_from_a_missing_backup_is_not_found() {
        let backup = scratch_path("restore-absent-backup"); // never created
        let target = scratch_path("restore-absent-target");
        let (_o, code) = run_admin_verb(&[
            "restore",
            "--from",
            backup.to_str().unwrap(),
            "--data-dir",
            target.to_str().unwrap(),
        ]);
        assert_eq!(code, EXIT_NOT_FOUND, "a missing backup is not-found");
        let _ = std::fs::remove_dir_all(&target);
    }

    #[cfg(unix)]
    #[test]
    fn admin_consumer_reset_missing_data_dir_is_not_found() {
        let dir = std::env::temp_dir().join(format!(
            "ironbus-cli-admin-reset-absent-{}-xyz",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let (_o, code) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "g",
            "--to",
            "0",
        ]);
        assert_eq!(code, EXIT_NOT_FOUND);
    }

    #[cfg(unix)]
    #[test]
    fn admin_consumer_reset_requires_group_and_to() {
        let dir = make_data_dir("admin-reset-args", 3);
        // Missing --group.
        let (_o, c1) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--to",
            "0",
        ]);
        assert_eq!(c1, EXIT_USAGE);
        // Missing --to.
        let (_o, c2) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "g",
        ]);
        assert_eq!(c2, EXIT_USAGE);
        // A bad --to value.
        let (_o, c3) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            "g",
            "--to",
            "banana",
        ]);
        assert_eq!(c3, EXIT_USAGE);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Dead-letters `poison` records into the data directory's DLQ sink (the broker's exact sink),
    /// so the redrive verb has poison to re-inject.
    #[cfg(unix)]
    fn seed_dlq(dir: &std::path::Path, poison: u64) {
        use bytes::Bytes;
        use ironbus_core::types::{Offset, Seq};
        use ironbus_storage::dlq::DlqSink;
        use ironbus_storage::segment::OwnedRecord;
        let fs = StdFs::new(dir.to_path_buf());
        let mut sink = DlqSink::open(&fs, SystemClock::new(), LogConfig::default()).unwrap();
        for i in 0..poison {
            let src = OwnedRecord {
                offset: Offset::new(500 + i),
                seq: Seq::new(500 + i),
                timestamp_ms: 7000 + i,
                flags: RecordFlags::EMPTY,
                // `OwnedRecord`'s blobs are `Bytes` (#480); seed the test fixture with `Bytes`.
                key: Bytes::from_static(b"pk"),
                headers: Bytes::new(),
                payload: Bytes::from(format!("poison-{i}").into_bytes()),
                name: Bytes::new(),
                producer: Bytes::new(),
            };
            sink.append_poison("orders", &src, 6).unwrap();
        }
    }

    /// Counts the durable main-log records in the data directory (offline), for the redrive assertions.
    #[cfg(unix)]
    fn main_log_len(dir: &std::path::Path) -> u64 {
        let reader = OfflineReader::open(StdFs::new(dir.to_path_buf())).unwrap();
        let mut n = 0u64;
        for &id in reader.segment_ids() {
            n += reader.read_segment(id).unwrap().len() as u64;
        }
        n
    }

    #[cfg(unix)]
    #[test]
    fn admin_dlq_redrive_re_injects_and_is_idempotent() {
        let dir = make_data_dir("admin-redrive", 3);
        seed_dlq(&dir, 4);
        let before = main_log_len(&dir);

        let (out, code) = run_admin_verb(&[
            "admin",
            "dlq-redrive",
            "--data-dir",
            dir.to_str().unwrap(),
            "--json",
        ]);
        assert_eq!(code, 0, "{out}");
        assert!(
            out.contains("\"schema\":\"ironbus.cli.admin-dlq-redrive.v1\""),
            "versioned schema: {out}"
        );
        assert!(out.contains("\"redriven\":4"), "{out}");
        assert!(out.contains("\"dlq_records\":4"), "{out}");
        assert!(out.contains("\"already_redriven\":0"), "{out}");
        assert_eq!(
            main_log_len(&dir),
            before + 4,
            "the 4 poison records re-injected"
        );

        // A re-run after a completed redrive re-injects NOTHING (idempotent, no duplicates).
        let (out2, code2) = run_admin_verb(&[
            "admin",
            "dlq-redrive",
            "--data-dir",
            dir.to_str().unwrap(),
            "--json",
        ]);
        assert_eq!(code2, 0, "{out2}");
        assert!(
            out2.contains("\"redriven\":0"),
            "a re-run redrives nothing: {out2}"
        );
        assert!(out2.contains("\"already_redriven\":4"), "{out2}");
        assert_eq!(
            main_log_len(&dir),
            before + 4,
            "no duplicates on the re-run"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn admin_dlq_redrive_refuses_a_running_broker() {
        let dir = make_data_dir("admin-redrive-locked", 2);
        seed_dlq(&dir, 2);
        let before = main_log_len(&dir);
        dirlock::prepare_data_dir(&dir).unwrap();
        let held = dirlock::DirLock::acquire(&dir).unwrap();
        let (out, code) =
            run_admin_verb(&["admin", "dlq-redrive", "--data-dir", dir.to_str().unwrap()]);
        assert_eq!(
            code, EXIT_UNREACHABLE,
            "a running broker blocks redrive: {out}"
        );
        drop(held);
        assert_eq!(main_log_len(&dir), before, "the main log was not touched");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn admin_force_reap_is_deferred_to_the_authed_surface() {
        // force-reap reaps stuck leases on a LIVE broker (online + auth); it is a clean usage error
        // here, naming the deferral, never a silent no-op.
        let (out, code) = run_admin_verb(&["admin", "force-reap", "--data-dir", "/tmp/whatever"]);
        assert_eq!(code, EXIT_USAGE);
        let _ = out;
    }

    // --- group / stream / dlq management verbs (#586, #595) ---

    /// Establishes a durable cursor for `group` at offset `to` in `dir` (via the offline reset), so
    /// the group verbs have a real group to inspect/drop. Asserts the reset succeeded.
    #[cfg(unix)]
    fn seed_group(dir: &std::path::Path, group: &str, to: &str) {
        let (out, code) = run_admin_verb(&[
            "admin",
            "consumer-reset",
            "--data-dir",
            dir.to_str().unwrap(),
            "--group",
            group,
            "--to",
            to,
        ]);
        assert_eq!(code, 0, "seed_group reset failed: {out}");
    }

    #[cfg(unix)]
    #[test]
    fn group_ls_and_info_report_committed_lag_and_in_range() {
        let dir = make_data_dir("mgmt-group-ls", 10); // durable head 10
        seed_group(&dir, "orders", "7");
        // ls: human + JSON both carry the group's committed/lag/in-range.
        let (out, code) = run_admin_verb(&["group", "ls", "--data-dir", dir.to_str().unwrap()]);
        assert_eq!(code, 0, "{out}");
        assert!(out.contains("orders"), "{out}");
        assert!(out.contains("committed=7"), "{out}");
        assert!(out.contains("lag=3"), "head 10 - committed 7 = 3: {out}");

        let (j, jc) =
            run_admin_verb(&["group", "ls", "--data-dir", dir.to_str().unwrap(), "--json"]);
        assert_eq!(jc, 0, "{j}");
        assert!(j.contains("\"schema\":\"ironbus.cli.group-ls.v2\""), "{j}");
        assert!(j.contains("\"committed\":7"), "{j}");
        assert!(j.contains("\"lag\":3"), "{j}");
        assert!(j.contains("\"in_range\":true"), "{j}");

        // info names one group; a missing group is not-found (exit 2).
        let (i, ic) = run_admin_verb(&[
            "group",
            "info",
            "orders",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(ic, 0, "{i}");
        assert!(i.contains("committed=7"), "{i}");
        let (_g, gc) = run_admin_verb(&[
            "group",
            "info",
            "ghost",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(gc, EXIT_NOT_FOUND, "a missing group is not-found");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn group_reset_is_an_alias_for_admin_consumer_reset() {
        let dir = make_data_dir("mgmt-group-reset", 8);
        let (out, code) = run_admin_verb(&[
            "group",
            "reset",
            "orders",
            "--data-dir",
            dir.to_str().unwrap(),
            "--to",
            "5",
        ]);
        assert_eq!(code, 0, "{out}");
        // The cursor the broker resumes from is exactly 5 (the same rewrite admin consumer-reset does).
        assert_eq!(read_committed_offset(&dir, "orders"), Some(5));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn group_purge_without_force_refuses_and_deletes_nothing() {
        let dir = make_data_dir("mgmt-group-purge-noforce", 6);
        seed_group(&dir, "orders", "3");
        let (out, code) = run_admin_verb(&[
            "group",
            "purge",
            "orders",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(code, EXIT_USAGE, "refused without --force: {out}");
        assert!(out.contains("--force") || out.is_empty(), "{out}");
        // The cursor still exists (nothing was deleted).
        assert_eq!(
            read_committed_offset(&dir, "orders"),
            Some(3),
            "a refused purge deletes nothing"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn group_rm_with_force_drops_the_cursor_then_is_not_found() {
        let dir = make_data_dir("mgmt-group-rm", 6);
        seed_group(&dir, "orders", "4");
        let (out, code) = run_admin_verb(&[
            "group",
            "rm",
            "orders",
            "--data-dir",
            dir.to_str().unwrap(),
            "--force",
        ]);
        assert_eq!(code, 0, "{out}");
        assert_eq!(
            read_committed_offset(&dir, "orders"),
            None,
            "the cursor is gone after rm --force"
        );
        // A second rm is now not-found (exit 2), never a silent success.
        let (_o2, code2) = run_admin_verb(&[
            "group",
            "rm",
            "orders",
            "--data-dir",
            dir.to_str().unwrap(),
            "--force",
        ]);
        assert_eq!(
            code2, EXIT_NOT_FOUND,
            "a re-rm of a gone group is not-found"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Runs the CLI with the GLOBAL `--json` envelope active (the `main`/`main_json` path), capturing
    /// the one envelope and the exit code, for the destructive-safety-under-json assertions. Mirrors
    /// `main_json`: strip the leading global `--json`, capture `run`'s output, wrap it in the frozen
    /// success/error envelope.
    #[cfg(unix)]
    fn run_global_json(args: &[&str]) -> (String, u8) {
        let owned: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
        let (rest, json) = json_envelope::strip_global_json(&owned);
        assert!(json, "the test passed a leading global --json");
        let mut captured: Vec<u8> = Vec::new();
        match run(&rest, &mut captured) {
            Ok(()) => {
                let text = String::from_utf8_lossy(&captured);
                (json_envelope::success_envelope(&text), 0)
            }
            Err(e) => (json_envelope::error_envelope(&e), e.exit_code()),
        }
    }

    #[cfg(unix)]
    #[test]
    fn group_drop_under_json_requires_force_and_is_fail_closed() {
        // Under the global --json the destructive op still REFUSES without --force (no interactive
        // prompt). The frozen error envelope carries the usage kind and the frozen exit code.
        let dir = make_data_dir("mgmt-group-json-force", 5);
        seed_group(&dir, "g", "2");
        let (out, code) = run_global_json(&[
            "--json",
            "group",
            "purge",
            "g",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(code, EXIT_USAGE, "{out}");
        assert!(out.contains("\"ok\":false"), "{out}");
        assert!(out.contains("\"kind\":\"usage\""), "{out}");
        assert_eq!(read_committed_offset(&dir, "g"), Some(2), "nothing deleted");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn stream_ls_info_create_round_trip() {
        let dir = make_data_dir("mgmt-stream-ls", 4); // default stream: 4 records
                                                      // ls shows the default stream.
        let (out, code) = run_admin_verb(&["stream", "ls", "--data-dir", dir.to_str().unwrap()]);
        assert_eq!(code, 0, "{out}");
        assert!(out.contains("(default)"), "{out}");
        assert!(out.contains("records=4"), "{out}");

        // create a named stream, then it appears in ls + info (empty).
        let (c, cc) = run_admin_verb(&[
            "stream",
            "create",
            "events",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(cc, 0, "{c}");
        let (j, jc) = run_admin_verb(&[
            "stream",
            "info",
            "events",
            "--data-dir",
            dir.to_str().unwrap(),
            "--json",
        ]);
        assert_eq!(jc, 0, "{j}");
        assert!(
            j.contains("\"schema\":\"ironbus.cli.stream-info.v2\""),
            "{j}"
        );
        assert!(j.contains("\"stream\":\"events\""), "{j}");
        assert!(j.contains("\"records\":0"), "{j}");

        // A missing named stream is not-found (exit 2).
        let (_g, gc) = run_admin_verb(&[
            "stream",
            "info",
            "ghost",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(gc, EXIT_NOT_FOUND, "a missing stream is not-found");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn stream_create_is_idempotent_and_rejects_invalid_names() {
        let dir = make_data_dir("mgmt-stream-create", 1);
        let (_a, ca) = run_admin_verb(&[
            "stream",
            "create",
            "events",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(ca, 0);
        // A re-create is a clean no-op (exit 0).
        let (b, cb) = run_admin_verb(&[
            "stream",
            "create",
            "events",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(cb, 0, "{b}");
        assert!(b.contains("already exists"), "{b}");
        // The empty (default) name is a usage error (the default stream cannot be created).
        let (_e, ce) =
            run_admin_verb(&["stream", "create", "", "--data-dir", dir.to_str().unwrap()]);
        assert_eq!(ce, EXIT_USAGE, "the default stream cannot be created");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn stream_bind_validates_the_subject_and_declares_the_target() {
        let dir = make_data_dir("mgmt-stream-bind", 2);
        // A valid subject declares the named target stream (created on first bind).
        let (out, code) = run_admin_verb(&[
            "stream",
            "bind",
            "order.>",
            "events",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(code, 0, "{out}");
        let expected = "stream bind: created stream \"events\"\n\
                        stream bind: subject \"order.>\" bound to stream \"events\"\n";
        assert_eq!(out, expected);
        // The target stream now exists.
        let (_i, ic) = run_admin_verb(&[
            "stream",
            "info",
            "events",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(ic, 0, "the bind target stream was declared");
        // A malformed subject is a usage error (exit 1), declaring nothing new.
        let (_b, bc) = run_admin_verb(&[
            "stream",
            "bind",
            "bad..pattern",
            "other",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(bc, EXIT_USAGE, "a malformed subject is a usage error");
        let (_o, oc) = run_admin_verb(&[
            "stream",
            "info",
            "other",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(
            oc, EXIT_NOT_FOUND,
            "a rejected bind never declared the target"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn stream_purge_without_force_refuses_and_with_force_empties() {
        let dir = make_data_dir("mgmt-stream-purge", 2);
        // Build a named stream WITH records by binding+producing through a real engine is overkill;
        // here create empties it. To get records into a named stream we declare then append via the
        // storage API directly (the same path the broker uses).
        seed_named_stream_records(&dir, "orders", 5);
        assert_eq!(named_stream_records(&dir, "orders"), 5);

        // Without --force: refused (exit 1), deletes nothing, and the refusal message names the
        // count-of-what-would-be-deleted (asserted via the global --json error envelope, which carries
        // the message; `run_admin_verb` returns only stdout, and the refusal is a typed error).
        let (out, code) = run_admin_verb(&[
            "stream",
            "purge",
            "orders",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(code, EXIT_USAGE, "{out}");
        assert_eq!(named_stream_records(&dir, "orders"), 5, "nothing deleted");
        let (env, ec) = run_global_json(&[
            "--json",
            "stream",
            "purge",
            "orders",
            "--data-dir",
            dir.to_str().unwrap(),
        ]);
        assert_eq!(ec, EXIT_USAGE, "{env}");
        assert!(env.contains("5 record"), "names the count: {env}");
        assert!(env.contains("\"kind\":\"usage\""), "{env}");
        assert_eq!(
            named_stream_records(&dir, "orders"),
            5,
            "still nothing deleted"
        );

        // With --force: the records are dropped.
        let (o2, c2) = run_admin_verb(&[
            "stream",
            "purge",
            "orders",
            "--data-dir",
            dir.to_str().unwrap(),
            "--force",
        ]);
        assert_eq!(c2, 0, "{o2}");
        assert_eq!(named_stream_records(&dir, "orders"), 0, "records dropped");

        // The default stream cannot be purged here (usage error).
        let (_d, dc) = run_admin_verb(&[
            "stream",
            "purge",
            "",
            "--data-dir",
            dir.to_str().unwrap(),
            "--force",
        ]);
        assert_eq!(dc, EXIT_USAGE, "the default stream cannot be purged");
        // A missing stream with --force is not-found (exit 2).
        let (_m, mc) = run_admin_verb(&[
            "stream",
            "rm",
            "ghost",
            "--data-dir",
            dir.to_str().unwrap(),
            "--force",
        ]);
        assert_eq!(mc, EXIT_NOT_FOUND, "a missing stream is not-found");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Declares a named stream in `dir` and appends `n` records to it, via the storage `StreamSet`
    /// (the same path the broker uses), so the stream purge test has records to drop.
    #[cfg(unix)]
    fn seed_named_stream_records(dir: &std::path::Path, stream: &str, n: u64) {
        use ironbus_storage::streamset::{StreamId, StreamSet};
        let fs = StdFs::new(dir.to_path_buf());
        let (mut set, _) = StreamSet::open(&fs, SystemClock::new(), LogConfig::default()).unwrap();
        let id = StreamId::named(stream).unwrap();
        set.declare(&id).unwrap();
        let log = set.get_mut(&id).unwrap();
        for i in 0..n {
            log.append(&Append {
                timestamp_ms: 1000 + i,
                flags: RecordFlags::EMPTY,
                key: b"k",
                headers: b"",
                payload: format!("r-{i}").as_bytes(),
            })
            .unwrap();
        }
        log.sync().unwrap();
    }

    /// Reads back a named stream's durable record count, proving a purge dropped (or kept) records.
    #[cfg(unix)]
    fn named_stream_records(dir: &std::path::Path, stream: &str) -> u64 {
        let log = StreamLog::Named(stream.to_string());
        let dir = log.dir(&StdFs::new(dir.to_path_buf())).unwrap();
        dir.map_or(0, |dir| LogRange::read(dir).unwrap().records)
    }

    #[cfg(unix)]
    #[test]
    fn dlq_ls_peek_redrive_round_trip() {
        // Seed a DLQ with poison records, then ls counts them, peek shows them, redrive re-injects.
        // `seed_dlq` (the existing helper) seeds 4 poison records for group "orders".
        let dir = make_data_dir("mgmt-dlq", 3);
        seed_dlq(&dir, 4);

        let (ls, lc) = run_admin_verb(&["dlq", "ls", "--data-dir", dir.to_str().unwrap()]);
        assert_eq!(lc, 0, "{ls}");
        assert!(ls.contains("4 dead-letter record"), "{ls}");
        let (lj, ljc) =
            run_admin_verb(&["dlq", "ls", "--data-dir", dir.to_str().unwrap(), "--json"]);
        assert_eq!(ljc, 0, "{lj}");
        assert!(lj.contains("\"schema\":\"ironbus.cli.dlq-ls.v2\""), "{lj}");
        assert!(lj.contains("\"records\":4"), "{lj}");

        // peek (read-only) shows the records, honoring --limit.
        let (pk, pc) = run_admin_verb(&[
            "dlq",
            "peek",
            "--data-dir",
            dir.to_str().unwrap(),
            "--limit",
            "2",
        ]);
        assert_eq!(pc, 0, "{pk}");
        assert_eq!(pk.lines().count(), 2, "peek --limit 2 shows 2 lines: {pk}");

        // redrive re-injects the poison records onto the main log (a feature NATS lacks).
        let (rd, rc) = run_admin_verb(&["dlq", "redrive", "--data-dir", dir.to_str().unwrap()]);
        assert_eq!(rc, 0, "{rd}");
        assert!(rd.contains("re-injected 4 of 4"), "{rd}");
        // A re-run is idempotent (re-injects nothing).
        let (rd2, rc2) = run_admin_verb(&["dlq", "redrive", "--data-dir", dir.to_str().unwrap()]);
        assert_eq!(rc2, 0, "{rd2}");
        assert!(rd2.contains("re-injected 0 of 4"), "idempotent: {rd2}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn management_verbs_refuse_a_running_broker_with_exit_5() {
        // The MUTATING management verbs take the exclusive data-dir lock, so a running broker (here a
        // held lock, exactly as `admin_consumer_reset_refuses_a_running_broker` simulates it) blocks
        // them (exit 5) and they change nothing. (Read-only ls/info take no lock.)
        let dir = make_data_dir("mgmt-lock", 4);
        seed_group(&dir, "orders", "2");
        dirlock::prepare_data_dir(&dir).unwrap();
        let held = dirlock::DirLock::acquire(&dir).unwrap();

        for verb in [
            vec!["group", "rm", "orders", "--force"],
            vec!["stream", "create", "events"],
            vec!["dlq", "redrive"],
            vec!["dlq", "purge", "--force"],
        ] {
            let mut args = verb.clone();
            args.extend(["--data-dir", dir.to_str().unwrap()]);
            let (out, code) = run_admin_verb(&args);
            assert_eq!(
                code, EXIT_UNREACHABLE,
                "a held lock blocks `{verb:?}` (exit 5): {out}"
            );
        }
        // The cursor is untouched (a blocked rm changed nothing).
        assert_eq!(read_committed_offset(&dir, "orders"), Some(2));
        drop(held);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn serve_with_an_empty_broadcast_group_is_a_clean_usage_error() {
        // `serve --broadcast-group ""` names the DEFAULT/empty group, which can never be a broadcast
        // group (#288): the active-subscriber cap that makes a broadcast group a group-of-one binds
        // only a NAMED group, so the default group would be an uncapped broadcast group, the residual
        // silent-loss bypass. The configure-time path must surface this as a clean startup USAGE
        // error, NOT a panic. `open_disk_engine` maps the engine's typed reject to `CliError::Usage`.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let dir = std::env::temp_dir().join(format!(
            "ironbus-cli-bcast-empty-{}-{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let broadcast_groups = vec![String::new()];
        let err = open_disk_engine(&dir, &test_serve_config(64, 1), &[], &broadcast_groups)
            .err()
            .expect("an empty --broadcast-group must be refused, not opened");
        match err {
            CliError::Usage(msg) => {
                assert!(
                    msg.contains("--broadcast-group") && msg.contains("named group only"),
                    "the usage error names the cause: {msg}"
                );
            }
            other => panic!("expected a clean Usage error, got {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn peek_shows_a_window_of_records() {
        let dir = make_data_dir("peek", 5);
        let mut buf = Vec::new();
        run_peek(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--limit".to_string(),
                "3".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let text = String::from_utf8(buf).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "--limit honored: {text}");
        assert!(lines[0].contains("offset=0"), "{text}");
        assert!(lines[2].contains("offset=2"), "{text}");
    }

    #[cfg(unix)]
    #[test]
    fn peek_honors_from_offset() {
        let dir = make_data_dir("peekoff", 5);
        let mut buf = Vec::new();
        run_peek(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--from-offset".to_string(),
                "3".to_string(),
                "--limit".to_string(),
                "10".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let text = String::from_utf8(buf).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 2, "offsets 3 and 4 only: {text}");
        assert!(lines[0].contains("offset=3"), "{text}");
        assert!(lines[1].contains("offset=4"), "{text}");
    }

    #[cfg(unix)]
    #[test]
    fn dump_streams_all_records_as_ndjson() {
        let dir = make_data_dir("dump", 4);
        let mut buf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--json".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let text = String::from_utf8(buf).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 4, "one NDJSON line per record: {text}");
        for (i, line) in lines.iter().enumerate() {
            assert!(
                line.starts_with('{') && line.ends_with('}'),
                "ndjson: {line}"
            );
            assert!(line.contains(&format!("\"offset\":{i}")), "{line}");
            assert!(line.contains("\"crc\":\"ok\""), "{line}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn dump_digests_match_original_bytes_and_leave_store_unchanged() {
        use sha2::{Digest, Sha256};
        for codec in [CompressionArg::None, CompressionArg::Lz4] {
            let (dir, payload) = make_codec_data_dir("content-digests", codec);
            let before = dir_snapshot(&dir);
            let args = vec![
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--json".to_string(),
            ];
            let mut ordinary = Vec::new();
            run_dump(&args, &mut ordinary).unwrap();
            assert!(!String::from_utf8(ordinary).unwrap().contains("sha256"));
            let mut args = args;
            args.push("--digests".to_string());
            let mut out = Vec::new();
            run_dump(&args, &mut out).unwrap();
            let text = String::from_utf8(out).unwrap();
            assert_eq!(text.lines().count(), 1);
            assert!(text.contains(&format!(
                "\"payload_sha256\":\"{:x}\"",
                Sha256::digest(&payload)
            )));
            // Independently known SHA-256 of the fixture's key "k".
            assert!(text.contains("\"key_sha256\":\"8254c329a92850f6d539dd376f4816ee2764517da5e0235514af433164480d7a\""));
            assert!(!text.contains("edge node telemetry"));
            assert_eq!(before, dir_snapshot(&dir));
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn dump_digests_distinguish_equal_lengths_and_honor_limit_and_empty() {
        use sha2::{Digest, Sha256};
        let dir = make_data_dir("content-digest-limit", 3);
        let base = vec![
            "--data-dir".to_string(),
            dir.display().to_string(),
            "--json".to_string(),
            "--digests".to_string(),
        ];
        let mut args = base.clone();
        args.extend(["--limit".to_string(), "2".to_string()]);
        let mut out = Vec::new();
        run_dump(&args, &mut out).unwrap();
        let text = String::from_utf8(out).unwrap();
        let lines: Vec<_> = text.lines().collect();
        assert_eq!(lines.len(), 2);
        for (line, payload) in lines.iter().zip([b"msg-0", b"msg-1"]) {
            assert!(line.contains("\"bytes\":5"));
            assert!(line.contains(&format!(
                "\"payload_sha256\":\"{:x}\"",
                Sha256::digest(payload)
            )));
        }
        args.pop();
        args.push("0".to_string());
        let mut out = Vec::new();
        run_dump(&args, &mut out).unwrap();
        assert!(out.is_empty());
        std::fs::remove_dir_all(dir).unwrap();
        let empty = make_data_dir("content-digest-empty", 0);
        let mut args = base;
        args[1] = empty.display().to_string();
        run_dump(&args, &mut out).unwrap();
        assert!(out.is_empty());
        std::fs::remove_dir_all(empty).unwrap();
    }

    #[test]
    fn dump_digests_reject_incompatible_flags_before_opening_store() {
        for flags in [
            vec!["--digests"],
            vec!["--json", "--digests", "--raw"],
            vec!["--json", "--digests", "--dlq"],
        ] {
            let mut args = vec![
                "--data-dir".to_string(),
                "/not-present-content-digests".to_string(),
            ];
            args.extend(flags.into_iter().map(str::to_string));
            let mut out = Vec::new();
            assert!(matches!(run_dump(&args, &mut out), Err(CliError::Usage(_))));
            assert!(out.is_empty());
        }
    }

    #[cfg(unix)]
    #[test]
    fn dump_digests_refuse_undecodable_record_without_digest_output() {
        let dir = make_data_dir("content-digest-decode", 1);
        let reader = OfflineReader::open(StdFs::new(dir.clone())).unwrap();
        let mut records = reader.read_segment(reader.segment_ids()[0]).unwrap();
        records[0].flags = RecordFlags::COMPRESSED;
        // Original raw bytes are shorter than the descriptor. No guessing of
        // logical bytes or hashing of the invalid stored frame is permitted.
        let mut out = Vec::new();
        let options = InspectPayload {
            digests: true,
            ..InspectPayload::default()
        };
        assert!(matches!(
            write_record(
                &records[0],
                true,
                options,
                &inspect_dict_resolver(&dir),
                &mut out
            ),
            Err(CliError::HandledCorruption(_))
        ));
        assert!(out.is_empty());
        drop(reader);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn dump_digests_report_torn_tail_and_fail_without_mutation() {
        let dir = make_data_dir("content-digest-loss", 4);
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join("seg-0000000000000000.log"))
            .unwrap();
        file.set_len(file.metadata().unwrap().len() - 3).unwrap();
        file.sync_all().unwrap();
        let before = dir_snapshot(&dir);
        let mut out = Vec::new();
        let args = [
            "--data-dir".to_string(),
            dir.display().to_string(),
            "--json".to_string(),
            "--digests".to_string(),
        ];
        assert!(matches!(
            run_dump(&args, &mut out),
            Err(CliError::HandledCorruption(_))
        ));
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("\"loss\":"));
        assert!(text.contains("\"offset\":2"));
        assert!(!text.contains("\"offset\":3"));
        assert_eq!(before, dir_snapshot(&dir));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn dump_marks_a_torn_tail_rather_than_hiding_it() {
        let dir = make_data_dir("torn", 4);
        // Tear three bytes off the active segment so its last record no longer parses.
        let seg = dir.join("seg-0000000000000000.log");
        let f = std::fs::OpenOptions::new().write(true).open(&seg).unwrap();
        let len = f.metadata().unwrap().len();
        f.set_len(len - 3).unwrap();
        f.sync_all().unwrap();
        let mut buf = Vec::new();
        run_dump(
            &["--data-dir".to_string(), dir.display().to_string()],
            &mut buf,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains("offset=2"),
            "the durable prefix is shown: {text}"
        );
        assert!(
            !text.contains("offset=3"),
            "the torn record is not shown: {text}"
        );
        assert!(
            text.contains("note:") && text.contains("torn"),
            "the hole is marked, not hidden: {text}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_missing_data_dir_is_not_found() {
        let dir =
            std::env::temp_dir().join(format!("ironbus-cli-absent-{}-xyz", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut buf = Vec::new();
        let e = run_peek(
            &["--data-dir".to_string(), dir.display().to_string()],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_NOT_FOUND, "{e}");
    }

    #[test]
    fn peek_requires_a_data_dir() {
        let mut buf = Vec::new();
        let e = run_peek(&[], &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
    }

    #[test]
    fn dump_requires_a_data_dir() {
        let mut buf = Vec::new();
        let e = run_dump(&[], &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
    }

    /// Builds a real on-disk data directory that has dead-lettered exactly one poison message into
    /// its durable DLQ sink, by driving an engine over a manual clock so a redelivery expires
    /// deterministically. Returns the data directory path.
    #[cfg(unix)]
    fn make_dlq_data_dir(tag: &str) -> std::path::PathBuf {
        make_dead_letter_data_dir(tag, &[])
    }

    /// Like [`make_dlq_data_dir`] but with a configurable dead-letter EXCHANGE (#551/#710): an
    /// EMPTY `exchange` keeps the fixed `dlq/` sink; a non-empty list fans the poison out to the
    /// named target subdirs instead.
    #[cfg(unix)]
    fn make_dead_letter_data_dir(tag: &str, exchange: &[&str]) -> std::path::PathBuf {
        use ironbus_core::clock::ManualClock;
        let dir = std::env::temp_dir().join(format!("ironbus-cli-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let clock = Arc::new(ManualClock::new());
        let mut e = Engine::open(
            StdFs::new(dir.clone()),
            Arc::clone(&clock),
            EngineConfig {
                min_splice_bytes: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                consume_longpoll_ms: 0,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig {
                    visibility_nanos: 30,
                    hard_cap_nanos: 100,
                },
                delivery: DeliveryConfig::new(1, false, Vec::new()).unwrap(), // max_deliver = 1
                max_in_flight: 16,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: DEFAULT_MAX_GROUPS,
                max_streams: DEFAULT_MAX_STREAMS,
                max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
                max_metric_streams: ironbus_server::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: 0,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: ironbus_server::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert in this test EngineConfig.
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: if exchange.is_empty() {
                    None
                } else {
                    Some(ironbus_storage::dlq::DeadLetterExchange::new(exchange.to_vec()).unwrap())
                },
                dead_letter_expired: false,
            },
        )
        .unwrap();
        e.produce(&Append {
            timestamp_ms: 777,
            flags: RecordFlags::EMPTY,
            key: b"kk",
            headers: b"",
            payload: b"poison-payload",
        })
        .unwrap();
        let _ = e.poll_now().unwrap(); // delivery 1
        clock.advance_monotonic_nanos(40);
        match e.poll_now().unwrap() {
            ironbus_server::engine::Poll::Parked { .. } => {}
            other => panic!("expected the poison to be parked, got {other:?}"),
        }
        drop(e);
        dir
    }

    #[cfg(unix)]
    #[test]
    fn dump_dlq_shows_the_dead_letter_records_read_only() {
        let dir = make_dlq_data_dir("dumpdlq");
        // Snapshot the directory tree before the read, to prove the inspector never mutates it.
        let before = dir_snapshot(&dir);
        let mut buf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--dlq".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        let text = String::from_utf8(buf).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 1, "exactly one dead-letter record: {text}");
        assert!(lines[0].contains("source_offset=0"), "{text}");
        assert!(lines[0].contains("attempt=2"), "{text}");
        assert!(lines[0].contains("ts_ms=777"), "{text}");
        assert!(lines[0].contains("bytes=14"), "the payload length: {text}");
        assert!(lines[0].contains("key_bytes=2"), "{text}");

        // The --json form is one NDJSON object with the same fields.
        let mut jbuf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--dlq".to_string(),
                "--json".to_string(),
            ],
            &mut jbuf,
        )
        .unwrap();
        let jtext = String::from_utf8(jbuf).unwrap();
        assert!(jtext.contains("\"source_offset\":0"), "{jtext}");
        assert!(jtext.contains("\"attempt\":2"), "{jtext}");
        assert!(jtext.contains("\"ts_ms\":777"), "{jtext}");

        // Read-only: the directory tree is byte-for-byte unchanged after both reads.
        let after = dir_snapshot(&dir);
        assert_eq!(
            before, after,
            "dump --dlq must not mutate the data directory"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn dump_dlq_exchange_inspects_a_configured_dlx_target_subdir() {
        // #710(3): `dump --dlq --exchange <name>` reads a configured dead-letter EXCHANGE target
        // instead of the fixed `dlq/`. The broker fanned the poison out to TWO targets; each is
        // inspectable by name (with the recorded reason), the default `dlq/` view is empty (it was
        // not a target), and the read never mutates the tree.
        let dir = make_dead_letter_data_dir("dumpdlx", &["dead-a", "dead-b"]);
        let before = dir_snapshot(&dir);
        for target in ["dead-a", "dead-b"] {
            let mut buf = Vec::new();
            run_dump(
                &[
                    "--data-dir".to_string(),
                    dir.display().to_string(),
                    "--dlq".to_string(),
                    "--exchange".to_string(),
                    target.to_string(),
                ],
                &mut buf,
            )
            .unwrap();
            let text = String::from_utf8(buf).unwrap();
            let lines: Vec<&str> = text.lines().collect();
            assert_eq!(lines.len(), 1, "exactly one record in {target}: {text}");
            assert!(lines[0].contains("source_offset=0"), "{text}");
            assert!(lines[0].contains("reason=max-deliver-exceeded"), "{text}");
        }
        // The fixed dlq/ was not a target: the default view is empty.
        let mut buf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--dlq".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        assert!(buf.is_empty(), "the fixed dlq/ was never written");
        // Read-only across all three reads.
        assert_eq!(before, dir_snapshot(&dir), "inspection must not mutate");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn dump_exchange_flag_is_validated_and_requires_dlq() {
        // `--exchange` without `--dlq` is a usage error (it selects WHICH dead-letter sink to read).
        let mut buf = Vec::new();
        let e = run_dump(
            &[
                "--data-dir".to_string(),
                "/tmp".to_string(),
                "--exchange".to_string(),
                "dead-a".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        // A traversal-shaped target name is a usage error, never a filesystem walk.
        let e = run_dump(
            &[
                "--data-dir".to_string(),
                "/tmp".to_string(),
                "--dlq".to_string(),
                "--exchange".to_string(),
                "../etc".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
    }

    #[cfg(unix)]
    #[test]
    fn dump_dlq_on_a_never_poisoned_dir_shows_nothing_and_does_not_create_the_subdir() {
        let dir = make_data_dir("dumpdlqempty", 3);
        let mut buf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--dlq".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        assert!(buf.is_empty(), "an empty DLQ shows nothing");
        // The read-only inspector must not have created the dlq/ subdirectory.
        assert!(
            !dir.join("dlq").exists(),
            "dump --dlq must not create the dlq/ subdirectory on a poison-free directory"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn dump_dlq_on_a_missing_dir_is_not_found() {
        let missing =
            std::env::temp_dir().join(format!("ironbus-cli-nodir-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&missing);
        let mut buf = Vec::new();
        let e = run_dump(
            &[
                "--data-dir".to_string(),
                missing.display().to_string(),
                "--dlq".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_NOT_FOUND);
    }

    /// A sorted snapshot of `(relative path, bytes)` for every regular file under `dir`, used to
    /// prove a read-only inspector never mutates the directory.
    #[cfg(unix)]
    fn dir_snapshot(dir: &Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        fn walk(base: &Path, dir: &Path, out: &mut Vec<(std::path::PathBuf, Vec<u8>)>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                if entry.file_type().unwrap().is_dir() {
                    walk(base, &path, out);
                } else {
                    let rel = path.strip_prefix(base).unwrap().to_path_buf();
                    out.push((rel, std::fs::read(&path).unwrap()));
                }
            }
        }
        let mut out = Vec::new();
        walk(dir, dir, &mut out);
        out.sort();
        out
    }

    // ---- scrub / repair (#92) -------------------------------------------------------------

    /// Plants a real `CorruptRecordBody` (data-loss) span in `dir`'s active segment by flipping the
    /// LAST byte of the file (inside the last record's frame). The file length is unchanged, so the
    /// last frame parses structurally but is damaged: recovery gives it up as one
    /// `corrupt_record_body` event (data loss). The first `n-1` records stay intact.
    #[cfg(unix)]
    fn plant_corrupt_body(dir: &Path) {
        let seg = dir.join("seg-0000000000000000.log");
        let mut bytes = std::fs::read(&seg).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&seg, &bytes).unwrap();
    }

    /// Reads the `mode & 0o777` of a path (Unix), so a test can prove repair preserved it.
    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[cfg(unix)]
    #[test]
    fn scrub_on_a_clean_dir_exits_0_and_reports_clean() {
        let dir = make_data_dir("scrubclean", 5);
        let mut buf = Vec::new();
        // A clean directory: scrub returns Ok (exit 0) and the human report says "clean".
        cmd_scrub(&dir, false, &mut buf).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(text.contains("is clean"), "clean report: {text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn scrub_on_a_planted_corruption_exits_3_and_reports_the_exact_span() {
        let dir = make_data_dir("scrubcorrupt", 5);
        // Record the span the body corruption will drop, by reading the file length before AND after
        // (the corrupt body drops `[lastframe, EOF)`; EOF is the physical length, unchanged).
        let seg = dir.join("seg-0000000000000000.log");
        let physical_len = std::fs::metadata(&seg).unwrap().len();
        plant_corrupt_body(&dir);
        let mut buf = Vec::new();
        let e = cmd_scrub(&dir, false, &mut buf).unwrap_err();
        // Exit 3: handled corruption (the scan finished and found real data loss).
        assert_eq!(e.exit_code(), EXIT_HANDLED_CORRUPTION, "{e}");
        let text = String::from_utf8(buf).unwrap();
        // The exact span is reported: segment 0, a corrupt_record_body reason ending at EOF, marked
        // as data-loss.
        assert!(
            text.contains("segment 0 bytes ["),
            "names the segment+span: {text}"
        );
        assert!(
            text.contains(&format!(", {physical_len})")),
            "the span ends at the physical EOF {physical_len}: {text}"
        );
        assert!(text.contains("reason=corrupt_record_body"), "{text}");
        assert!(text.contains("data-loss"), "{text}");
        assert!(
            !text.contains("torn-tail (no data loss)"),
            "a body-CRC failure is data loss, not a torn tail: {text}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn scrub_on_a_torn_tail_only_dir_exits_0() {
        let dir = make_data_dir("scrubtorn", 4);
        // Tear three bytes off the active segment: a TORN TAIL (the last frame's declared length now
        // runs past EOF), which is a reported skip but NOT data loss, so scrub stays exit 0.
        let seg = dir.join("seg-0000000000000000.log");
        let f = std::fs::OpenOptions::new().write(true).open(&seg).unwrap();
        let len = f.metadata().unwrap().len();
        f.set_len(len - 3).unwrap();
        f.sync_all().unwrap();
        let mut buf = Vec::new();
        // Ok (exit 0): a torn-tail-only result is clean per the data-loss boundary.
        cmd_scrub(&dir, false, &mut buf).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains("torn_tail"),
            "the torn tail is still REPORTED: {text}"
        );
        assert!(
            text.contains("torn-tail (no data loss)"),
            "marked as not-data-loss: {text}"
        );
        assert!(
            text.contains("0 byte(s) of data loss"),
            "zero data-loss bytes: {text}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn scrub_is_strictly_read_only() {
        let dir = make_data_dir("scrubro", 5);
        plant_corrupt_body(&dir);
        // Snapshot the whole directory tree, run scrub (which finds data loss), and prove every byte
        // is unchanged: scrub never writes, not even to quarantine.
        let before = dir_snapshot(&dir);
        let mut buf = Vec::new();
        let _ = cmd_scrub(&dir, false, &mut buf); // exit 3; the result is irrelevant here
        let after = dir_snapshot(&dir);
        assert_eq!(before, after, "scrub must not mutate the data directory");
        assert!(
            !dir.join("quarantine").exists(),
            "scrub never creates the quarantine/ subdir (it is read-only)"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn scrub_json_carries_the_versioned_schema_and_exit_code() {
        let dir = make_data_dir("scrubjson", 5);
        plant_corrupt_body(&dir);
        let mut buf = Vec::new();
        let _ = cmd_scrub(&dir, true, &mut buf);
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains("\"schema\":\"ironbus.cli.scrub.v1\""),
            "versioned schema: {text}"
        );
        assert!(
            text.contains("\"exit_code\":3"),
            "carries exit_code 3: {text}"
        );
        assert!(
            text.contains("\"ok\":false"),
            "ok=false on data loss: {text}"
        );
        assert!(text.contains("\"data_loss_bytes\":"), "{text}");
        assert!(
            text.contains("\"reason\":\"corrupt_record_body\""),
            "{text}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn scrub_on_a_missing_dir_is_not_found() {
        let dir =
            std::env::temp_dir().join(format!("ironbus-cli-scrubabsent-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut buf = Vec::new();
        let e = cmd_scrub(&dir, false, &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_NOT_FOUND, "{e}");
    }

    #[cfg(unix)]
    #[test]
    fn repair_without_apply_changes_nothing() {
        let dir = make_data_dir("repairplan", 5);
        plant_corrupt_body(&dir);
        let before = dir_snapshot(&dir);
        let mut buf = Vec::new();
        // The read-only plan reports the same data loss as scrub and returns exit 3, but mutates
        // NOTHING: no quarantine, no truncation.
        let e = cmd_repair(&dir, None, false, false, &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_HANDLED_CORRUPTION, "{e}");
        let text = String::from_utf8(buf).unwrap();
        assert!(text.contains("read-only plan"), "labels the plan: {text}");
        assert!(text.contains("nothing changed"), "{text}");
        let after = dir_snapshot(&dir);
        assert_eq!(
            before, after,
            "repair without --apply must not mutate the dir"
        );
        assert!(
            !dir.join("quarantine").exists(),
            "no quarantine without --apply"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn repair_apply_quarantines_gives_up_the_damaged_record_and_preserves_mode() {
        let dir = make_data_dir("repairapply", 6);
        let seg = dir.join("seg-0000000000000000.log");
        // Set a deliberate, non-default mode on the data dir so the preservation check has teeth.
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o750)).unwrap();
        }
        let dir_mode_before = mode_of(&dir);
        plant_corrupt_body(&dir);
        let damaged = std::fs::read(&seg).unwrap();
        let mut buf = Vec::new();
        let e = cmd_repair(&dir, None, true, false, &mut buf).unwrap_err();
        // Exit 3: it quarantined real data loss.
        assert_eq!(e.exit_code(), EXIT_HANDLED_CORRUPTION, "{e}");
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains("applied: quarantined") && text.contains("gave up the damaged records"),
            "reports what it did: {text}"
        );

        // QUARANTINE-not-delete: the corrupt span was COPIED to quarantine/, a forensic blob exists.
        let qdir = dir.join("quarantine");
        assert!(qdir.is_dir(), "quarantine/ was created: {text}");
        let blobs: Vec<_> = std::fs::read_dir(&qdir)
            .unwrap()
            .filter_map(std::result::Result::ok)
            .filter(|e| {
                let n = e.file_name();
                let n = n.to_string_lossy();
                n.starts_with("q-") && n.ends_with(".bin")
            })
            .collect();
        assert_eq!(blobs.len(), 1, "exactly one forensic blob");
        assert!(
            blobs[0]
                .file_name()
                .to_string_lossy()
                .contains("corrupt_record_body"),
            "the blob names the reason: {:?}",
            blobs[0].file_name()
        );

        // The damaged record is still there. The segment is finished, and says that it has one.
        let repaired = std::fs::read(&seg).unwrap();
        assert!(repaired.starts_with(&damaged));
        assert_eq!(repaired.len(), damaged.len() + 32);
        let reader = OfflineReader::open(StdFs::new(dir.clone())).unwrap();
        assert_eq!(reader.segment_ids(), [0, 1]);
        assert_eq!(reader.read_segment(0).unwrap().len(), 5);
        assert_eq!(
            (reader.durable_head().get(), reader.damaged_records()),
            (6, 1)
        );

        // PRESERVED mode: recovery only changes files in place, never recreates the dir.
        assert_eq!(
            mode_of(&dir),
            dir_mode_before,
            "the data dir mode is preserved"
        );
        assert_eq!(mode_of(&dir), 0o750, "the explicit 0750 survives");

        // RECOVERY AGREEMENT: re-running scrub on the repaired dir is now CLEAN (exit 0), proving the
        // repair left a consistent log the broker's next start would accept unchanged.
        let mut buf2 = Vec::new();
        cmd_scrub(&dir, false, &mut buf2).unwrap();
        assert!(
            String::from_utf8(buf2).unwrap().contains("is clean"),
            "the repaired dir scrubs clean"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn repair_apply_exits_5_when_the_lock_is_held() {
        let dir = make_data_dir("repairlocked", 4);
        plant_corrupt_body(&dir);
        // Simulate a running broker by holding the exclusive data-dir lock ourselves.
        dirlock::prepare_data_dir(&dir).unwrap();
        let held = dirlock::DirLock::acquire(&dir).unwrap();
        let before = dir_snapshot(&dir);
        let mut buf = Vec::new();
        let e = cmd_repair(&dir, None, true, false, &mut buf).unwrap_err();
        // Exit 5 (unreachable): repair refuses to touch a live broker's data dir, and changes
        // nothing (the lock blocked it before recovery ran).
        assert_eq!(e.exit_code(), EXIT_UNREACHABLE, "{e}");
        let after = dir_snapshot(&dir);
        assert_eq!(
            before, after,
            "a lock-blocked repair --apply mutates nothing"
        );
        assert!(
            !dir.join("quarantine").exists(),
            "no quarantine when lock-blocked"
        );
        drop(held);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn repair_apply_on_a_clean_dir_exits_0() {
        let dir = make_data_dir("repaircleanapply", 5);
        // A clean dir: --apply takes the lock, runs recovery (which truncates nothing), and exits 0.
        let mut buf = Vec::new();
        cmd_repair(&dir, None, true, false, &mut buf).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(text.contains("is clean"), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- verify (#601, M6-I17) + repair first-class (#604, M6-I18) ------------------------------

    /// Overwrites a group's durable cursor checkpoint with an ARBITRARY committed offset, bypassing
    /// the range-clamp `reset_consumer` enforces, so a test can plant a deliberate cursor-vs-log
    /// MISMATCH (a cursor pointing past the durable head) for `verify` to detect.
    #[cfg(unix)]
    fn plant_cursor_at(dir: &Path, group: &str, committed: u64) {
        use ironbus_core::cursor::AckCursor;
        use ironbus_core::types::Offset;
        use ironbus_storage::checkpoint::Checkpoint;
        use ironbus_storage::fs::Filesystem;
        use ironbus_storage::naming::cursor_checkpoint_name;
        let fs = StdFs::new(dir.to_path_buf());
        let name = cursor_checkpoint_name(group);
        let file = if fs.exists(&name).unwrap() {
            fs.open(&name).unwrap()
        } else {
            let f = fs.create_new(&name).unwrap();
            fs.sync_dir().unwrap();
            f
        };
        let (mut ckpt, _) = Checkpoint::open(file).unwrap();
        let mut payload = Vec::new();
        AckCursor::resume(Offset::new(committed)).encode_snapshot(&mut payload);
        ckpt.write(&payload).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn verify_on_a_clean_dir_exits_0_and_mutates_nothing() {
        let dir = make_data_dir("verifyclean", 5);
        let before = dir_snapshot(&dir);
        let mut buf = Vec::new();
        cmd_verify(&dir, None, false, &mut buf).unwrap(); // exit 0
        let text = String::from_utf8(buf).unwrap();
        assert!(text.contains("is clean"), "clean report: {text}");
        // READ-ONLY: not a single byte changed, and no quarantine subdir was created.
        let after = dir_snapshot(&dir);
        assert_eq!(before, after, "verify must not mutate the data directory");
        assert!(
            !dir.join("quarantine").exists(),
            "verify never creates the quarantine/ subdir (it is read-only)"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn verify_on_a_torn_tail_reports_it_exits_0_and_mutates_nothing() {
        let dir = make_data_dir("verifytorn", 4);
        // Tear three bytes off the active segment: a torn tail (reported skip, NOT data loss).
        let seg = dir.join("seg-0000000000000000.log");
        let f = std::fs::OpenOptions::new().write(true).open(&seg).unwrap();
        let len = f.metadata().unwrap().len();
        f.set_len(len - 3).unwrap();
        f.sync_all().unwrap();
        let before = dir_snapshot(&dir);
        // --json so the structured report is machine-checkable.
        let mut buf = Vec::new();
        cmd_verify(&dir, None, true, &mut buf).unwrap(); // exit 0: torn-tail-only stays clean
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains("\"schema\":\"ironbus.cli.verify.v1\""),
            "versioned schema: {text}"
        );
        assert!(
            text.contains("\"reason\":\"torn_tail\""),
            "reports the torn tail: {text}"
        );
        assert!(
            text.contains("\"data_loss\":false"),
            "torn tail is not data loss: {text}"
        );
        assert!(
            text.contains("\"exit_code\":0"),
            "torn-tail-only is exit 0: {text}"
        );
        assert!(text.contains("\"ok\":true"), "{text}");
        // READ-ONLY: verify detected the torn tail but did NOT truncate it (that is repair's job).
        let after = dir_snapshot(&dir);
        assert_eq!(before, after, "verify must not truncate a torn tail");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn verify_on_a_corrupt_region_reports_the_offset_exits_3_and_mutates_nothing() {
        let dir = make_data_dir("verifycorrupt", 5);
        let seg = dir.join("seg-0000000000000000.log");
        let physical_len = std::fs::metadata(&seg).unwrap().len();
        plant_corrupt_body(&dir);
        let before = dir_snapshot(&dir);
        let mut buf = Vec::new();
        let e = cmd_verify(&dir, None, true, &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_HANDLED_CORRUPTION, "{e}");
        let text = String::from_utf8(buf).unwrap();
        // The corruption is reported WITH its segment + byte offset span ending at EOF.
        assert!(
            text.contains("\"reason\":\"corrupt_record_body\""),
            "{text}"
        );
        assert!(text.contains("\"data_loss\":true"), "{text}");
        assert!(
            text.contains(&format!("\"end\":{physical_len}")),
            "the span ends at the physical EOF {physical_len}: {text}"
        );
        assert!(text.contains("\"exit_code\":3"), "{text}");
        assert!(text.contains("\"ok\":false"), "{text}");
        // READ-ONLY: verify detected the corruption but did NOT quarantine or truncate it.
        let after = dir_snapshot(&dir);
        assert_eq!(
            before, after,
            "verify must not quarantine/truncate a corrupt region"
        );
        assert!(
            !dir.join("quarantine").exists(),
            "verify never creates quarantine/ (that is repair's job)"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The offline reader shares the code of a start, and so its errors.
    #[cfg(unix)]
    #[test]
    fn errors_of_a_start_count_as_corruption() {
        let sequence = StorageError::RecoveredSequenceMismatch {
            index: 3,
            expected: 3,
            found: 5,
        };
        let caps =
            StorageError::ExcessiveRecoveryLoss(ironbus_storage::loss::CapViolation::Global {
                total_bytes_skipped: 20,
                cap: 10,
            });
        for error in [sequence, caps] {
            let error = map_offline_err(Path::new("data"), &error);
            assert_eq!(error.exit_code(), EXIT_CORRUPT);
        }
    }

    #[cfg(unix)]
    #[test]
    fn verify_detects_a_cursor_vs_log_mismatch() {
        let dir = make_data_dir("verifycursor", 5);
        // Plant a cursor for "orders" pointing PAST the durable head (head is 5): an out-of-range
        // cursor-vs-log mismatch the broker would clamp on next start. verify reports it.
        plant_cursor_at(&dir, "orders", 999);
        let before = dir_snapshot(&dir);
        let mut buf = Vec::new();
        let e = cmd_verify(&dir, None, true, &mut buf).unwrap_err();
        // Exit 3 even though the LOG itself is clean: a cursor mismatch is an integrity finding.
        assert_eq!(e.exit_code(), EXIT_HANDLED_CORRUPTION, "{e}");
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains(
                "\"group\":\"orders\",\"committed\":999,\"in_range\":false,\"past_end\":true"
            ),
            "reports the out-of-range cursor: {text}"
        );
        assert!(text.contains("\"cursor_mismatches\":1"), "{text}");
        assert!(
            text.contains("\"data_loss_bytes\":0"),
            "the log is clean: {text}"
        );
        assert!(text.contains("\"exit_code\":3"), "{text}");
        // READ-ONLY: verify reported the mismatch but did NOT rewrite the cursor (that is repair).
        let after = dir_snapshot(&dir);
        assert_eq!(before, after, "verify must not rewrite a mismatched cursor");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn verify_on_a_missing_dir_is_not_found() {
        let dir =
            std::env::temp_dir().join(format!("ironbus-cli-verifyabsent-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut buf = Vec::new();
        let e = cmd_verify(&dir, None, false, &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_NOT_FOUND, "{e}");
    }

    #[cfg(unix)]
    #[test]
    fn repair_apply_is_confirmation_gated_a_bare_apply_is_refused_and_changes_nothing() {
        let dir = make_data_dir("repairgate", 5);
        plant_corrupt_body(&dir);
        let before = dir_snapshot(&dir);
        // A MUTATING --apply WITHOUT --force is refused (exit 1, usage), so repair never silently
        // destroys: the gate is checked before any lock or recovery, so nothing changes.
        let e = run_repair(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--apply".to_string(),
            ],
            &mut Vec::new(),
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE, "a bare --apply is refused: {e}");
        assert!(
            format!("{e}").contains("--force"),
            "the error names the confirmation flag: {e}"
        );
        let after = dir_snapshot(&dir);
        assert_eq!(before, after, "a refused --apply mutates nothing");
        assert!(
            !dir.join("quarantine").exists(),
            "no quarantine on a refused --apply"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn repair_force_without_apply_is_a_usage_error() {
        let dir = make_data_dir("repairforcenoapply", 3);
        // --force alone (no --apply) is rejected: the read-only plan mutates nothing, so confirming
        // a mutation that never runs would mislead the operator.
        let e = run_repair(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--force".to_string(),
            ],
            &mut Vec::new(),
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE, "{e}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn repair_apply_force_preserves_every_committed_record() {
        let dir = make_data_dir("repaircommitted", 6);
        // Capture the committed records (offsets 0..5) BEFORE corrupting + repairing. The corruption
        // is in the LAST frame only, so the repair must drop just that span and keep the rest.
        let committed_before: Vec<String> = {
            let reader = OfflineReader::open(StdFs::new(dir.clone())).unwrap();
            let mut payloads = Vec::new();
            for &id in reader.segment_ids() {
                for rec in reader.read_segment(id).unwrap() {
                    payloads.push(String::from_utf8(rec.payload.to_vec()).unwrap());
                }
            }
            payloads
        };
        plant_corrupt_body(&dir);
        // Run through the real parser so the --apply --force gate is exercised end to end.
        let (out, code) = {
            let owned = vec![
                "repair".to_string(),
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--apply".to_string(),
                "--force".to_string(),
            ];
            let mut buf = Vec::new();
            match run(&owned, &mut buf) {
                Ok(()) => (String::from_utf8(buf).unwrap(), 0u8),
                Err(e) => (String::from_utf8(buf).unwrap(), e.exit_code()),
            }
        };
        assert_eq!(
            code, EXIT_HANDLED_CORRUPTION,
            "repaired real data loss: {out}"
        );
        assert!(out.contains("applied: quarantined"), "{out}");

        // PRESERVED committed data: every record EXCEPT the corrupt last one survives, in order. The
        // corruption took the final frame, so the repaired log holds the leading committed prefix.
        let committed_after: Vec<String> = {
            let reader = OfflineReader::open(StdFs::new(dir.clone())).unwrap();
            let mut payloads = Vec::new();
            for &id in reader.segment_ids() {
                for rec in reader.read_segment(id).unwrap() {
                    payloads.push(String::from_utf8(rec.payload.to_vec()).unwrap());
                }
            }
            payloads
        };
        assert!(
            !committed_after.is_empty() && committed_after.len() < committed_before.len(),
            "the repair kept the committed prefix and dropped only the corrupt tail: before={committed_before:?} after={committed_after:?}"
        );
        assert_eq!(
            committed_after.as_slice(),
            &committed_before[..committed_after.len()],
            "the surviving records are the exact leading prefix of the originals (committed data preserved, in order)"
        );
        // FORENSICS preserved: the corrupt bytes were COPIED into quarantine/, never deleted.
        assert!(
            dir.join("quarantine").is_dir(),
            "forensic quarantine preserved"
        );
        // The repaired dir now verifies CLEAN, proving a consistent prefix.
        let mut vbuf = Vec::new();
        cmd_verify(&dir, None, false, &mut vbuf).unwrap();
        assert!(
            String::from_utf8(vbuf).unwrap().contains("is clean"),
            "the repaired dir verifies clean"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn dump_raw_and_require_dict_on_raw_stored_records_render_the_historical_form() {
        // The #92 flags are LIVE since #430 wired the write path, but a RAW-STORED record (here:
        // sub-threshold payloads, stored raw even under the default lz4) renders exactly the
        // historical field set under both flags: `--raw` changes nothing for an uncompressed
        // frame, and `--require-dict` never trips because no record references a dictionary.
        let dir = make_data_dir("dumpraw", 3);
        let mut buf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--raw".to_string(),
                "--require-dict".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert_eq!(text.lines().count(), 3, "all three records dump: {text}");
        assert!(text.contains("codec=none"), "{text}");
        assert!(
            !text.contains("decoded="),
            "a raw-stored record keeps the historical field set (no decode involved): {text}"
        );
        // --raw/--require-dict are rejected against the DLQ sink as a usage error. Not because
        // the DLQ is compression-free (a compressed record CAN dead-letter, flag intact, and the
        // redrive preserves the flag): the DLQ view renders the sink's entry form, where neither
        // flag applies.
        let mut bad = Vec::new();
        let e = run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--dlq".to_string(),
                "--raw".to_string(),
            ],
            &mut bad,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A data directory whose single record was written through the REAL wired serve path
    /// (`open_disk_engine`, #430) with the given codec arg and a ~400-byte compressible payload
    /// (well over the 64-byte raw-store threshold), for the dump codec-surface tests.
    #[cfg(unix)]
    fn make_codec_data_dir(tag: &str, codec: CompressionArg) -> (std::path::PathBuf, Vec<u8>) {
        let payload: Vec<u8> = b"edge node telemetry "
            .iter()
            .copied()
            .cycle()
            .take(400)
            .collect();
        let dir = std::env::temp_dir().join(format!("ironbus-cli-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = ServeConfig {
            consume_longpoll_ms: 0,
            compression: codec,
            ..test_serve_config(64, 1)
        };
        let mut engine = open_disk_engine(&dir, &config, &[], &[]).unwrap();
        engine
            .produce(&Append {
                timestamp_ms: 100,
                flags: RecordFlags::EMPTY,
                key: b"k",
                headers: b"",
                payload: &payload,
            })
            .unwrap();
        drop(engine);
        (dir, payload)
    }

    #[cfg(unix)]
    #[test]
    fn dump_decodes_an_lz4_record_and_raw_shows_the_stored_frame() {
        // A broker served with --compression lz4 (#430): the decoded (default) dump renders the
        // REAL stored codec and the ORIGINAL payload length with decoded=true; --raw renders the
        // stored (descriptor + stream) frame, strictly smaller, with no decode involved.
        let (dir, payload) = make_codec_data_dir("dumplz4", CompressionArg::Lz4);

        let mut buf = Vec::new();
        run_dump(
            &["--data-dir".to_string(), dir.display().to_string()],
            &mut buf,
        )
        .unwrap();
        let text = String::from_utf8(buf).unwrap();
        let expected = format!(
            "bytes={} key_bytes=1 crc=ok codec=lz4 decoded=true",
            payload.len()
        );
        assert!(
            text.contains(&expected),
            "the decoded dump shows the real codec and the original length: {text}"
        );

        let mut buf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--raw".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        let raw_text = String::from_utf8(buf).unwrap();
        assert!(raw_text.contains("codec=lz4"), "{raw_text}");
        assert!(
            !raw_text.contains("decoded="),
            "--raw shows the on-disk frame, no decode: {raw_text}"
        );
        let stored_bytes: usize = raw_text
            .split_whitespace()
            .find_map(|tok| tok.strip_prefix("bytes="))
            .and_then(|v| v.parse().ok())
            .expect("the raw line carries bytes=");
        assert!(
            stored_bytes < payload.len(),
            "the stored frame ({stored_bytes}) undercuts the original ({})",
            payload.len()
        );

        // The NDJSON form carries the same surface (the frozen #92 schema fields).
        let mut buf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--json".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        let json_text = String::from_utf8(buf).unwrap();
        assert!(
            json_text.contains("\"codec\":\"lz4\",\"decoded\":true"),
            "{json_text}"
        );
        assert!(
            json_text.contains(&format!("\"bytes\":{}", payload.len())),
            "{json_text}"
        );

        // --require-dict does not trip: the lz4 path never references a dictionary (dict_id 0).
        let mut buf = Vec::new();
        run_dump(
            &[
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--require-dict".to_string(),
            ],
            &mut buf,
        )
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn dump_on_a_compression_none_dir_renders_the_historical_form() {
        // The same compressible payload under --compression none: stored raw, and the dump line
        // is byte-for-byte the historical field set (codec none, no decoded field), pinning that
        // the off switch leaves the inspection surface untouched.
        let (dir, payload) = make_codec_data_dir("dumpnone", CompressionArg::None);
        let mut buf = Vec::new();
        run_dump(
            &["--data-dir".to_string(), dir.display().to_string()],
            &mut buf,
        )
        .unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(
            text.contains(&format!(
                "bytes={} key_bytes=1 crc=ok codec=none",
                payload.len()
            )),
            "{text}"
        );
        assert!(!text.contains("decoded="), "{text}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Starts an in-process broker over an in-memory filesystem (cross-platform), returning
    /// the bound address, a shutdown flag, and the serve thread handle.
    fn start_inmem_server() -> (
        std::net::SocketAddr,
        Arc<AtomicBool>,
        std::thread::JoinHandle<()>,
    ) {
        let engine = Engine::open(
            InMemoryFs::new(),
            SystemClock::new(),
            EngineConfig {
                min_splice_bytes: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                consume_longpoll_ms: 0,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig::default(),
                delivery: DeliveryConfig::new(5, false, Vec::new()).unwrap(),
                max_in_flight: 16,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: DEFAULT_MAX_GROUPS,
                max_streams: DEFAULT_MAX_STREAMS,
                max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
                max_metric_streams: ironbus_server::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: 0,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: ironbus_server::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert in this test EngineConfig.
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap();
        // The actor join handle is detached here (these wire-only tests do not inspect the engine):
        // when the server thread drops its handle on stop, the actor's channel disconnects and it
        // drains and exits on its own.
        let (addr, shutdown, handle, _actor) = serve_engine(engine, 16);
        (addr, shutdown, handle)
    }

    #[test]
    fn pub_then_sub_with_ack_round_trip() {
        let (addr, shutdown, handle) = start_inmem_server();
        let a = addr.to_string();

        let mut published = Vec::new();
        cmd_pub(
            &a,
            &LoginFlags::default(),
            b"the-key",
            b"",
            b"hello-cli",
            &mut published,
        )
        .unwrap();
        assert_eq!(String::from_utf8(published).unwrap(), "0\n");

        let mut consumed = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Ack,
            &mut consumed,
        )
        .unwrap();
        let text = String::from_utf8(consumed).unwrap();
        assert!(text.contains("#0 gen="), "missing offset line: {text}");
        assert!(text.contains("key=the-key"), "missing key: {text}");
        assert!(
            text.contains("payload=hello-cli"),
            "missing payload: {text}"
        );
        assert!(text.contains("ack committed"), "missing ack: {text}");
        assert!(
            text.contains("fetched 1 message(s)"),
            "missing count: {text}"
        );

        // Acked: a second sub sees nothing.
        let mut again = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Peek,
            &mut again,
        )
        .unwrap();
        assert_eq!(String::from_utf8(again).unwrap(), "fetched 0 message(s)\n");

        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
    }

    /// Builds an in-memory engine with one group marked BROADCAST (#288), for the cumulative-ack
    /// CLI test: the group accepts the verb, so `cmd_cumulative_ack` drives the real engine path.
    fn engine_with_broadcast_group(group: &str) -> Engine<InMemoryFs, SystemClock> {
        let mut engine = Engine::open(
            InMemoryFs::new(),
            SystemClock::new(),
            EngineConfig {
                min_splice_bytes: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                consume_longpoll_ms: 0,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig::default(),
                delivery: DeliveryConfig::new(5, false, Vec::new()).unwrap(),
                max_in_flight: 16,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: DEFAULT_MAX_GROUPS,
                max_streams: DEFAULT_MAX_STREAMS,
                max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
                max_metric_streams: ironbus_server::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: 0,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: ironbus_server::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert in this test EngineConfig.
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap();
        engine.set_broadcast_in(group, true).unwrap();
        engine
    }

    #[test]
    fn cumulative_ack_subcommand_drives_the_engine_path() {
        // The `cumulative-ack` subcommand (#288) commits a broadcast group's cursor up to --up-to,
        // and the server rejects it for a competing group. Drives the real engine over the wire.
        let (addr, shutdown, handle, actor) =
            serve_engine(engine_with_broadcast_group("bcast"), 16);
        let a = addr.to_string();
        // Produce four records so up_to == 3 is within the durable head.
        for _ in 0..4 {
            let mut published = Vec::new();
            cmd_pub(&a, &LoginFlags::default(), b"", b"", b"x", &mut published).unwrap();
        }
        // Cumulative ack the broadcast group up to 3: succeeds and prints the committed line.
        let mut out = Vec::new();
        run_cumulative_ack(
            &[
                "--addr".to_string(),
                a.clone(),
                "--group".to_string(),
                "bcast".to_string(),
                "--up-to".to_string(),
                "3".to_string(),
            ],
            &mut out,
        )
        .unwrap();
        let text = String::from_utf8(out).unwrap();
        assert!(
            text.contains("cumulative ack committed group `bcast` up to offset 3"),
            "cumulative-ack output: {text}"
        );
        // A competing group (the default, not broadcast) is rejected: the verb maps the server Err
        // to an internal CliError, so the call fails (the safety trap holds through the CLI too).
        let mut out = Vec::new();
        let err = run_cumulative_ack(
            &[
                "--addr".to_string(),
                a.clone(),
                "--up-to".to_string(),
                "2".to_string(),
            ],
            &mut out,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("competing work-group"),
            "expected a work-group rejection, got: {err}"
        );
        // A missing --up-to is a usage error before any connection.
        let mut out = Vec::new();
        let usage = run_cumulative_ack(&["--group".to_string(), "bcast".to_string()], &mut out)
            .unwrap_err();
        assert!(matches!(usage, CliError::Usage(_)), "got {usage:?}");

        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
        let _ = recover_engine(actor);
    }

    #[test]
    fn sub_with_a_group_fetches_from_that_group() {
        let (addr, shutdown, handle) = start_inmem_server();
        let a = addr.to_string();
        let mut published = Vec::new();
        cmd_pub(
            &a,
            &LoginFlags::default(),
            b"",
            b"",
            b"grouped",
            &mut published,
        )
        .unwrap();
        // A named group fetches and acks the message.
        let mut consumed = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "team-a",
            10,
            Disposition::Ack,
            &mut consumed,
        )
        .unwrap();
        let text = String::from_utf8(consumed).unwrap();
        assert!(text.contains("payload=grouped"), "group fetch: {text}");
        assert!(text.contains("ack committed"), "{text}");
        // A different group has an independent cursor, so it still sees the message.
        let mut other = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "team-b",
            10,
            Disposition::Peek,
            &mut other,
        )
        .unwrap();
        assert!(
            String::from_utf8(other)
                .unwrap()
                .contains("payload=grouped"),
            "a second group independently sees the message"
        );
        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
    }

    #[test]
    fn sub_on_an_empty_queue_reports_zero() {
        let (addr, shutdown, handle) = start_inmem_server();
        let mut buf = Vec::new();
        cmd_sub(
            &addr.to_string(),
            &LoginFlags::default(),
            "",
            5,
            Disposition::Ack,
            &mut buf,
        )
        .unwrap();
        assert_eq!(String::from_utf8(buf).unwrap(), "fetched 0 message(s)\n");
        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
    }

    #[test]
    fn run_dispatches_help_without_a_server() {
        let mut buf = Vec::new();
        run(&["help".to_string()], &mut buf).unwrap();
        assert!(String::from_utf8(buf).unwrap().contains("USAGE:"));
    }

    #[test]
    fn run_dispatches_version_without_a_server() {
        // `version`, `--version`, and `-V` are the same deterministic, broker-free, socket-free
        // line `ironbus <version>`, exit 0. This is exactly what the #100 cross-build smoke
        // executes on each target, so assert the program name and the compiled version. The
        // expected version uses the SAME `option_env!(...).unwrap_or(...)` fallback the verb uses,
        // so this passes when `IRONBUS_BUILD_VERSION` is unset (the normal dev/CI/test case, where
        // both sides resolve to `CARGO_PKG_VERSION`) AND when the rolling-release workflow sets it.
        let expected = option_env!("IRONBUS_BUILD_VERSION").unwrap_or(env!("CARGO_PKG_VERSION"));
        for form in ["version", "--version", "-V"] {
            let mut buf = Vec::new();
            run(&[form.to_string()], &mut buf).unwrap();
            let out = String::from_utf8(buf).unwrap();
            assert_eq!(out, format!("ironbus {expected}\n"));
        }
    }

    #[test]
    fn unknown_subcommand_is_a_usage_error() {
        let mut buf = Vec::new();
        let e = run(&["frobnicate".to_string()], &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("frobnicate")),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn no_subcommand_is_a_usage_error() {
        let mut buf = Vec::new();
        assert_eq!(run(&[], &mut buf).unwrap_err().exit_code(), EXIT_USAGE);
    }

    #[test]
    fn bad_max_is_a_usage_error_before_connecting() {
        // A parse error must surface (exit 1) without ever dialing a broker.
        let mut buf = Vec::new();
        let e = run(
            &[
                "sub".to_string(),
                "--max".to_string(),
                "not-a-number".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max")),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn a_missing_flag_value_is_a_usage_error() {
        let mut buf = Vec::new();
        let e = run(&["pub".to_string(), "--key".to_string()], &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--key")),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_requires_a_data_dir() {
        let mut buf = Vec::new();
        let e = run(&["serve".to_string()], &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--data-dir")),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    // --- `config validate` / `serve --check-only` (#637, V2-M7). ---

    fn argv(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn config_validate_accepts_a_valid_serve_config_and_exits_zero_without_serving() {
        // A valid loopback serve config validates ok with NO side effect (no listener, no lock, no
        // engine): the verb returns Ok and prints "ok". Loopback `--addr` needs no auth/TLS, so the
        // fail-closed bind invariant passes.
        let mut buf = Vec::new();
        run(
            &argv(&[
                "config",
                "validate",
                "--addr",
                "127.0.0.1:0",
                "--data-dir",
                "/tmp/ironbus-cli-validate-never-created",
            ]),
            &mut buf,
        )
        .unwrap();
        assert!(
            String::from_utf8_lossy(&buf).contains("ok: serve config is valid"),
            "{}",
            String::from_utf8_lossy(&buf)
        );
    }

    #[test]
    fn serve_check_only_validates_and_exits_without_serving() {
        // The serve-path twin: `serve --check-only` runs the same validator and returns Ok with the
        // broker NOT started (no bind). Same valid config as above.
        let mut buf = Vec::new();
        run(
            &argv(&[
                "serve",
                "--check-only",
                "--addr",
                "127.0.0.1:0",
                "--data-dir",
                "/tmp/ironbus-cli-checkonly-never-created",
            ]),
            &mut buf,
        )
        .unwrap();
        assert!(
            String::from_utf8_lossy(&buf).contains("broker not started"),
            "{}",
            String::from_utf8_lossy(&buf)
        );
    }

    #[test]
    fn config_validate_rejects_the_same_config_serve_rejects_at_startup() {
        // FAITHFULNESS: `config validate` must reject EXACTLY what `serve` rejects at startup. Drive
        // both with the SAME invalid config (a zero --max-deliver without the opt-in) and assert both
        // fail with the SAME frozen usage exit code and the SAME flag in the message.
        let bad = argv(&[
            "--addr",
            "127.0.0.1:0",
            "--data-dir",
            "/tmp/ironbus-cli-validate-bad",
            "--max-deliver",
            "0",
        ]);
        let mut serve_args = vec!["serve".to_string()];
        serve_args.extend(bad.iter().cloned());
        let mut validate_args = vec!["config".to_string(), "validate".to_string()];
        validate_args.extend(bad.iter().cloned());

        let mut b1 = Vec::new();
        let serve_err = run(&serve_args, &mut b1).unwrap_err();
        let mut b2 = Vec::new();
        let validate_err = run(&validate_args, &mut b2).unwrap_err();

        assert_eq!(serve_err.exit_code(), EXIT_USAGE);
        assert_eq!(validate_err.exit_code(), EXIT_USAGE);
        // Same message shape (both name --max-deliver), proving the same validator ran.
        match (serve_err, validate_err) {
            (CliError::Usage(s), CliError::Usage(v)) => {
                assert!(s.contains("--max-deliver"), "serve: {s}");
                assert_eq!(s, v, "config validate and serve must reject identically");
            }
            other => panic!("expected both Usage, got {other:?}"),
        }
    }

    #[test]
    fn config_validate_rejects_a_missing_data_dir_for_disk_storage() {
        // The data-dir rule is part of the validator, so `config validate` catches it (exit 1).
        let mut buf = Vec::new();
        let e = run(
            &argv(&["config", "validate", "--addr", "127.0.0.1:0"]),
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--data-dir"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn config_needs_a_known_sub_verb() {
        let mut buf = Vec::new();
        assert_eq!(
            run(&argv(&["config"]), &mut buf).unwrap_err().exit_code(),
            EXIT_USAGE
        );
        let e = run(&argv(&["config", "frobnicate"]), &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("validate"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    // `#[cfg(unix)]`: the StrictModes secret-file permission check runs only on Unix (POSIX mode
    // bits), so a world-readable-secret rejection is a Unix-only property; the test stages a 0o644
    // file via `PermissionsExt`. Gated so the Windows build compiles (the recurring cfg precedent).
    #[cfg(unix)]
    #[test]
    fn config_validate_rejects_a_world_readable_secret_file_fail_closed_via_the_full_validator() {
        // A configured secret reference (the `--auth-config` identity table) that is group/world-
        // readable is refused fail-closed by the SAME validator `serve` runs, so `config validate`
        // catches it BEFORE a real startup would — and never reads the file contents.
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.toml");
        let mut f = std::fs::File::create(&path).unwrap();
        // A well-formed identity table (so it would parse) — but the PERMISSIONS fail first.
        writeln!(
            f,
            "[[identity]]\nname = \"x\"\nscopes = [\"publish\"]\nmtls_san = [\"spiffe://x/y\"]"
        )
        .unwrap();
        drop(f);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();

        let mut buf = Vec::new();
        let e = run(
            &argv(&[
                "config",
                "validate",
                "--addr",
                "127.0.0.1:0",
                "--data-dir",
                "/tmp/ironbus-cli-validate-secret",
                "--auth-config",
                path.to_str().unwrap(),
            ]),
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => {
                assert!(m.contains("group- or world-accessible"), "{m}");
                assert!(m.contains("contents were not read"), "never reads: {m}");
            }
            other => panic!("expected Usage, got {other:?}"),
        }

        // Tightening it to 0o600 makes the SAME config validate ok (the secret ref now resolves and
        // the table parses). Owned by the test user, so the owner check passes too.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let mut buf2 = Vec::new();
        run(
            &argv(&[
                "config",
                "validate",
                "--addr",
                "127.0.0.1:0",
                "--data-dir",
                "/tmp/ironbus-cli-validate-secret",
                "--auth-config",
                path.to_str().unwrap(),
            ]),
            &mut buf2,
        )
        .unwrap();
        assert!(String::from_utf8_lossy(&buf2).contains("ok: serve config is valid"));
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_deliver() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-deliver".to_string(),
                "lots".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-deliver"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_zero_max_deliver() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-md0-never-created".to_string(),
                "--max-deliver".to_string(),
                "0".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("at least 1"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_an_unlimited_max_deliver() {
        // u32::MAX is also "unlimited" (the lease counter saturates), so it is a usage error,
        // not an internal error, just like 0.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-mdmax-never-created".to_string(),
                "--max-deliver".to_string(),
                u32::MAX.to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("unlimited"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    // A platform-independent baseline `ServeConfig` for the validation-level tests (the engine and
    // socket are never opened, so it needs no Unix gate). Defaults mirror the production defaults.
    fn validation_config() -> ServeConfig {
        ServeConfig {
            consume_longpoll_ms: 0,
            zero_copy_sendfile: true,
            min_splice_bytes: ironbus_server::engine::DEFAULT_MIN_SPLICE_BYTES,
            // V2-M4 routing (#549/#551) at its inert defaults, mirroring production.
            default_message_ttl_ms: 0,
            max_delay_ms: DEFAULT_MAX_DELAY_MS,
            dead_letter_exchange: Vec::new(),
            dead_letter_expired: false,
            profile: Profile::Balanced,
            profile_schema_version: PROFILE_SCHEMA_VERSION,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            checkpoint_interval: DEFAULT_CHECKPOINT_INTERVAL,
            max_deliver: DEFAULT_MAX_DELIVER,
            allow_unlimited_deliver: false,
            backoff_ms: Vec::new(),
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            consumer_credit: DEFAULT_CONSUMER_CREDIT,
            consumer_credit_bytes: DEFAULT_CONSUMER_CREDIT_BYTES,
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
            max_total_bytes: DEFAULT_MAX_TOTAL_BYTES,
            min_free_bytes: None,
            tindex_stride_records: DEFAULT_TINDEX_STRIDE_RECORDS,
            max_retained_bytes: DEFAULT_MAX_RETAINED_BYTES,
            max_age_ms: DEFAULT_MAX_AGE_MS,
            max_messages: DEFAULT_MAX_MESSAGES,
            // Key compaction (#337) is OFF by default.
            compact: false,
            max_groups: DEFAULT_MAX_GROUPS,
            shares_keys: false,
            max_streams: DEFAULT_MAX_STREAMS,
            max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
            group_idle_evict_ms: DEFAULT_GROUP_IDLE_EVICT_MS,
            group_expiry_ms: DEFAULT_GROUP_EXPIRY_MS,
            ram_ceiling_bytes: DEFAULT_RAM_CEILING_BYTES,
            disk_full_policy: DiskFullPolicyArg::DropNew,
            storage_mode: StorageModeArg::PerStream,
            // A single append shard = today's single-actor write plane (#811, the inert K=1 default).
            append_shards: 1,
            visibility_ms: DEFAULT_VISIBILITY_MS,
            enable_admin: false,
            enable_otlp_export: false,
            otlp_endpoint: None,
            otlp_sample_ratio: DEFAULT_OTLP_SAMPLE_RATIO,
            health_liveness_window_ms: DEFAULT_HEALTH_LIVENESS_WINDOW_MS,
            actor_watchdog_bound_ms: DEFAULT_ACTOR_WATCHDOG_BOUND_MS,
            health_allow_public: false,
            dedup_max_ids: DEFAULT_DEDUP_MAX_IDS,
            dedup_window_ms: DEFAULT_DEDUP_WINDOW_MS,
            dedup_max_producers: DEFAULT_DEDUP_MAX_PRODUCERS,
            // #909: the shipped default prepared cap (the guard is off unless a ceiling is set).
            max_prepared: DEFAULT_MAX_PREPARED,
            max_prepared_bytes: 0,
            txn_timeout_ms: DEFAULT_TXN_TIMEOUT_MS,
            // The default durable level (#341): a test config that does not opt in stays power-loss
            // safe (ack-implies-durable), so an unrelated test never accidentally relaxes durability.
            durability_level: DurabilityLevelArg::Sync,
            // The default compression codec (#387): lz4 per ADR-0003.
            io_mode: ironbus_storage::substrate::IoMode::Buffered,
            compression: CompressionArg::Lz4,
            flush_interval_ms: DEFAULT_FLUSH_INTERVAL_MS,
            flush_max_bytes: DEFAULT_FLUSH_MAX_BYTES,
            commit_gather_us: 0,
            // The pipelined tier's dirty-byte bound (#1040) OFF in the test configs: the
            // validation/serve tests pin behavior independent of the throttle.
            sync_max_dirty_bytes: 0,
            async_loss_ack: false,
            // The default storage backend (#443): the durable on-disk store, no ephemeral consent.
            storage: StorageArg::Disk,
            ephemeral_loss_ack: false,
            // Backpressure controls (#68, #69) default to inert in this config builder.
            codel_target_ms: 0,
            codel_interval_ms: DEFAULT_CODEL_INTERVAL_MS,
            retry_budget_ratio_per_million: 0,
            retry_budget_window_ms: DEFAULT_RETRY_BUDGET_WINDOW_MS,
            fire_and_forget_msg_rate: 0,
            fire_and_forget_byte_rate: 0,
            fire_and_forget_refill_ms: DEFAULT_FIRE_AND_FORGET_REFILL_MS,
            egress_limit: DEFAULT_EGRESS_LIMIT,
            wal_fsync_headroom_bytes: DEFAULT_WAL_FSYNC_HEADROOM_BYTES,
            // #637 drain timeout + #635 audit sink: the test broker uses the shipped defaults (the
            // drain timeout) / off (no audit sink), so these validation/precedence tests are unaffected.
            drain_timeout_ms: DEFAULT_DRAIN_TIMEOUT_MS,
            audit_log: None,
            log_level: LogLevel::default(),
            damaged_segments: DamagedSegments::default(),
            encryption_key: None,
        }
    }

    #[test]
    fn validate_rejects_unlimited_max_deliver_without_the_opt_in() {
        // 0 and u32::MAX both mean unlimited; without --allow-unlimited-deliver each is a usage
        // error, and the message points the operator at the opt-in flag (#63).
        for max in [0, u32::MAX] {
            let cfg = ServeConfig {
                consume_longpoll_ms: 0,
                max_deliver: max,
                allow_unlimited_deliver: false,
                ..validation_config()
            };
            match validate_serve_config(&cfg) {
                Err(CliError::Usage(m)) => {
                    assert!(m.contains("--allow-unlimited-deliver"), "{m}");
                }
                other => panic!("expected a usage error for max_deliver={max}, got {other:?}"),
            }
        }
    }

    #[test]
    fn validate_accepts_unlimited_max_deliver_with_the_opt_in() {
        // The same unlimited caps are accepted once the operator opts in (#63). The accompanying
        // startup WARN is emitted by cmd_serve; validation only stops rejecting.
        for max in [0, u32::MAX] {
            let cfg = ServeConfig {
                consume_longpoll_ms: 0,
                max_deliver: max,
                allow_unlimited_deliver: true,
                ..validation_config()
            };
            assert!(
                validate_serve_config(&cfg).is_ok(),
                "unlimited max_deliver={max} should be accepted with the opt-in"
            );
        }
    }

    #[test]
    fn validate_accepts_a_config_with_no_ram_ceiling() {
        // The default ceiling is 0 (unset): the refuse-to-boot guard is OFF, so the server-sized
        // balanced defaults (far over 64 MiB by design) validate cleanly.
        let cfg = validation_config();
        assert_eq!(cfg.ram_ceiling_bytes, 0);
        assert!(validate_serve_config(&cfg).is_ok());
    }

    #[test]
    fn validate_accepts_edge_tiny_caps_under_the_64_mib_ceiling() {
        // The edge-tiny knobs (32 conns, 256 KiB byte budget, 64 groups, 256 in-flight) under the
        // 64 MiB ceiling, INCLUDING the preset's LOWERED dedup caps (#878): the worst-case
        // bounded-buffer footprint (~26 MiB, ~11 MiB of which is the dedup term) fits, so the broker
        // boots.
        let cfg = ServeConfig {
            consume_longpoll_ms: 0,
            max_connections: 32,
            consumer_credit: 8,
            consumer_credit_bytes: 256 * 1024,
            max_groups: 64,
            max_streams: 64,
            max_open_streams: 64,
            max_in_flight: 256,
            ram_ceiling_bytes: EDGE_TINY_RAM_CEILING,
            // The edge-tiny preset lowers these (#878); with the shipped 4096 * 100_000 defaults the
            // ~269 GiB dedup term would (correctly) refuse to boot.
            dedup_max_ids: 256,
            dedup_max_producers: 64,
            // #909: the edge-tiny preset also lowers the prepared cap (each slot is a maximal frame);
            // the shipped default (65_536) would imply ~1 TiB of half messages and refuse to boot.
            max_prepared: 2,
            ..validation_config()
        };
        assert!(
            validate_serve_config(&cfg).is_ok(),
            "edge-tiny caps (with lowered dedup + prepared) fit under the 64 MiB ceiling, so the broker \
             must boot"
        );
    }

    /// A message takes more memory if the consumers of its group share keys. The small profile has room for that, but a
    /// ceiling can be too low only because of such a group.
    #[test]
    fn a_key_shared_group_counts_for_the_ram_ceiling() {
        let is_accepted = |more: &[&str]| {
            let args = [&["--profile", "edge-tiny"], more].concat();
            let parsed = parse_serve_flags(&serve_args(&args)).unwrap();
            validate_serve_config(&parsed.config).is_ok()
        };
        let group = ["--key-shared-group", "orders"];
        let ceiling = ["--ram-ceiling-bytes", "65000000"];
        assert!(is_accepted(&group));
        assert!(is_accepted(&ceiling));
        assert!(!is_accepted(&[group, ceiling].concat()));
    }

    /// The keys that a compaction remembers count for the ceiling. If that is low, it remembers fewer of them.
    #[test]
    fn a_compaction_counts_for_the_ram_ceiling() {
        let config = |args: &[&str]| parse_serve_flags(&serve_args(args)).unwrap().config;
        let is_accepted = |args: &[&str]| validate_serve_config(&config(args)).is_ok();
        let tiny = ["--profile", "edge-tiny", "--compact"];
        let lower = [&tiny[..2], &["--ram-ceiling-bytes", "65000000"]].concat();
        assert!(is_accepted(&tiny));
        assert!(is_accepted(&lower));
        assert!(!is_accepted(&[&lower[..], &["--compact"]].concat()));

        let max_keys = |args: &[&str]| compaction_config(&config(args)).max_keys;
        assert_eq!(max_keys(&tiny), 57_344);
        assert_eq!(max_keys(&["--compact"]), DEFAULT_MAX_KEYS);
        let generous = ["--compact", "--ram-ceiling-bytes", "100000000000"];
        assert_eq!(max_keys(&generous), DEFAULT_MAX_KEYS);
        let off = compaction_config(&config(&[]));
        assert!(!off.enabled && off.memory_bytes() == 0);

        // In memory, there must be room for a quarter of the store, too.
        let in_memory = |bytes: &str, more: &[&str]| {
            let store = ["--storage", "memory", "--ephemeral-loss-ack"];
            is_accepted(&[&tiny[..2], &store, &["--max-total-bytes", bytes], more].concat())
        };
        assert!(in_memory("2300000", &[]) && !in_memory("2400000", &[]));
        assert!(in_memory("130000", &["--compact"]) && !in_memory("140000", &["--compact"]));
    }

    #[test]
    fn validate_refuses_edge_tiny_with_a_blown_up_max_prepared() {
        // #909: edge-tiny FITS at its lowered `--max-prepared` (2 slots), but restoring the shipped
        // default (65_536) under the same 64 MiB ceiling implies ~1 TiB of buffered half-message
        // payloads — provably over, so the guard refuses to boot. This is the txn sibling of the #878
        // dedup refusal and the exact defect #909 closes: pre-#909 the guard did not charge the prepared
        // payloads, so an edge box booted under 64 MiB yet a `TxnPrepare` flood of distinct txn_ids could
        // pin the default 65_536 maximal records in RAM and OOM it.
        let cfg = ServeConfig {
            consume_longpoll_ms: 0,
            max_connections: 32,
            consumer_credit: 8,
            consumer_credit_bytes: 256 * 1024,
            max_groups: 64,
            max_streams: 64,
            max_open_streams: 64,
            max_in_flight: 256,
            ram_ceiling_bytes: EDGE_TINY_RAM_CEILING,
            dedup_max_ids: 256,
            dedup_max_producers: 64,
            // The BLOWN knob: the shipped default prepared cap under the tiny ceiling.
            max_prepared: DEFAULT_MAX_PREPARED,
            ..validation_config()
        };
        match validate_serve_config(&cfg) {
            Err(CliError::Usage(m)) => {
                assert!(m.contains("--ram-ceiling-bytes"), "names the ceiling: {m}");
                assert!(m.contains("refuses to boot"), "{m}");
                assert_eq!(CliError::Usage(m).exit_code(), EXIT_USAGE);
            }
            other => panic!(
                "a default --max-prepared under a 64 MiB ceiling must be refused, got {other:?}"
            ),
        }
    }

    #[test]
    fn validate_refuses_to_boot_when_a_blown_up_cap_exceeds_the_ceiling() {
        // The edge-tiny ceiling but a server-sized --max-connections override: 4096 * 256 KiB of
        // in-flight bytes alone is 1 GiB, provably over 64 MiB, so the guard refuses to boot (exit 1)
        // and the usage message names the overage and the knob to lower.
        let cfg = ServeConfig {
            consume_longpoll_ms: 0,
            max_connections: 4096,
            consumer_credit: 8,
            consumer_credit_bytes: 256 * 1024,
            max_groups: 64,
            max_streams: 64,
            max_open_streams: 64,
            max_in_flight: 256,
            ram_ceiling_bytes: EDGE_TINY_RAM_CEILING,
            ..validation_config()
        };
        match validate_serve_config(&cfg) {
            Err(CliError::Usage(m)) => {
                assert!(m.contains("--ram-ceiling-bytes"), "{m}");
                assert!(m.contains("refuses to boot"), "{m}");
                assert!(m.contains("over by"), "names the overage: {m}");
                assert!(
                    m.contains("--max-connections"),
                    "names the knob to lower: {m}"
                );
                // A usage error maps to the frozen exit code 1.
                assert_eq!(CliError::Usage(m).exit_code(), EXIT_USAGE);
            }
            other => panic!("a 4096-connection edge-tiny override must be refused, got {other:?}"),
        }
    }

    #[test]
    fn validate_refuses_an_unlimited_byte_budget_under_a_tiny_ceiling() {
        // consumer_credit_bytes = 0 (OFF) means the only term-1 bound is the message COUNT, so the
        // worst case is consumer_credit maximal frames per connection: under a 64 MiB ceiling this
        // cannot be PROVEN to fit and is refused (the honest, conservative reading).
        let cfg = ServeConfig {
            consume_longpoll_ms: 0,
            max_connections: 32,
            consumer_credit: DEFAULT_CONSUMER_CREDIT,
            consumer_credit_bytes: 0,
            ram_ceiling_bytes: EDGE_TINY_RAM_CEILING,
            ..validation_config()
        };
        match validate_serve_config(&cfg) {
            Err(CliError::Usage(m)) => assert!(m.contains("--ram-ceiling-bytes"), "{m}"),
            other => panic!(
                "an unlimited byte budget under a tiny ceiling must be refused, got {other:?}"
            ),
        }
    }

    /// The edge-tiny knob set used by the #445 memory-fold tests: small enough that the buffer
    /// terms fit a 64 MiB ceiling with room to spare, so the verdict flips PURELY on the store.
    fn edge_tiny_caps() -> ServeConfig {
        ServeConfig {
            consume_longpoll_ms: 0,
            max_connections: 32,
            consumer_credit: 8,
            consumer_credit_bytes: 256 * 1024,
            max_groups: 64,
            max_streams: 64,
            max_open_streams: 64,
            max_in_flight: 256,
            ram_ceiling_bytes: EDGE_TINY_RAM_CEILING,
            // The edge-tiny preset LOWERS the dedup caps (#878) so the charged dedup term (~11 MiB)
            // fits its 64 MiB ceiling; the shipped 4096 * 100_000 defaults would refuse.
            dedup_max_ids: 256,
            dedup_max_producers: 64,
            // #909: the lowered prepared cap keeps term 7 small (~32 MiB), so these #445 memory-fold
            // tests flip PURELY on the store, not on a blown prepared term.
            max_prepared: 2,
            ..validation_config()
        }
    }

    /// What the broker needs in memory besides the messages is a part of them, but neither very little nor a lot. A compaction
    /// needs a segment more.
    #[test]
    fn a_store_in_memory_has_more_room_than_the_messages_need() {
        const KIB: u64 = 1 << 10;
        const MIB: u64 = 1 << 20;
        for (messages, spare, segment) in [
            (MIB, 128 * KIB, 256 * KIB),
            (100 * MIB, 5 * MIB, 25 * MIB),
            (10_000 * MIB, 64 * MIB, 64 * MIB),
        ] {
            let bytes = messages.to_string();
            let args = ["--storage", "memory", "--ephemeral-loss-ack"];
            let args = [&args[..], &["--max-total-bytes", &bytes, "--compact"]].concat();
            let config = |args| parse_serve_flags(&serve_args(args)).unwrap().config;
            let plain = MemoryStore::of(&config(&args[..5]));
            assert_eq!((plain.kept(), plain.total()), (spare, messages + spare));
            let compacting = config(&args);
            let store = MemoryStore::of(&compacting);
            assert_eq!(store.total(), messages + spare + segment);
            assert_eq!(compaction_config(&compacting).spare_bytes, Some(segment));
        }
    }

    #[test]
    fn memory_storage_folds_the_store_into_the_ram_ceiling_proof() {
        // THE #445 MEMORY-BACKEND FOLD, the refusal direction. With THESE edge-tiny buffer caps
        // (~15 MiB worst case, comfortably under the 64 MiB ceiling), `--max-total-bytes 1GiB`
        // in memory mode BOOTED before this fold (the #115 guard modeled connections, credits,
        // groups, and in-flight only, never the store), which in memory mode is a silent OOM
        // promise: the store itself is RAM. With the store folded in (charged at 1x for the
        // single live image, post-#492) the same config is now a provable refusal that NAMES
        // the store term and the knob to lower. This test FAILS if the fold is removed. The
        // small buffer caps are what make that kill possible: under the balanced defaults the
        // ceiling is exceeded by the connection terms alone and a fold-less mutant still refuses.
        let cfg = ServeConfig {
            consume_longpoll_ms: 0,
            storage: StorageArg::Memory,
            ephemeral_loss_ack: true,
            max_total_bytes: 1024 * 1024 * 1024,
            ..edge_tiny_caps()
        };
        match validate_serve_config(&cfg) {
            Err(CliError::Usage(m)) => {
                assert!(m.contains("--ram-ceiling-bytes"), "{m}");
                assert!(m.contains("refuses to boot"), "{m}");
                let store =
                    "With `--storage memory`, 1127428915 bytes of that are for what is stored";
                assert!(m.contains(store), "{m}");
                assert!(m.contains("Lower `--max-total-bytes`"), "{m}");
                assert_eq!(CliError::Usage(m).exit_code(), EXIT_USAGE);
            }
            other => {
                panic!("a 1 GiB in-RAM store under a 64 MiB ceiling must be refused, got {other:?}")
            }
        }
        // The SAME knobs on the DISK backend still validate: the disk store is file-backed (~0
        // RSS), so it stays uncharged and the historical disk verdict is unchanged.
        let disk = ServeConfig {
            consume_longpoll_ms: 0,
            max_total_bytes: 1024 * 1024 * 1024,
            ..edge_tiny_caps()
        };
        assert!(
            validate_serve_config(&disk).is_ok(),
            "the disk backend must not charge the file-backed store"
        );
    }

    #[test]
    fn the_store_fold_charges_one_image_a_two_image_mutant_over_refuses_here() {
        // PINS THE MULTIPLIER at the validate level, where the model test alone cannot: the edge-tiny
        // buffer terms (~17 MiB) PLUS the #878 dedup term (~11 MiB) PLUS the #909 prepared term (~32 MiB,
        // edge-tiny's 2-slot cap at a maximal frame each) and the results of 1,024 transactions (~1 MiB)
        // sum to ~62 MiB, leaving ~2.3 MiB of headroom under
        // the 64 MiB ceiling. So with a 2 MiB store cap the worst case is ~64 MiB charged at ONE image
        // (fits, BOOTS — the correct post-#492 verdict for the single-image EphemeralFile backend) and
        // ~66 MiB charged at TWO (refuses). The ceiling sits BETWEEN the one-image and two-image floors,
        // so a STALE 2x mutant (the pre-#492 InMemoryFile live+durable charge) OVER-refuses this exact
        // valid config and fails here. Companion to the rss model test, which pins the literal 1 in the
        // formula; this one proves the 1 reaches the real boot verdict with no slack. (The 1 GiB test
        // above pins the OTHER direction: a fold-removal mutant that charges 0x boots a config that must
        // refuse, so together they fix the multiplier at exactly 1.) The store cap is small because the
        // #909 prepared term now consumes most of the tiny ceiling's headroom.
        let cfg = ServeConfig {
            consume_longpoll_ms: 0,
            storage: StorageArg::Memory,
            ephemeral_loss_ack: true,
            max_total_bytes: 2 * 1024 * 1024,
            ..edge_tiny_caps()
        };
        assert!(
            validate_serve_config(&cfg).is_ok(),
            "2 MiB of store cap is 2 MiB of store image (post-#492 single image); with the ~62 MiB \
             of edge-tiny buffers + dedup + prepared terms that fits the 64 MiB ceiling and must boot \
             — a stale 2x mutant over-refuses"
        );
    }

    #[test]
    fn memory_storage_boots_when_the_ceiling_covers_the_store_and_buffers() {
        // The fold's accepting direction: a memory-mode config whose ceiling covers the buffer
        // terms PLUS the store image (1 * max-total-bytes, post-#492) validates and boots. 2 MiB
        // of cap means 2 MiB of store image; with the ~17 MiB edge-tiny buffer worst case plus the
        // ~11 MiB #878 dedup term plus the ~33 MiB for transactions that sums to ~64 MiB, just
        // under the 64 MiB ceiling.
        let cfg = ServeConfig {
            consume_longpoll_ms: 0,
            storage: StorageArg::Memory,
            ephemeral_loss_ack: true,
            max_total_bytes: 2 * 1024 * 1024,
            ..edge_tiny_caps()
        };
        assert!(
            validate_serve_config(&cfg).is_ok(),
            "a ceiling that covers store images + buffers must boot"
        );
    }

    // ---- #341 / #379 relaxed durability levels: CLI gate, parsing, observability ----

    #[test]
    fn the_default_durability_level_is_sync_and_power_loss_safe() {
        // THE TEETH for the safe default at the CLI: a zero-config `serve` resolves to `sync`, which
        // is power-loss safe and needs no acknowledgement. An operator who changes nothing keeps I2.
        let cfg = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert_eq!(cfg.durability_level, DurabilityLevelArg::Sync);
        assert!(
            !cfg.durability_level.waives_i2(),
            "the default sync level is power-loss safe"
        );
        assert!(
            validate_serve_config(&cfg).is_ok(),
            "the default needs no data-loss acknowledgement"
        );
    }

    #[test]
    fn serve_parses_every_durability_level() {
        // Each level spelling round-trips through the flag, and `sync`/`interval` need no ack while
        // `async`/`none` are gated (asserted separately).
        for (flag, level) in [
            ("sync", DurabilityLevelArg::Sync),
            ("interval", DurabilityLevelArg::Interval),
            ("async", DurabilityLevelArg::Async),
            ("none", DurabilityLevelArg::None),
        ] {
            let cfg = parse_serve_flags(&serve_args(&["--durability-level", flag]))
                .unwrap()
                .config;
            assert_eq!(cfg.durability_level, level, "{flag} parses to {level:?}");
        }
        // An unknown level is a usage error naming the accepted values.
        match parse_serve_flags(&serve_args(&["--durability-level", "bogus"])) {
            Err(CliError::Usage(m)) => {
                assert!(m.contains("sync"), "names the accepted values: {m}");
                assert!(m.contains("`bogus`"), "echoes the bad value: {m}");
            }
            other => panic!("a bad durability level must be a usage error, got {other:?}"),
        }
    }

    #[test]
    fn serve_io_mode_default_is_buffered_and_parses_each_value_with_env_precedence() {
        use ironbus_storage::substrate::IoMode;
        // The default is buffered (byte-and-behavior identical to today).
        let cfg = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert_eq!(cfg.io_mode, IoMode::Buffered, "default io-mode is buffered");
        // Every accepted spelling round-trips through the flag.
        for (flag, mode) in [
            ("buffered", IoMode::Buffered),
            ("direct", IoMode::Direct),
            ("auto", IoMode::Auto),
        ] {
            let cfg = parse_serve_flags(&serve_args(&["--io-mode", flag]))
                .unwrap()
                .config;
            assert_eq!(cfg.io_mode, mode, "{flag} parses to {mode:?}");
        }
        // An unknown value is a usage error naming the accepted values and echoing the bad one.
        match parse_serve_flags(&serve_args(&["--io-mode", "bogus"])) {
            Err(CliError::Usage(m)) => {
                assert!(
                    m.contains("buffered") && m.contains("direct") && m.contains("auto"),
                    "names values: {m}"
                );
                assert!(m.contains("`bogus`"), "echoes the bad value: {m}");
            }
            other => panic!("a bad io-mode must be a usage error, got {other:?}"),
        }
        // The env layer resolves it (IRONBUS_IO_MODE), and an explicit flag WINS over the env
        // (flag > env > default precedence, exactly like every other resolved knob).
        let env = |name: &str| (name == "IRONBUS_IO_MODE").then(|| "direct".to_string());
        let cfg = parse_serve_flags_with_env(&serve_args(&[]), &env)
            .unwrap()
            .config;
        assert_eq!(cfg.io_mode, IoMode::Direct, "env IRONBUS_IO_MODE resolves");
        let cfg = parse_serve_flags_with_env(&serve_args(&["--io-mode", "buffered"]), &env)
            .unwrap()
            .config;
        assert_eq!(cfg.io_mode, IoMode::Buffered, "the flag beats the env");
        // The materialized-config line echoes the requested io-mode.
        let line = materialized_config_line(
            &parse_serve_flags(&serve_args(&["--io-mode", "direct"]))
                .unwrap()
                .config,
            "127.0.0.1:7700",
            Some(Path::new("/tmp/d")),
        );
        assert!(
            line.contains("io_mode=direct"),
            "config line carries the io-mode: {line}"
        );
    }

    #[test]
    fn serve_io_mode_reads_from_the_config_file_under_env_precedence() {
        use ironbus_storage::substrate::IoMode;
        use std::collections::HashMap;
        // `[storage] io_mode = "direct"` in the config file flows through the FILE layer (mapped to
        // IRONBUS_IO_MODE, the new `storage.io_mode` known key) and resolves when no flag/env is set.
        let doc = "[storage]\nio_mode = \"direct\"\n";
        let cfg =
            parse_with_env_and_file(&serve_args(&["--config", "cfg.toml"]), &HashMap::new(), doc)
                .unwrap()
                .config;
        assert_eq!(cfg.io_mode, IoMode::Direct, "the config file sets io-mode");
        // A flag overrides the file (flag > env > file > default).
        let cfg = parse_with_env_and_file(
            &serve_args(&["--config", "cfg.toml", "--io-mode", "buffered"]),
            &HashMap::new(),
            doc,
        )
        .unwrap()
        .config;
        assert_eq!(cfg.io_mode, IoMode::Buffered, "the flag beats the file");
        // And the env beats the file.
        let mut env = HashMap::new();
        env.insert("IRONBUS_IO_MODE".to_string(), "auto".to_string());
        let cfg = parse_with_env_and_file(&serve_args(&["--config", "cfg.toml"]), &env, doc)
            .unwrap()
            .config;
        assert_eq!(cfg.io_mode, IoMode::Auto, "the env beats the file");
    }

    #[test]
    fn serve_log_level_comes_from_the_flag_the_environment_or_the_file() {
        use std::collections::HashMap;
        let level = |args: &[&'static str], env: &[(&str, &str)], file: &'static str| {
            let args = serve_args(&[&["--config", "cfg.toml"], args].concat());
            let env = env.iter().map(|&(k, v)| (k.to_string(), v.to_string()));
            let env: HashMap<String, String> = env.collect();
            parse_with_env_and_file(&args, &env, file).map(|serve| {
                assert_eq!(serve.config_warnings, Vec::<String>::new());
                serve.config.log_level
            })
        };
        let file = "[observability]\nlog_level = \"error\"\n";
        let env = [("IRONBUS_LOG_LEVEL", "debug")];
        let flag = ["--log-level", "off"];
        assert_eq!(level(&[], &[], "").unwrap(), LogLevel::Info);
        assert_eq!(level(&[], &[], file).unwrap(), LogLevel::Error);
        assert_eq!(level(&[], &env, file).unwrap(), LogLevel::Debug);
        assert_eq!(level(&flag, &env, file).unwrap(), LogLevel::Off);

        let bad_flag = level(&["--log-level", "loud"], &[], "").unwrap_err();
        assert!(
            bad_flag.to_string().contains("`--log-level` must be"),
            "{bad_flag}"
        );
        let bad_env = level(&[], &[("IRONBUS_LOG_LEVEL", "INFO")], "").unwrap_err();
        assert!(
            bad_env.to_string().contains("`IRONBUS_LOG_LEVEL` must be"),
            "{bad_env}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn serve_min_free_bytes_comes_from_the_flag_the_environment_or_the_file() {
        use std::collections::HashMap;
        let setting = |args: &[&'static str], env: &[(&str, &str)], file: &'static str| {
            let args = serve_args(&[&["--config", "cfg.toml"], args].concat());
            let env = env.iter().map(|&(k, v)| (k.to_string(), v.to_string()));
            let env: HashMap<String, String> = env.collect();
            let serve = parse_with_env_and_file(&args, &env, file).map_err(|e| e.to_string())?;
            let line = materialized_config_line(&serve.config, "addr", None);
            let shown = line
                .split(' ')
                .find_map(|f| f.strip_prefix("min_free_bytes="));
            Ok::<_, String>((serve.config.min_free_bytes, shown.unwrap().to_string()))
        };
        let is = |bytes: u64| Ok((Some(bytes), bytes.to_string()));
        let file = "[storage]\nmin_free_bytes = \"1GiB\"\n";
        let env = [("IRONBUS_MIN_FREE_BYTES", "2000")];
        assert_eq!(setting(&[], &[], ""), Ok((None, "auto".to_string())));
        assert_eq!(setting(&[], &[], file), is(1 << 30));
        assert_eq!(setting(&[], &env, file), is(2_000));
        assert_eq!(setting(&["--min-free-bytes", "0"], &env, file), is(0));

        let error = setting(&["--min-free-bytes", "1GiB"], &[], "").unwrap_err();
        assert!(error.contains("`--min-free-bytes` needs a number"));
        let error = setting(&[], &[("IRONBUS_MIN_FREE_BYTES", "auto")], "").unwrap_err();
        assert!(error.contains("`IRONBUS_MIN_FREE_BYTES` needs a number"));

        // It counts for every log.
        let args = serve_args(&["--min-free-bytes", "2000"]);
        let config = parse_serve_flags(&args).unwrap().config;
        let side_log = side_log_config(&config).unwrap();
        assert_eq!(side_log.min_free_bytes, Some(2_000));
    }

    #[cfg(unix)]
    #[test]
    fn serve_damaged_segments_comes_from_the_flag_the_environment_or_the_file() {
        use std::collections::HashMap;
        let setting = |args: &[&'static str], env: &[(&str, &str)], file: &'static str| {
            let args = serve_args(&[&["--config", "cfg.toml"], args].concat());
            let env = env.iter().map(|&(k, v)| (k.to_string(), v.to_string()));
            let env: HashMap<String, String> = env.collect();
            let serve = parse_with_env_and_file(&args, &env, file).map_err(|e| e.to_string())?;
            let line = materialized_config_line(&serve.config, "addr", None);
            let name = serve.config.damaged_segments.as_str();
            assert!(
                line.contains(&format!(" damaged_segments={name}")),
                "{line}"
            );
            Ok::<_, String>(serve.config.damaged_segments)
        };
        let file = "[storage]\ndamaged_segments = \"accept\"\n";
        let accept = [("IRONBUS_DAMAGED_SEGMENTS", "accept")];
        let refuse = [("IRONBUS_DAMAGED_SEGMENTS", "refuse")];
        assert_eq!(setting(&[], &[], ""), Ok(DamagedSegments::Refuse));
        assert_eq!(setting(&[], &[], file), Ok(DamagedSegments::Accept));
        assert_eq!(setting(&[], &refuse, file), Ok(DamagedSegments::Refuse));
        let flag = ["--damaged-segments", "refuse"];
        assert_eq!(setting(&flag, &accept, file), Ok(DamagedSegments::Refuse));

        let error = setting(&["--damaged-segments", "yes"], &[], "").unwrap_err();
        assert!(error.contains("`--damaged-segments` must be"), "{error}");
        let env = [("IRONBUS_DAMAGED_SEGMENTS", "")];
        let error = setting(&[], &env, "").unwrap_err();
        assert!(error.contains("`IRONBUS_DAMAGED_SEGMENTS` must be"));

        // It counts for every log.
        let args = serve_args(&["--damaged-segments", "accept"]);
        let config = parse_serve_flags(&args).unwrap().config;
        let side_log = side_log_config(&config).unwrap();
        assert_eq!(side_log.damaged_segments, DamagedSegments::Accept);
    }

    #[test]
    fn serve_compression_default_is_lz4_and_parses_each_codec() {
        // The compression codec (#12, #387): the default is `lz4` (ADR-0003), and both accepted
        // spellings round-trip through the flag.
        let cfg = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert_eq!(cfg.compression, CompressionArg::Lz4, "default codec is lz4");
        for (flag, codec) in [("none", CompressionArg::None), ("lz4", CompressionArg::Lz4)] {
            let cfg = parse_serve_flags(&serve_args(&["--compression", flag]))
                .unwrap()
                .config;
            assert_eq!(cfg.compression, codec, "{flag} parses to {codec:?}");
        }
        // `zstd` is REJECTED on the default build (it is the deferred opt-in feature): a usage error
        // naming the accepted values and the deferral, not a silent fallback.
        match parse_serve_flags(&serve_args(&["--compression", "zstd"])) {
            Err(CliError::Usage(m)) => {
                assert!(
                    m.contains("`none`") && m.contains("`lz4`"),
                    "names accepted values: {m}"
                );
                assert!(m.contains("zstd"), "explains the zstd deferral: {m}");
            }
            other => panic!("zstd must be a usage error on the default build, got {other:?}"),
        }
        // Any other unknown codec is a usage error too.
        match parse_serve_flags(&serve_args(&["--compression", "bogus"])) {
            Err(CliError::Usage(m)) => assert!(m.contains("`bogus`"), "echoes the bad value: {m}"),
            other => panic!("a bad compression codec must be a usage error, got {other:?}"),
        }
        // The materialized-config line carries the active codec.
        let line = materialized_config_line(
            &parse_serve_flags(&serve_args(&["--compression", "none"]))
                .unwrap()
                .config,
            "127.0.0.1:7700",
            Some(Path::new("/tmp/d")),
        );
        assert!(
            line.contains("compression=none"),
            "config line carries the codec: {line}"
        );
    }

    #[test]
    fn async_and_none_refuse_to_boot_without_the_data_loss_acknowledgement() {
        // THE none/async SAFETY GATE (#49, #379): the unbounded-loss levels refuse to start without
        // `--async-loss-ack`, fail-closed (exit 1), with a message that names the level, the waived
        // invariant, and the flag to set. A loss-bearing durability is never reachable by accident.
        for level in ["async", "none"] {
            let cfg = parse_serve_flags(&serve_args(&["--durability-level", level]))
                .unwrap()
                .config;
            match validate_serve_config(&cfg) {
                Err(CliError::Usage(m)) => {
                    assert!(m.contains(level), "names the level: {m}");
                    assert!(m.contains("I2"), "names the waived invariant: {m}");
                    assert!(
                        m.contains("--async-loss-ack"),
                        "names the acknowledgement flag: {m}"
                    );
                    assert_eq!(CliError::Usage(m).exit_code(), EXIT_USAGE);
                }
                other => panic!("{level} without the ack must be refused, got {other:?}"),
            }
        }
    }

    #[test]
    fn async_and_none_boot_with_the_data_loss_acknowledgement() {
        // With the explicit `--async-loss-ack`, the gated levels are accepted (the loud I2-waived
        // warning is emitted by cmd_serve at startup; validation only stops rejecting once the
        // operator has acknowledged the loss).
        for level in ["async", "none"] {
            let cfg = parse_serve_flags(&serve_args(&[
                "--durability-level",
                level,
                "--async-loss-ack",
            ]))
            .unwrap()
            .config;
            assert!(cfg.async_loss_ack, "the ack flag parsed");
            assert!(
                validate_serve_config(&cfg).is_ok(),
                "{level} with --async-loss-ack must be accepted"
            );
            assert!(
                cfg.durability_level.waives_i2(),
                "{level} still waives I2 (the warning fires), it is just acknowledged"
            );
        }
    }

    #[test]
    fn interval_needs_at_least_one_positive_flush_trigger() {
        // `interval` with BOTH triggers at 0 would silently become the unbounded `async` behavior
        // without the data-loss acknowledgement: rejected as a usage error so the bound the operator
        // chose is never silently lost. `interval` needs no `--async-loss-ack` (its loss is bounded).
        let cfg = parse_serve_flags(&serve_args(&[
            "--durability-level",
            "interval",
            "--flush-interval-ms",
            "0",
            "--flush-max-bytes",
            "0",
        ]))
        .unwrap()
        .config;
        match validate_serve_config(&cfg) {
            Err(CliError::Usage(m)) => {
                assert!(m.contains("interval"), "names the level: {m}");
                assert!(
                    m.contains("--flush-interval-ms") && m.contains("--flush-max-bytes"),
                    "names both triggers: {m}"
                );
            }
            other => panic!("interval with no trigger must be refused, got {other:?}"),
        }
        // With a positive trigger it boots (and needs no acknowledgement: its loss is bounded).
        let ok = parse_serve_flags(&serve_args(&[
            "--durability-level",
            "interval",
            "--flush-interval-ms",
            "500",
        ]))
        .unwrap()
        .config;
        assert!(
            validate_serve_config(&ok).is_ok(),
            "interval with a positive trigger and no ack must boot"
        );
    }

    #[test]
    fn the_commit_gather_flag_resolves_the_default_window_echoes_and_caps_at_one_second() {
        // The group-commit gather knob (#454, #472). DEFAULT: an untouched serve resolves to the
        // shipped small conservative window (`DEFAULT_COMMIT_GATHER_US`), so out-of-the-box durable
        // produce batches fsyncs under a concurrent publisher. An EXPLICIT `0` still restores the
        // byte-identical historical actor. The flag parses WITHOUT swallowing the next flag (the
        // `--pubwindow` parse-cursor regression class), the materialized-config line echoes the
        // resolved value, and validation refuses a window past one second (an ms-pasted-as-us typo
        // must not become a silent multi-second ack stall).
        let defaulted = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert_eq!(
            defaulted.commit_gather_us, DEFAULT_COMMIT_GATHER_US,
            "gather resolves the shipped default window when unset"
        );
        // An operator can still opt fully OUT, restoring the historical gather-off actor.
        let disabled = parse_serve_flags(&serve_args(&["--commit-gather-us", "0"]))
            .unwrap()
            .config;
        assert_eq!(
            disabled.commit_gather_us, 0,
            "an explicit 0 disables the gather (historical byte-identical actor)"
        );
        let on = parse_serve_flags(&serve_args(&[
            "--commit-gather-us",
            "3000",
            "--max-connections",
            "7",
        ]))
        .unwrap()
        .config;
        assert_eq!(on.commit_gather_us, 3000);
        assert_eq!(
            on.max_connections, 7,
            "the flag after --commit-gather-us still parses (cursor not swallowed)"
        );
        assert!(validate_serve_config(&on).is_ok());
        let line =
            materialized_config_line(&on, "127.0.0.1:7777", Some(Path::new("/var/lib/ironbus")));
        assert!(line.contains("commit_gather_us=3000"), "{line}");
        let over = parse_serve_flags(&serve_args(&["--commit-gather-us", "1000001"]))
            .unwrap()
            .config;
        match validate_serve_config(&over) {
            Err(CliError::Usage(m)) => {
                assert!(m.contains("--commit-gather-us"), "{m}");
                assert!(m.contains("1000000"), "{m}");
            }
            other => panic!("an over-cap gather window must be a usage error, got {other:?}"),
        }
    }

    #[test]
    fn the_sync_max_dirty_bytes_flag_resolves_the_default_disables_on_zero_and_echoes() {
        // The pipelined sync tier's dirty-byte admission bound (#1040, INV-9). DEFAULT: an
        // untouched serve resolves to the shipped 16 MiB (`DEFAULT_SYNC_MAX_DIRTY_BYTES`), which
        // ships IN THIS PR alongside the actor change (the L4/R4 in-PR discipline). An explicit
        // `0` disables the bound. The flag parses without swallowing the next flag, and the
        // materialized-config line echoes the resolved value.
        let defaulted = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert_eq!(
            defaulted.sync_max_dirty_bytes,
            ironbus_server::engine::DEFAULT_SYNC_MAX_DIRTY_BYTES,
            "the bound resolves the shipped 16 MiB default when unset"
        );
        let disabled = parse_serve_flags(&serve_args(&["--sync-max-dirty-bytes", "0"]))
            .unwrap()
            .config;
        assert_eq!(
            disabled.sync_max_dirty_bytes, 0,
            "an explicit 0 disables the bound"
        );
        let tuned = parse_serve_flags(&serve_args(&[
            "--sync-max-dirty-bytes",
            "1048576",
            "--max-connections",
            "9",
        ]))
        .unwrap()
        .config;
        assert_eq!(tuned.sync_max_dirty_bytes, 1_048_576);
        assert_eq!(
            tuned.max_connections, 9,
            "the flag after --sync-max-dirty-bytes still parses (cursor not swallowed)"
        );
        assert!(validate_serve_config(&tuned).is_ok());
        let line = materialized_config_line(
            &tuned,
            "127.0.0.1:7777",
            Some(Path::new("/var/lib/ironbus")),
        );
        assert!(line.contains("sync_max_dirty_bytes=1048576"), "{line}");
    }

    #[test]
    fn the_materialized_config_line_carries_the_durability_level_and_loss_exposure() {
        // The OBSERVABILITY surface at startup (#341, #379): the materialized-config line carries the
        // active level, whether it is power-loss safe, and the interval triggers, so an operator reads
        // the durability posture straight off the startup log.
        let safe = parse_serve_flags(&serve_args(&[])).unwrap().config;
        let line =
            materialized_config_line(&safe, "127.0.0.1:7777", Some(Path::new("/var/lib/ironbus")));
        assert!(line.contains("durability_level=sync"), "{line}");
        assert!(line.contains("power_loss_safe=true"), "{line}");

        let relaxed = parse_serve_flags(&serve_args(&[
            "--durability-level",
            "async",
            "--async-loss-ack",
        ]))
        .unwrap()
        .config;
        let line2 = materialized_config_line(
            &relaxed,
            "127.0.0.1:7777",
            Some(Path::new("/var/lib/ironbus")),
        );
        assert!(line2.contains("durability_level=async"), "{line2}");
        assert!(line2.contains("power_loss_safe=false"), "{line2}");
        assert!(line2.contains("async_loss_ack=true"), "{line2}");
    }

    #[test]
    fn the_per_level_worst_case_loss_description_matches_the_level() {
        // The loud-warning loss wording (#341): `sync` states zero loss; each relaxed level states its
        // documented bound, with the `interval` window's triggers spelled out. Pins the operator-facing
        // wording so a doc/code drift is caught.
        let sync = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert!(durability_loss_description(&sync).contains("zero"));
        let interval = parse_serve_flags(&serve_args(&[
            "--durability-level",
            "interval",
            "--flush-interval-ms",
            "750",
            "--flush-max-bytes",
            "2048",
        ]))
        .unwrap()
        .config;
        let d = durability_loss_description(&interval);
        assert!(d.contains("750 ms"), "spells out the time window: {d}");
        assert!(
            d.contains("2048 unsynced bytes"),
            "spells out the budget: {d}"
        );
        let none = parse_serve_flags(&serve_args(&[
            "--durability-level",
            "none",
            "--async-loss-ack",
        ]))
        .unwrap()
        .config;
        assert!(
            durability_loss_description(&none).contains("largest loss window"),
            "none states the largest window"
        );
    }

    // ---- #443 ephemeral in-memory storage backend ----

    #[test]
    fn memory_storage_refuses_to_boot_without_the_ephemeral_loss_acknowledgement() {
        // THE EPHEMERAL SAFETY GATE (#443): `--storage memory` without the explicit consent is
        // refused fail-closed (exit 1, before any listener opens), with a message that states the
        // loss contract, what an ack still covers, and the flag to set. An ephemeral broker is
        // never reachable by accident, mirroring the none/async durability gate.
        let cfg = parse_serve_flags(&serve_args(&[
            "--storage",
            "memory",
            "--max-total-bytes",
            "1048576",
        ]))
        .unwrap()
        .config;
        match validate_serve_config(&cfg) {
            Err(CliError::Usage(m)) => {
                assert!(m.contains("`--storage memory`"), "names the backend: {m}");
                assert!(
                    m.contains("--ephemeral-loss-ack"),
                    "names the consent flag: {m}"
                );
                assert!(
                    m.contains("loses EVERY acknowledged message"),
                    "states the loss contract: {m}"
                );
                assert!(
                    m.contains("`--async-loss-ack` does NOT cover this"),
                    "separates the two loss contracts: {m}"
                );
                assert_eq!(CliError::Usage(m).exit_code(), EXIT_USAGE);
            }
            other => panic!("memory without the consent must be refused, got {other:?}"),
        }
    }

    #[test]
    fn memory_storage_refuses_an_unlimited_byte_cap() {
        // THE RAM BOUND (#443): on disk an unbounded log fills the SD card; in memory it OOMs the
        // device. `--storage memory` requires an explicit non-zero `--max-total-bytes`, whether
        // the cap is left at its 0 default or set to 0 explicitly, and the refusal states that
        // the cap meters STORED (post-compression) bytes.
        for extra in [&[][..], &["--max-total-bytes", "0"][..]] {
            let mut args = vec!["--storage", "memory", "--ephemeral-loss-ack"];
            args.extend_from_slice(extra);
            let cfg = parse_serve_flags(&serve_args(&args)).unwrap().config;
            match validate_serve_config(&cfg) {
                Err(CliError::Usage(m)) => {
                    assert!(m.contains("--max-total-bytes"), "names the cap flag: {m}");
                    assert!(
                        m.contains("STORED") && m.contains("post-compression"),
                        "states what the cap meters: {m}"
                    );
                    assert!(m.contains("OOMs"), "states the failure mode: {m}");
                    assert_eq!(CliError::Usage(m).exit_code(), EXIT_USAGE);
                }
                other => panic!("memory with an unlimited cap must be refused, got {other:?}"),
            }
        }
        // With BOTH the consent and an explicit cap, validation accepts the backend.
        let ok = parse_serve_flags(&serve_args(&[
            "--storage",
            "memory",
            "--ephemeral-loss-ack",
            "--max-total-bytes",
            "1048576",
        ]))
        .unwrap()
        .config;
        assert!(
            validate_serve_config(&ok).is_ok(),
            "memory with the consent and a byte cap must validate"
        );
        assert_eq!(ok.storage, StorageArg::Memory);
    }

    #[test]
    fn memory_storage_refuses_an_explicit_data_dir() {
        // `--storage memory` keeps no on-disk state, so a given `--data-dir` would silently mean
        // nothing; the boot refuses it as a usage error (exit 1, before any listener opens)
        // echoing the conflicting directory.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--storage".to_string(),
                "memory".to_string(),
                "--ephemeral-loss-ack".to_string(),
                "--max-total-bytes".to_string(),
                "1048576".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-memory-mode-never-served".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => {
                assert!(
                    m.contains("`--data-dir` must be absent"),
                    "states the rule: {m}"
                );
                assert!(
                    m.contains("/tmp/ironbus-memory-mode-never-served"),
                    "echoes the conflicting directory: {m}"
                );
            }
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn an_unknown_storage_backend_is_a_usage_error_naming_its_source() {
        // A bad `--storage` value names the FLAG; the same bad value arriving via the
        // `IRONBUS_STORAGE` env var names the ENV VAR, exactly like the other enum flags.
        match parse_serve_flags(&serve_args(&["--storage", "floppy"])) {
            Err(CliError::Usage(m)) => {
                assert!(
                    m.contains("`--storage` must be `disk` or `memory`, got `floppy`"),
                    "names the flag and echoes the value: {m}"
                );
                assert_eq!(CliError::Usage(m).exit_code(), EXIT_USAGE);
            }
            other => panic!("a bad --storage value must be a usage error, got {other:?}"),
        }
        let env_map = |name: &str| -> Option<String> {
            if name == "IRONBUS_STORAGE" {
                Some("floppy".to_string())
            } else {
                None
            }
        };
        match parse_serve_flags_with_env(&serve_args(&[]), &env_map) {
            Err(CliError::Usage(m)) => assert!(
                m.contains("`IRONBUS_STORAGE` must be `disk` or `memory`, got `floppy`"),
                "names the env var: {m}"
            ),
            other => panic!("a bad IRONBUS_STORAGE value must be a usage error, got {other:?}"),
        }
    }

    #[test]
    fn async_loss_ack_never_satisfies_the_ephemeral_consent() {
        // The two loss contracts are DISTINCT (#443): `--async-loss-ack` consents to a relaxed
        // fsync schedule on a DURABLE store and must never unlock the ephemeral broker. The
        // message-content test above cannot catch a conflated gate (one that accepts either
        // consent), so this case boots with ONLY the async consent and pins the refusal itself.
        let cfg = parse_serve_flags(&serve_args(&[
            "--storage",
            "memory",
            "--async-loss-ack",
            "--max-total-bytes",
            "1048576",
        ]))
        .unwrap()
        .config;
        match validate_serve_config(&cfg) {
            Err(CliError::Usage(m)) => assert!(
                m.contains("--ephemeral-loss-ack"),
                "memory mode still demands its dedicated consent: {m}"
            ),
            other => panic!("--async-loss-ack must not unlock memory mode, got {other:?}"),
        }
    }

    #[test]
    fn the_ephemeral_consent_resolves_from_its_env_var() {
        // `IRONBUS_EPHEMERAL_LOSS_ACK` follows the IRONBUS_<FLAG> grammar like every bool flag
        // (the `--async-loss-ack` precedent): an env-ignoring regression would strand fleet
        // configs that grant the consent through /etc/ironbus/ironbus.env.
        let env_map = |name: &str| -> Option<String> {
            if name == "IRONBUS_EPHEMERAL_LOSS_ACK" {
                Some("true".to_string())
            } else {
                None
            }
        };
        let cfg = parse_serve_flags_with_env(
            &serve_args(&["--storage", "memory", "--max-total-bytes", "1048576"]),
            &env_map,
        )
        .unwrap()
        .config;
        assert!(
            validate_serve_config(&cfg).is_ok(),
            "the env-granted consent boots memory mode"
        );
    }

    #[test]
    fn the_storage_backend_resolves_flag_over_env_over_default() {
        // The standard precedence (#89): the default is disk; `IRONBUS_STORAGE=memory` selects the
        // memory backend; an explicit `--storage disk` still beats the env var.
        let none = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert_eq!(none.storage, StorageArg::Disk, "the default is disk");
        let env_map = |name: &str| -> Option<String> {
            if name == "IRONBUS_STORAGE" {
                Some("memory".to_string())
            } else {
                None
            }
        };
        let from_env = parse_serve_flags_with_env(&serve_args(&[]), &env_map)
            .unwrap()
            .config;
        assert_eq!(
            from_env.storage,
            StorageArg::Memory,
            "env beats the default"
        );
        let flag_wins = parse_serve_flags_with_env(&serve_args(&["--storage", "disk"]), &env_map)
            .unwrap()
            .config;
        assert_eq!(flag_wins.storage, StorageArg::Disk, "the flag beats env");
    }

    #[test]
    fn the_materialized_config_line_carries_the_storage_backend() {
        // The #443 machine-checkable echo: the default disk line says storage=disk (ADDITIVE, the
        // historical fields keep their order); memory mode says storage=memory with the data_dir
        // field carrying the `none` sentinel (no path exists).
        let disk = parse_serve_flags(&serve_args(&[])).unwrap().config;
        let line =
            materialized_config_line(&disk, "127.0.0.1:7777", Some(Path::new("/var/lib/ironbus")));
        assert!(line.contains("storage=disk"), "{line}");
        assert!(line.contains("data_dir=/var/lib/ironbus"), "{line}");
        let memory = parse_serve_flags(&serve_args(&[
            "--storage",
            "memory",
            "--ephemeral-loss-ack",
            "--max-total-bytes",
            "1048576",
        ]))
        .unwrap()
        .config;
        let line2 = materialized_config_line(&memory, "127.0.0.1:7777", None);
        assert!(line2.contains("storage=memory"), "{line2}");
        assert!(line2.contains("data_dir=none"), "{line2}");
    }

    // ---- #444 memory-mode operational surface ----

    #[test]
    fn the_offline_verbs_reject_the_serve_only_storage_flag() {
        // The #444 offline-verb decision, PINNED: `--storage` is parsed by `serve` only. Every
        // offline verb operates on a STOPPED broker's `--data-dir`, and a memory-mode broker
        // (#443) leaves NO directory behind, so the flag has nothing it could mean there. Each
        // strict per-verb parser already rejects it as an unknown flag at USAGE level (exit 1),
        // BEFORE touching the filesystem; that is the clear error path the issue asks for (never
        // the confusing `data dir not found` exit 2). This test pins the rejection for all seven
        // offline data-dir verbs PLUS `top` (dual-mode, but `top --data-dir` is in the docs'
        // data-dir enumeration, so its strict parser is pinned with the rest), so a future
        // shared-parser refactor cannot silently start accepting (and ignoring) the flag. The
        // zstd-only `dict install` / `dict ls` are the feature-gated equivalents (strict per-verb
        // parsers over `--data-dir` that reject the flag the same way); they are not in the array
        // because this test must pass on a default (no-zstd) build. The offline verbs also read
        // NO `IRONBUS_*` env vars, so an `IRONBUS_STORAGE=memory` in a unit env file cannot leak
        // into them either.
        let verbs: &[&[&str]] = &[
            &["peek", "--storage", "memory"],
            &["dump", "--storage", "memory"],
            &["scrub", "--storage", "memory"],
            &["repair", "--storage", "memory"],
            &["admin", "consumer-reset", "--storage", "memory"],
            &["admin", "dlq-redrive", "--storage", "memory"],
            &["migrate", "--storage", "memory"],
            &["top", "--storage", "memory"],
        ];
        for argv in verbs {
            let owned: Vec<String> = argv.iter().map(|s| (*s).to_string()).collect();
            let mut buf = Vec::new();
            match run(&owned, &mut buf) {
                Err(CliError::Usage(m)) => {
                    assert!(
                        m.contains("unknown flag `--storage`"),
                        "{argv:?} must reject --storage as an unknown flag at usage level: {m}"
                    );
                    assert_eq!(CliError::Usage(m).exit_code(), EXIT_USAGE);
                }
                other => panic!("{argv:?} must be a usage error, got {other:?}"),
            }
        }
    }

    /// A container image and a systemd unit set the variable, so that is the only way to have none.
    #[test]
    fn an_empty_data_dir_variable_counts_as_none() {
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("config.toml");
        std::fs::write(&config, "[storage]\ndata_dir = \"/from/the/file\"\n").unwrap();
        let config = config.to_str().unwrap();
        let data_dir = |variable: &'static str, args: &[&str]| {
            let args = serve_args(&[&["--config", config], args].concat());
            let env = fixed_env(&[("IRONBUS_DATA_DIR", variable)]);
            parse_serve_flags_with_env(&args, &env).unwrap().data_dir
        };
        assert_eq!(data_dir("/a", &[]).as_deref(), Some("/a"));
        assert_eq!(data_dir("", &[]), None);
        assert_eq!(data_dir("", &["--data-dir", "/b"]).as_deref(), Some("/b"));
        assert_eq!(data_dir("/a", &["--data-dir", ""]), None);
        // A broker that keeps its messages on the disk does not start without one.
        let mut out = Vec::new();
        let serve = ["serve", "--check-only", "--data-dir", ""];
        let error = run(&argv(&serve), &mut out).unwrap_err().to_string();
        assert!(error.contains("requires `--data-dir <dir>`"), "{error}");
    }

    #[test]
    fn memory_storage_refuses_a_config_file_data_dir_key() {
        // The #444 boot-interplay sweep: the `storage.data_dir` config-FILE key flows through the
        // same `IRONBUS_DATA_DIR` env mapping as every file key (#382), so under `--storage
        // memory` it is refused exactly like the flag form (#443 pinned that one): an in-memory
        // broker keeps no on-disk state, and a configured directory would only LOOK durable.
        //
        // Asserted at the parse + `finish_serve` seam (the seam the other refusal unit tests
        // assert through), deliberately NOT through `run`: through `run`, a regression of the
        // guarded mapping would not refuse but boot a REAL memory broker and hang this test
        // forever. Here a mapping regression fails the `parsed.data_dir` assert as an immediate
        // panic, and the pre-verified Some(dir) + Memory inputs make `finish_serve` return the
        // refusal before any broker side effect.
        struct RemoveOnDrop(std::path::PathBuf);
        impl Drop for RemoveOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_file(&self.0);
            }
        }
        let path = std::env::temp_dir().join(format!(
            "ironbus-cli-444-memfilekey-{}.toml",
            std::process::id()
        ));
        std::fs::write(&path, "[storage]\ndata_dir = \"/var/lib/ironbus\"\n").unwrap();
        // The cleanup guard is armed BEFORE any assertion, so a panicking assert (or a failed
        // parse) cannot leak the temp config.
        let _cleanup = RemoveOnDrop(path.clone());
        let parsed = parse_serve_flags(&serve_args(&[
            "--config",
            path.to_str().unwrap(),
            "--storage",
            "memory",
            "--ephemeral-loss-ack",
            "--max-total-bytes",
            "1048576",
            // A belt-and-braces tripwire: TEST-NET-3 is never locally assigned, so even if the
            // `finish_serve` refusal itself regressed, the bind would fail fast (EADDRNOTAVAIL)
            // instead of serving forever.
            "--addr",
            "203.0.113.1:7777",
        ]))
        .unwrap();
        // The guarded mapping itself: the file key must surface as the parsed data dir. A
        // regression here fails as an immediate panic, never a booted broker.
        assert_eq!(
            parsed.data_dir.as_deref(),
            Some("/var/lib/ironbus"),
            "the storage.data_dir file key must flow through the IRONBUS_DATA_DIR mapping"
        );
        assert_eq!(parsed.config.storage, StorageArg::Memory);
        let mut buf = Vec::new();
        let e = finish_serve(&parsed, &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => {
                assert!(
                    m.contains("`--data-dir` must be absent"),
                    "states the rule for the file key too: {m}"
                );
                assert!(
                    m.contains("/var/lib/ironbus"),
                    "echoes the file-configured directory: {m}"
                );
            }
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn memory_storage_keeps_the_shared_engine_knobs_legal() {
        // The #444 interplay decisions, PINNED as ALLOW: the segment size, the three retention
        // bounds, the checkpoint interval, and the `--compact` opt-in (#337) all stay legal under
        // `--storage memory`, because every one of them operates on the in-memory filesystem
        // exactly as it operates on disk. Retention reaping and compaction RECLAIM RAM under the
        // required `--max-total-bytes` cap (on a RAM-backed store the byte cap is the OOM guard,
        // so the reclaim knobs are MORE load-bearing there, not less); the checkpoint machinery
        // keeps the group cursors and redelivery semantics correct WITHIN the process lifetime.
        // Refusing any of them would remove a real tool, so none is special-cased.
        let cfg = parse_serve_flags(&serve_args(&[
            "--storage",
            "memory",
            "--ephemeral-loss-ack",
            "--max-total-bytes",
            "1048576",
            "--max-segment-bytes",
            "65536",
            "--max-retained-bytes",
            "524288",
            "--max-age-ms",
            "60000",
            "--max-messages",
            "1000",
            "--checkpoint-interval",
            "64",
            "--compact",
        ]))
        .unwrap()
        .config;
        assert!(cfg.compact, "--compact parsed");
        assert_eq!(cfg.storage, StorageArg::Memory);
        assert!(
            validate_serve_config(&cfg).is_ok(),
            "the shared engine knobs must stay legal in memory mode"
        );
    }

    #[test]
    fn serve_parses_the_ram_ceiling_bytes_flag() {
        // The flag takes a value and feeds the guard: a tiny ceiling with the (huge) balanced defaults
        // is refused to boot, proving the flag parsed and reached the guard rather than being an
        // unknown flag or a no-op.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-ram-ceiling-test".to_string(),
                "--ram-ceiling-bytes".to_string(),
                "1048576".to_string(), // 1 MiB: the balanced server defaults cannot fit.
            ],
            &mut buf,
        )
        .unwrap_err();
        match e {
            CliError::Usage(m) => assert!(
                m.contains("--ram-ceiling-bytes") && m.contains("refuses to boot"),
                "the flag parsed and the guard refused the over-ceiling default config: {m}"
            ),
            other => panic!("expected the ram-ceiling refuse-to-boot usage error, got {other:?}"),
        }
    }

    #[test]
    fn the_delivery_config_rejects_unlimited_without_the_opt_in() {
        // The core DeliveryConfig is the typed-error layer the CLI relies on (#63): unlimited
        // without the flag is the typed ConfigError, not a panic.
        use ironbus_core::delivery::ConfigError;
        assert_eq!(
            DeliveryConfig::new(0, false, Vec::new()).unwrap_err(),
            ConfigError::UnlimitedDeliverNotAllowed
        );
        // With the opt-in it builds.
        assert!(DeliveryConfig::new(0, true, Vec::new()).is_ok());
    }

    #[test]
    fn serve_parses_the_allow_unlimited_deliver_flag() {
        // The flag is a bare boolean (no value). Parsing must NOT reject it as an unknown flag; the
        // config then fails on the missing --data-dir, proving the flag itself parsed cleanly.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-deliver".to_string(),
                "0".to_string(),
                "--allow-unlimited-deliver".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        // It got past flag parsing and config validation (unlimited is now allowed) to the
        // data-dir requirement, so the flag both parsed and lifted the unlimited rejection.
        match e {
            CliError::Usage(m) => assert!(m.contains("--data-dir"), "{m}"),
            other => panic!("expected the data-dir usage error, got {other:?}"),
        }
    }

    #[test]
    fn take_number_list_parses_a_comma_separated_schedule() {
        let args = vec!["--backoff-ms".to_string(), "100, 500 ,2000".to_string()];
        let mut i = 0;
        let list = take_number_list("--backoff-ms", &args, &mut i).unwrap();
        assert_eq!(list, vec![100, 500, 2000]);
        assert_eq!(i, 2, "advances past the flag and its value");
        // A single value is a one-element schedule.
        let args = vec!["--backoff-ms".to_string(), "0".to_string()];
        let mut i = 0;
        assert_eq!(
            take_number_list("--backoff-ms", &args, &mut i).unwrap(),
            vec![0]
        );
    }

    #[test]
    fn take_number_list_rejects_a_bad_element() {
        // A non-numeric element or a stray comma (empty element) is a usage error, so a typo is
        // caught before the broker opens.
        for raw in ["100,nope,2000", "100,,200", ""] {
            let args = vec!["--backoff-ms".to_string(), raw.to_string()];
            let mut i = 0;
            match take_number_list("--backoff-ms", &args, &mut i) {
                Err(CliError::Usage(m)) => assert!(m.contains("--backoff-ms"), "{m}"),
                other => panic!("expected a usage error for `{raw}`, got {other:?}"),
            }
        }
    }

    #[test]
    fn serve_rejects_a_bad_backoff_ms() {
        // End to end through the flag parser: a malformed --backoff-ms is a usage error (exit 1).
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--backoff-ms".to_string(),
                "100,bad,2000".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--backoff-ms"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_in_flight() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-in-flight".to_string(),
                "lots".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-in-flight"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_zero_max_in_flight() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-mif0-never-created".to_string(),
                "--max-in-flight".to_string(),
                "0".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("at least 1"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_zero_consumer_credit() {
        // #65: a zero per-consumer credit would deliver nothing to any connection; reject it as a
        // usage error before the broker opens (the engine also floors it to 1, but a typo is caught
        // here loudly rather than silently behaving as 1).
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-cc0-never-created".to_string(),
                "--consumer-credit".to_string(),
                "0".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--consumer-credit"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_segment_bytes() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-segment-bytes".to_string(),
                "big".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-segment-bytes"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_total_bytes() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-total-bytes".to_string(),
                "lots".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-total-bytes"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_accepts_a_zero_max_total_bytes_meaning_unlimited() {
        // 0 is the default (unlimited) and an explicit 0 must parse the same, then fail only on
        // the unrelated unreachable bind path proves it was accepted, not rejected as usage.
        // Here we point at a never-created data dir with a valid wire addr; the flag parsing and
        // validation pass (no usage error), so the failure is internal/bind, never EXIT_USAGE.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-mtb0-never-served".to_string(),
                "--max-total-bytes".to_string(),
                "0".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "an explicit --max-total-bytes 0 (unlimited) parses and validates: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-mtb0-never-served");
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_retained_bytes() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-retained-bytes".to_string(),
                "lots".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-retained-bytes"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_accepts_a_max_retained_bytes_value() {
        // A valid --max-retained-bytes parses and validates (no usage error); the only failure is
        // the unrelated bind on an unreachable addr, proving the flag was accepted, not rejected.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-mrb-never-served".to_string(),
                "--max-retained-bytes".to_string(),
                "4096".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "a valid --max-retained-bytes parses and validates: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-mrb-never-served");
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_age_ms() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-age-ms".to_string(),
                "soon".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-age-ms"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_messages() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-messages".to_string(),
                "many".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-messages"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_accepts_max_age_ms_and_max_messages_values() {
        // Both new retention flags parse and validate (no usage error); the only failure is the
        // unrelated bind on an unreachable addr, proving the flags were accepted, not rejected.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-age-count-never-served".to_string(),
                "--max-age-ms".to_string(),
                "60000".to_string(),
                "--max-messages".to_string(),
                "100000".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "valid --max-age-ms and --max-messages parse and validate: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-age-count-never-served");
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_groups() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-groups".to_string(),
                "many".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-groups"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_accepts_a_max_groups_value() {
        // A valid --max-groups parses and validates (no usage error); the only failure is the
        // unrelated bind on an unreachable addr, proving the flag was accepted, not rejected.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-mg-never-served".to_string(),
                "--max-groups".to_string(),
                "16".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "a valid --max-groups parses and validates: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-mg-never-served");
    }

    #[test]
    fn serve_accepts_a_zero_max_groups_meaning_unlimited() {
        // `0` = unlimited (the cap is off), matching the `0` = off convention of the other bounds.
        // An explicit 0 must parse the same as the default, so the only failure is the unrelated
        // bind path, never EXIT_USAGE.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-mg0-never-served".to_string(),
                "--max-groups".to_string(),
                "0".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "an explicit --max-groups 0 (unlimited) parses and validates: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-mg0-never-served");
    }

    #[test]
    fn serve_rejects_a_non_numeric_max_streams() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--max-streams".to_string(),
                "many".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--max-streams"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_accepts_a_zero_max_streams_meaning_unlimited() {
        // `0` = unlimited (the cap is off), matching the `0` = off convention of the other bounds.
        // An explicit 0 must parse the same as the default, so the only failure is the unrelated
        // bind path, never EXIT_USAGE.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-ms0-never-served".to_string(),
                "--max-streams".to_string(),
                "0".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "an explicit --max-streams 0 (unlimited) parses and validates: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-ms0-never-served");
    }

    #[test]
    fn max_streams_resolves_flag_over_preset_over_default() {
        // The resolution precedence (#863, flag > preset > default): the flag wins; absent the flag
        // the edge-tiny preset's LOWERED 64 flows through; absent any profile the balanced default.
        let c = parse_serve_flags(&serve_args(&["--max-streams", "7"]))
            .unwrap()
            .config;
        assert_eq!(c.max_streams, 7, "the flag value wins");
        let c = parse_serve_flags(&serve_args(&["--profile", "edge-tiny"]))
            .unwrap()
            .config;
        assert_eq!(c.max_streams, 64, "edge-tiny lowers the stream cap");
        let c = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert_eq!(
            c.max_streams, DEFAULT_MAX_STREAMS,
            "the balanced default (1024)"
        );
    }

    // ----- max_open_streams hot-set LRU flag (#565) -----

    #[test]
    fn serve_accepts_a_zero_max_open_streams_meaning_unlimited() {
        // `0` = unlimited (never evict), matching the `0` = off convention of the other bounds. An
        // explicit 0 must parse the same as the default, so the only failure is the unrelated bind
        // path, never EXIT_USAGE.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-mos0-never-served".to_string(),
                "--max-open-streams".to_string(),
                "0".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "an explicit --max-open-streams 0 (unlimited) parses and validates: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-mos0-never-served");
    }

    #[test]
    fn max_open_streams_resolves_flag_over_preset_over_default() {
        // The resolution precedence (#565, flag > preset > default): the flag wins; absent the flag the
        // edge-tiny preset's LOWERED 64 flows through; absent any profile the balanced default (1024).
        let c = parse_serve_flags(&serve_args(&["--max-open-streams", "9"]))
            .unwrap()
            .config;
        assert_eq!(c.max_open_streams, 9, "the flag value wins");
        let c = parse_serve_flags(&serve_args(&["--profile", "edge-tiny"]))
            .unwrap()
            .config;
        assert_eq!(
            c.max_open_streams, 64,
            "edge-tiny lowers the open-stream hot-set cap"
        );
        let c = parse_serve_flags(&serve_args(&[])).unwrap().config;
        assert_eq!(
            c.max_open_streams, DEFAULT_MAX_OPEN_STREAMS,
            "the balanced default (1024)"
        );
    }

    // ----- Idle named-group eviction flag (#277) -----

    #[test]
    fn serve_parses_the_group_idle_evict_ms_flag() {
        // The --group-idle-evict-ms flag (#277) parses its value into the ServeConfig, so the engine
        // receives the configured idle window.
        let parsed = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/ironbus-cli-gie-never-served".to_string(),
            "--group-idle-evict-ms".to_string(),
            "60000".to_string(),
        ])
        .unwrap();
        assert_eq!(parsed.config.group_idle_evict_ms, 60000);
    }

    #[test]
    fn the_group_idle_evict_ms_default_is_disabled() {
        // The default is 0 (disabled / never evict), matching the engine default and the `0` = off
        // convention of the other bounds, so an unconfigured broker never reclaims named groups.
        let parsed = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/ironbus-cli-gie-default-never-served".to_string(),
        ])
        .unwrap();
        assert_eq!(
            parsed.config.group_idle_evict_ms,
            DEFAULT_GROUP_IDLE_EVICT_MS
        );
        assert_eq!(DEFAULT_GROUP_IDLE_EVICT_MS, 0);
    }

    #[test]
    fn serve_accepts_a_zero_group_idle_evict_ms_meaning_disabled() {
        // An explicit 0 (disabled) parses the same as the default, so the only failure is the
        // unrelated bind path, never EXIT_USAGE.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-gie0-never-served".to_string(),
                "--group-idle-evict-ms".to_string(),
                "0".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "an explicit --group-idle-evict-ms 0 (disabled) parses and validates: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-gie0-never-served");
    }

    #[test]
    fn serve_rejects_a_non_numeric_group_idle_evict_ms() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--group-idle-evict-ms".to_string(),
                "soon".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--group-idle-evict-ms"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    /// A mistake such as seconds instead of milliseconds must not take away the groups of consumers that work on a message.
    #[test]
    fn a_group_cannot_expire_while_a_consumer_works_on_a_message() {
        let config = |flags: &[&str]| parse_serve_flags(&serve_args(flags)).unwrap().config;
        for (flags, least) in [
            (&[][..], 300_000),
            (&["--visibility-timeout-ms", "400000"][..], 400_000),
            (&["--consume-longpoll-ms", "500000"][..], 500_000),
        ] {
            let mut config = config(flags);
            assert_eq!(config.group_expiry_ms, 0);
            for (millis, is_valid) in [(0, true), (1, false), (least - 1, false), (least, true)] {
                config.group_expiry_ms = millis;
                let checked = validate_serve_config(&config);
                assert_eq!(checked.is_ok(), is_valid, "{millis}: {checked:?}");
                if let Err(CliError::Usage(refused)) = checked {
                    assert!(refused.contains(&least.to_string()), "{refused}");
                }
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn the_engine_knows_when_groups_expire() {
        let config = parse_serve_flags(&serve_args(&["--group-expiry-ms", "300000"]));
        let config = config.unwrap().config;
        let engine = open_engine_with(EphemeralFs::new(), &config, &[], &[], "in a test").unwrap();
        let nanos = 300_000 * 1_000_000;
        assert_eq!(engine.config_snapshot().group_expiry_nanos, nanos);
        let shown = materialized_config_line(&config, "127.0.0.1:1", None);
        assert!(shown.contains(" group_expiry_ms=300000 "), "{shown}");
    }

    /// In a cluster, others have the same files. So whatever an operator has set, a broker does not go on with damaged ones, and says
    /// how to get good ones.
    #[cfg(unix)]
    #[test]
    fn a_broker_of_a_cluster_refuses_damaged_files() {
        use ironbus_storage::fault::FaultFs;
        use ironbus_storage::io::RandomAccessFile as _;
        use ironbus_storage::naming::segment_file_name;

        let (disk, control) = FaultFs::new(InMemoryFs::new());
        let config = ServeConfig {
            damaged_segments: DamagedSegments::Accept,
            ..test_serve_config(64, 1)
        };
        let open = || open_engine_with(disk.clone(), &config, &[], &[], "of the cluster");
        let mut engine = open().unwrap();
        for payload in [b"first", b"later"] {
            let message = Append {
                timestamp_ms: 1,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload,
            };
            engine.produce(&message).unwrap();
        }
        drop(engine);
        let file = disk.inner().open(&segment_file_name(0)).unwrap();
        let place = file.snapshot().windows(5).position(|text| text == b"first");
        file.write_all_at(b"wrong", place.unwrap() as u64).unwrap();

        control.set_must_be_whole(true);
        let refusal = open().err().unwrap();
        assert!(refusal.is_damage);
        let text = refusal.error.to_string();
        assert!(
            text.contains("good files") && text.contains("--cluster-join"),
            "{text}"
        );
        control.set_must_be_whole(false);
        let engine = open().unwrap();
        assert_eq!(engine.recovery_loss().total_records_lost_estimate, 1);
    }

    // ----- Per-consumer BYTE budget flag (#275) -----

    #[test]
    fn serve_parses_the_consumer_credit_bytes_flag() {
        // The --consumer-credit-bytes flag (#275) parses its value into the ServeConfig, so the
        // engine receives the configured byte budget.
        let parsed = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/ironbus-cli-ccb-never-served".to_string(),
            "--consumer-credit-bytes".to_string(),
            "65536".to_string(),
        ])
        .unwrap();
        assert_eq!(parsed.config.consumer_credit_bytes, 65536);
    }

    #[test]
    fn the_consumer_credit_bytes_default_is_eight_mib() {
        // Omitted, the flag defaults to 8 MiB, aliased to the engine default so the two never drift.
        let parsed = parse_serve_flags(&["--data-dir".to_string(), "/tmp/x".to_string()]).unwrap();
        assert_eq!(
            parsed.config.consumer_credit_bytes,
            DEFAULT_CONSUMER_CREDIT_BYTES
        );
        assert_eq!(DEFAULT_CONSUMER_CREDIT_BYTES, 8 * 1024 * 1024);
    }

    // ----- Env-var mapping with flag > env > default precedence (#89) -----

    /// Builds an injected env lookup from a fixed list of (name, value) pairs, so the env layer is
    /// driven DETERMINISTICALLY without touching (and racing on) the real process environment.
    fn fixed_env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: std::collections::HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        move |name: &str| map.get(name).cloned()
    }

    #[test]
    fn the_env_var_name_mapping_is_ironbus_uppercase_underscored() {
        // `--max-total-bytes` -> `IRONBUS_MAX_TOTAL_BYTES`, `--data-dir` -> `IRONBUS_DATA_DIR`,
        // `--addr` -> `IRONBUS_ADDR`: leading dashes stripped, `-` -> `_`, uppercased, `IRONBUS_`.
        assert_eq!(env_var_name("--max-total-bytes"), "IRONBUS_MAX_TOTAL_BYTES");
        assert_eq!(env_var_name("--data-dir"), "IRONBUS_DATA_DIR");
        assert_eq!(env_var_name("--addr"), "IRONBUS_ADDR");
        assert_eq!(env_var_name("--enable-admin"), "IRONBUS_ENABLE_ADMIN");
    }

    #[test]
    fn env_var_sets_a_value_when_no_flag_is_given() {
        // No `--max-total-bytes` flag, but `IRONBUS_MAX_TOTAL_BYTES` set: the env value applies.
        let env = fixed_env(&[
            ("IRONBUS_MAX_TOTAL_BYTES", "4096"),
            ("IRONBUS_DATA_DIR", "/tmp/ironbus-env-dd"),
            ("IRONBUS_ADDR", "127.0.0.1:9999"),
        ]);
        let parsed = parse_serve_flags_with_env(&[], &env).expect("env-only serve config resolves");
        assert_eq!(parsed.config.max_total_bytes, 4096, "env value applied");
        assert_eq!(parsed.data_dir.as_deref(), Some("/tmp/ironbus-env-dd"));
        assert_eq!(parsed.addr, "127.0.0.1:9999");
    }

    #[test]
    fn an_explicit_flag_overrides_the_env_var() {
        // The flag wins over the env var (flag > env): `--max-total-bytes 100` beats the env's 4096.
        let env = fixed_env(&[
            ("IRONBUS_MAX_TOTAL_BYTES", "4096"),
            ("IRONBUS_ADDR", "127.0.0.1:9999"),
        ]);
        let parsed = parse_serve_flags_with_env(
            &[
                "--max-total-bytes".to_string(),
                "100".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1234".to_string(),
            ],
            &env,
        )
        .unwrap();
        assert_eq!(parsed.config.max_total_bytes, 100, "the flag overrides env");
        assert_eq!(parsed.addr, "127.0.0.1:1234", "the flag overrides env");
    }

    #[test]
    fn the_default_applies_when_neither_flag_nor_env_is_given() {
        // Neither a flag nor an env var: the compiled default (flag > env > default).
        let env = fixed_env(&[]);
        let parsed = parse_serve_flags_with_env(&[], &env).unwrap();
        assert_eq!(parsed.config.max_total_bytes, DEFAULT_MAX_TOTAL_BYTES);
        assert_eq!(parsed.addr, DEFAULT_ADDR);
        assert_eq!(
            parsed.data_dir, None,
            "no data dir from flag, env, or default"
        );
    }

    #[test]
    fn the_wal_fsync_headroom_resolves_flag_over_env_over_default_and_logs_it() {
        // The #378 knob follows the standard flag > env > default precedence, defaults to OFF, and is
        // surfaced on the materialized-config startup line so an operator sees the active bound.
        // Default: OFF (0), a zero-config broker is unchanged.
        let parsed = parse_serve_flags(&serve_args(&[])).unwrap();
        assert_eq!(
            parsed.config.wal_fsync_headroom_bytes, DEFAULT_WAL_FSYNC_HEADROOM_BYTES,
            "the default headroom is the compiled default (0 = off)"
        );
        assert_eq!(
            parsed.config.wal_fsync_headroom_bytes, 0,
            "the compiled default is off"
        );

        // Env var sets it when no flag is given.
        let env = fixed_env(&[("IRONBUS_WAL_FSYNC_HEADROOM_BYTES", "65536")]);
        let from_env = parse_serve_flags_with_env(&serve_args(&[]), &env).unwrap();
        assert_eq!(
            from_env.config.wal_fsync_headroom_bytes, 65536,
            "the env var applies when no flag is given"
        );

        // The flag overrides the env var.
        let from_flag =
            parse_serve_flags_with_env(&serve_args(&["--wal-fsync-headroom-bytes", "4096"]), &env)
                .unwrap();
        assert_eq!(
            from_flag.config.wal_fsync_headroom_bytes, 4096,
            "the flag overrides the env var (flag > env)"
        );

        // The materialized-config startup line carries the resolved value.
        let line = materialized_config_line(
            &from_flag.config,
            "127.0.0.1:7777",
            Some(Path::new("/var/lib/ironbus")),
        );
        assert!(
            line.contains("wal_fsync_headroom_bytes=4096"),
            "the materialized-config line surfaces the resolved headroom: {line}"
        );
    }

    #[test]
    fn an_invalid_env_value_is_a_typed_error_naming_the_env_var() {
        // A non-numeric env value where a number is expected is a usage error that NAMES THE ENV VAR
        // (not the flag), exactly as a bad flag value names the flag.
        let env = fixed_env(&[("IRONBUS_MAX_TOTAL_BYTES", "not-a-number")]);
        let e = parse_serve_flags_with_env(&[], &env).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => {
                assert!(
                    m.contains("IRONBUS_MAX_TOTAL_BYTES"),
                    "names the env var: {m}"
                );
                assert!(m.contains("not-a-number"), "echoes the bad value: {m}");
            }
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn an_env_supplied_bool_and_list_resolve_through_the_seam() {
        // The boolean (`IRONBUS_ENABLE_ADMIN`) and the comma-separated list (`IRONBUS_BACKOFF_MS`)
        // resolve through the env seam with the same grammar as their flags.
        let env = fixed_env(&[
            ("IRONBUS_ENABLE_ADMIN", "true"),
            ("IRONBUS_BACKOFF_MS", "100, 500 ,2000"),
        ]);
        let parsed = parse_serve_flags_with_env(&[], &env).unwrap();
        assert!(
            parsed.config.enable_admin,
            "env-supplied bool enabled admin"
        );
        assert_eq!(
            parsed.config.backoff_ms,
            vec![100, 500, 2000],
            "env list parsed"
        );
        // An invalid bool value names the env var.
        let bad = parse_serve_flags_with_env(&[], &fixed_env(&[("IRONBUS_ENABLE_ADMIN", "maybe")]))
            .unwrap_err();
        match bad {
            CliError::Usage(m) => assert!(m.contains("IRONBUS_ENABLE_ADMIN"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn an_env_supplied_disk_full_policy_resolves_and_a_bad_one_names_the_env_var() {
        let parsed = parse_serve_flags_with_env(
            &[],
            &fixed_env(&[("IRONBUS_DISK_FULL_POLICY", "drop-oldest")]),
        )
        .unwrap();
        assert_eq!(
            parsed.config.disk_full_policy,
            DiskFullPolicyArg::DropOldest
        );
        let bad = parse_serve_flags_with_env(
            &[],
            &fixed_env(&[("IRONBUS_DISK_FULL_POLICY", "drop-everything")]),
        )
        .unwrap_err();
        match bad {
            CliError::Usage(m) => assert!(m.contains("IRONBUS_DISK_FULL_POLICY"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    // ----- data_dir lifecycle and the single-broker lock on serve (#89) -----

    #[cfg(unix)]
    #[test]
    fn serve_creates_a_missing_data_dir() {
        // serve creates the data dir (and parents) if absent. We point it at an UNBINDABLE address so
        // the call errors at the bind step (after the dir is prepared), proving creation happened
        // without leaving a broker running.
        let dir = std::env::temp_dir().join(format!(
            "ironbus-cli-serve-mkdir-{}/nested/leaf",
            std::process::id()
        ));
        let base =
            std::env::temp_dir().join(format!("ironbus-cli-serve-mkdir-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        assert!(!dir.exists());
        let mut buf = Vec::new();
        // Port 0 binds fine, so use a LOOPBACK address the OS refuses to bind to force a post-prepare
        // error. `127.0.0.1:1` is loopback (so it passes the #629 fail-closed bind invariant, which
        // would otherwise refuse a NON-loopback bind without TLS+auth BEFORE the data dir is touched)
        // yet port 1 is privileged, so a non-root test binds it with EACCES — failing at the bind step
        // AFTER the data dir is prepared, exactly as this test needs.
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        // It got past the data-dir lifecycle (the dir now exists) and failed later (bind).
        assert!(
            dir.is_dir(),
            "serve created the missing data dir and parents: {e}"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn serve_on_a_non_directory_data_dir_is_a_usage_error() {
        // A --data-dir that exists but is a regular file is a typed usage error naming the path,
        // before the broker opens.
        let base =
            std::env::temp_dir().join(format!("ironbus-cli-serve-nondir-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let file = base.join("not-a-dir");
        std::fs::write(&file, b"x").unwrap();
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                file.display().to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE, "{e}");
        match &e {
            CliError::Usage(m) => assert!(m.contains("not a directory"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[test]
    fn serve_fails_fast_when_the_data_dir_is_already_locked() {
        // Hold the single-broker lock, then attempt a serve on the same data dir: it must fail fast
        // with the typed "already running" error (a non-zero exit), NOT double-open and corrupt.
        let dir =
            std::env::temp_dir().join(format!("ironbus-cli-serve-locked-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dirlock::prepare_data_dir(&dir).unwrap();
        let held = dirlock::DirLock::acquire(&dir).unwrap();
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                dir.display().to_string(),
                "--addr".to_string(),
                "127.0.0.1:0".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(e.exit_code(), 0, "a contended serve exits non-zero: {e}");
        let msg = e.to_string();
        assert!(
            msg.contains("already running"),
            "the typed single-broker error: {msg}"
        );
        drop(held);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_zero_config_serve_leaves_the_egress_aimd_off() {
        // The inert-default contract (#402, the review blocker): with NO flags, --egress-limit
        // resolves to 0 (the engine's AIMD-enabled gate is egress_limit != 0), so a zero-config
        // broker grants the full consumer credit exactly as before the AIMD existed.
        let parsed = parse_serve_flags(&serve_args(&[])).unwrap();
        assert_eq!(
            parsed.config.egress_limit, 0,
            "the compiled default must leave the egress AIMD OFF"
        );
    }

    #[test]
    fn serve_enable_admin_is_off_by_default_and_set_by_the_flag() {
        // The read-only /admin endpoint (#99) is opt-in: absent the flag it is off.
        let off = parse_serve_flags(&["--data-dir".to_string(), "/tmp/x".to_string()]).unwrap();
        assert!(!off.config.enable_admin, "admin is off by default");
        // `--enable-admin` is a bare boolean (no value): it sets the flag and the loop advances one
        // token, so a following flag still parses.
        let on = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/x".to_string(),
            "--enable-admin".to_string(),
            "--max-in-flight".to_string(),
            "8".to_string(),
        ])
        .unwrap();
        assert!(on.config.enable_admin, "admin is on with --enable-admin");
        assert_eq!(on.config.max_in_flight, 8, "the trailing flag still parses");
    }

    // `#[cfg(unix)]`: `passwd` writes the identity table at POSIX 0600 and is Unix-only; the test
    // stages files with `from_mode` and reads back the mode, the same `cfg(unix)` precedent as the
    // `load_auth_config` test above.
    #[cfg(unix)]
    #[test]
    fn passwd_sets_a_password_that_round_trips_through_the_verify_path() {
        use ironbus_server::auth::Scope;
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let table = dir.path().join("auth.toml");
        // The password is sourced from a FILE (a secret reference), never the command line. The file is
        // owner-only so the StrictModes check passes.
        let pw_file = dir.path().join("pw.txt");
        {
            let mut f = std::fs::File::create(&pw_file).unwrap();
            // A trailing newline (the `printf 'pw\n'` shape) must be trimmed by the reader.
            f.write_all(b"s3cr3t-pass\n").unwrap();
        }
        std::fs::set_permissions(&pw_file, std::fs::Permissions::from_mode(0o600)).unwrap();

        let mut out = Vec::new();
        run_passwd(
            &[
                "--auth-config".to_string(),
                table.to_str().unwrap().to_string(),
                "--user".to_string(),
                "alice".to_string(),
                "--scopes".to_string(),
                "subscribe,admin".to_string(),
                "--password-file".to_string(),
                pw_file.to_str().unwrap().to_string(),
            ],
            &mut out,
        )
        .unwrap();
        let stdout = String::from_utf8(out).unwrap();
        // NEVER echoes the password (nor the hash) on the confirmation line.
        assert!(stdout.contains("set password for `alice`"));
        assert!(
            !stdout.contains("s3cr3t-pass"),
            "must not echo the password: {stdout}"
        );

        // The written table is OWNER-ONLY 0600, and its contents are the HASH, not the plaintext.
        let mode = std::fs::metadata(&table).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "the identity table must be owner-only 0600");
        let written = std::fs::read_to_string(&table).unwrap();
        assert!(
            !written.contains("s3cr3t-pass"),
            "the table must store only the hash"
        );
        assert!(
            written.contains("$argon2id$"),
            "the table stores an Argon2id PHC string"
        );

        // Round-trip: the broker's loader accepts it, and the password verifies with the pinned scopes.
        let transport = ts(None, None, None, Some(table.to_str().unwrap()), false);
        let cfg = load_auth_config(&transport, None)
            .unwrap()
            .expect("an auth config")
            .config;
        let (id, _) = cfg
            .authenticate(
                &ironbus_proto::message::AuthCredential {
                    mechanism: ironbus_proto::message::AuthMechanism::Password,
                    material: ironbus_proto::message::pack_password_material(
                        b"alice",
                        b"s3cr3t-pass",
                    )
                    .unwrap(),
                },
                None,
            )
            .expect("the set password verifies");
        assert_eq!(id.name, "alice");
        assert!(id.scopes.has(Scope::Subscribe) && id.scopes.has(Scope::Admin));
        assert!(
            !id.scopes.has(Scope::Publish),
            "no implication: publish was not granted"
        );
        // The WRONG password is rejected.
        assert!(cfg
            .authenticate(
                &ironbus_proto::message::AuthCredential {
                    mechanism: ironbus_proto::message::AuthMechanism::Password,
                    material: ironbus_proto::message::pack_password_material(b"alice", b"wrong")
                        .unwrap(),
                },
                None,
            )
            .is_err());
    }

    #[cfg(unix)]
    #[test]
    // One linear round-trip test (mint a table, update, remove, re-load and assert each step);
    // the #635 `load_auth_config` audit-emitter parameter widened two call lines, nudging the body
    // just over the line cap. It is a single cohesive scenario, so allow the length rather than split.
    #[allow(clippy::too_many_lines)]
    fn passwd_update_and_remove_preserve_other_identities() {
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let table = dir.path().join("auth.toml");
        // Seed a table with a TOKEN identity that passwd must PRESERVE untouched.
        let token_hex = {
            use sha2::{Digest, Sha256};
            use std::fmt::Write as _;
            let d = Sha256::digest(b"tok");
            let mut s = String::new();
            for b in d {
                let _ = write!(s, "{b:02x}");
            }
            s
        };
        {
            let mut f = std::fs::File::create(&table).unwrap();
            write!(
                f,
                "[[identity]]\nname = \"producer\"\nscopes = [\"publish\"]\ntoken_hashes = [\"{token_hex}\"]\n"
            )
            .unwrap();
        }
        std::fs::set_permissions(&table, std::fs::Permissions::from_mode(0o600)).unwrap();

        // Set a password user via stdin is awkward in-test; use a password file.
        let pw_file = dir.path().join("pw.txt");
        std::fs::write(&pw_file, b"pw1").unwrap();
        std::fs::set_permissions(&pw_file, std::fs::Permissions::from_mode(0o600)).unwrap();
        let set = |scopes: &str, out: &mut Vec<u8>| {
            run_passwd(
                &[
                    "--auth-config".to_string(),
                    table.to_str().unwrap().to_string(),
                    "--user".to_string(),
                    "bob".to_string(),
                    "--scopes".to_string(),
                    scopes.to_string(),
                    "--password-file".to_string(),
                    pw_file.to_str().unwrap().to_string(),
                ],
                out,
            )
        };
        set("subscribe", &mut Vec::new()).unwrap();
        // Update bob's scopes (re-set) — must not duplicate the identity.
        set("subscribe,admin", &mut Vec::new()).unwrap();

        let cfg = load_auth_config(
            &ts(None, None, None, Some(table.to_str().unwrap()), false),
            None,
        )
        .unwrap()
        .expect("config")
        .config;
        // The preserved token identity still authenticates.
        assert!(cfg
            .authenticate(
                &ironbus_proto::message::AuthCredential {
                    mechanism: ironbus_proto::message::AuthMechanism::Bearer,
                    material: b"tok".to_vec(),
                },
                None,
            )
            .is_ok());
        // bob authenticates with the UPDATED scopes.
        let (bob, _) = cfg
            .authenticate(
                &ironbus_proto::message::AuthCredential {
                    mechanism: ironbus_proto::message::AuthMechanism::Password,
                    material: ironbus_proto::message::pack_password_material(b"bob", b"pw1")
                        .unwrap(),
                },
                None,
            )
            .unwrap();
        assert!(bob.scopes.has(ironbus_server::auth::Scope::Admin));

        // REMOVE bob; the token identity survives, bob no longer authenticates.
        run_passwd(
            &[
                "--auth-config".to_string(),
                table.to_str().unwrap().to_string(),
                "--user".to_string(),
                "bob".to_string(),
                "--remove".to_string(),
            ],
            &mut Vec::new(),
        )
        .unwrap();
        let cfg2 = load_auth_config(
            &ts(None, None, None, Some(table.to_str().unwrap()), false),
            None,
        )
        .unwrap()
        .expect("config")
        .config;
        assert!(cfg2
            .authenticate(
                &ironbus_proto::message::AuthCredential {
                    mechanism: ironbus_proto::message::AuthMechanism::Password,
                    material: ironbus_proto::message::pack_password_material(b"bob", b"pw1")
                        .unwrap(),
                },
                None,
            )
            .is_err());
        assert!(cfg2
            .authenticate(
                &ironbus_proto::message::AuthCredential {
                    mechanism: ironbus_proto::message::AuthMechanism::Bearer,
                    material: b"tok".to_vec(),
                },
                None,
            )
            .is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn passwd_rejects_an_empty_password_and_an_unknown_scope_and_a_missing_remove_target() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let table = dir.path().join("auth.toml");
        let pw_file = dir.path().join("pw.txt");
        std::fs::write(&pw_file, b"").unwrap(); // empty password
        std::fs::set_permissions(&pw_file, std::fs::Permissions::from_mode(0o600)).unwrap();
        // Empty password is refused (no identity table is written).
        let e = run_passwd(
            &[
                "--auth-config".to_string(),
                table.to_str().unwrap().to_string(),
                "--user".to_string(),
                "x".to_string(),
                "--password-file".to_string(),
                pw_file.to_str().unwrap().to_string(),
            ],
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(matches!(e, CliError::Usage(_)));

        // Unknown scope is refused.
        std::fs::write(&pw_file, b"p").unwrap();
        let e = run_passwd(
            &[
                "--auth-config".to_string(),
                table.to_str().unwrap().to_string(),
                "--user".to_string(),
                "x".to_string(),
                "--scopes".to_string(),
                "superuser".to_string(),
                "--password-file".to_string(),
                pw_file.to_str().unwrap().to_string(),
            ],
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(matches!(e, CliError::Usage(_)));

        // Removing a non-existent user is a typed error (the table does not exist / has no such user).
        let e = run_passwd(
            &[
                "--auth-config".to_string(),
                table.to_str().unwrap().to_string(),
                "--user".to_string(),
                "ghost".to_string(),
                "--remove".to_string(),
            ],
            &mut Vec::new(),
        )
        .unwrap_err();
        assert!(matches!(e, CliError::Usage(_)));
    }

    #[test]
    fn serve_otlp_export_is_off_by_default_and_set_by_the_flags() {
        // OTLP span export (#352) is opt-in: absent the flags it is off with no endpoint.
        let off = parse_serve_flags(&["--data-dir".to_string(), "/tmp/x".to_string()]).unwrap();
        assert!(!off.config.enable_otlp_export, "export is off by default");
        assert!(off.config.otlp_endpoint.is_none(), "no endpoint by default");
        // `--enable-otlp-export` is a bare boolean (advances one token); `--otlp-endpoint` takes a
        // value. Both parse, and a trailing flag after the bare flag still parses.
        let on = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/x".to_string(),
            "--enable-otlp-export".to_string(),
            "--otlp-endpoint".to_string(),
            "http://collector:4317".to_string(),
            "--max-in-flight".to_string(),
            "8".to_string(),
        ])
        .unwrap();
        assert!(on.config.enable_otlp_export, "export is on with the flag");
        assert_eq!(
            on.config.otlp_endpoint.as_deref(),
            Some("http://collector:4317"),
            "the endpoint is parsed"
        );
        assert_eq!(on.config.max_in_flight, 8, "the trailing flag still parses");
    }

    #[test]
    fn the_ratio_of_spans_is_from_0_to_1() {
        let data_dir = ["--data-dir", "/tmp/x"];
        // What a start does with these settings.
        let start = |flags: &[&str], variables: &[(&str, &str)]| {
            let args = serve_args(&[&data_dir[..], flags].concat());
            let parsed = parse_serve_flags_with_env(&args, &fixed_env(variables))?;
            parsed.validate()?;
            Ok::<_, CliError>(parsed.config.otlp_sample_ratio)
        };
        let both = |raw: &str| {
            [
                start(&["--otlp-sample-ratio", raw], &[]),
                start(&[], &[("IRONBUS_OTLP_SAMPLE_RATIO", raw)]),
            ]
        };
        let default = start(&[], &[]).unwrap();
        assert!((default - 1.0).abs() < f64::EPSILON, "{default}");
        for good in [0.0, 0.25, 1.0] {
            for found in both(&good.to_string()) {
                let found = found.unwrap();
                assert!((found - good).abs() < f64::EPSILON, "{good}: {found}");
            }
        }
        for bad in ["-0.1", "1.1", "NaN", "inf", "all", ""] {
            for found in both(bad) {
                assert!(matches!(found, Err(CliError::Usage(_))), "{bad:?}");
            }
        }
    }

    #[test]
    fn health_bind_classifies_loopback_and_non_loopback() {
        // The #95 secure-bind classification is on the RESOLVED address. Loopback literals classify
        // loopback; the wildcard and a routable literal classify non-loopback.
        let (_a, loopback) = resolve_and_classify_health_bind("127.0.0.1:9095").unwrap();
        assert!(loopback, "127.0.0.1 is loopback");
        let (_a, loopback) = resolve_and_classify_health_bind("127.0.0.5:9095").unwrap();
        assert!(loopback, "all of 127.0.0.0/8 is loopback");
        let (_a, loopback) = resolve_and_classify_health_bind("[::1]:9095").unwrap();
        assert!(loopback, "::1 is loopback");
        // The unspecified wildcard exposes every interface, so it is NOT loopback.
        let (_a, loopback) = resolve_and_classify_health_bind("0.0.0.0:9095").unwrap();
        assert!(!loopback, "0.0.0.0 (every interface) is non-loopback");
        let (_a, loopback) = resolve_and_classify_health_bind("[::]:9095").unwrap();
        assert!(!loopback, ":: (every interface) is non-loopback");
        // A routable literal IP is non-loopback (a documentation-range address, never dialed).
        let (_a, loopback) = resolve_and_classify_health_bind("192.0.2.1:9095").unwrap();
        assert!(!loopback, "a routable IP is non-loopback");
    }

    #[test]
    fn health_bind_rejects_an_unresolvable_address() {
        // A malformed or unresolvable --health-addr fails closed with a usage error naming the value,
        // never silently binds nothing. `.invalid` is the reserved never-resolves TLD (RFC 6761).
        let e = resolve_and_classify_health_bind("no-such-host.invalid:9095").unwrap_err();
        assert!(matches!(e, CliError::Usage(_)), "got {e:?}");
        let e = resolve_and_classify_health_bind("not-a-host-port").unwrap_err();
        assert!(matches!(e, CliError::Usage(_)), "got {e:?}");
    }

    #[test]
    fn health_bind_decision_is_fail_closed_for_a_non_loopback_bind() {
        // The teeth of the secure-bind guard (#95): a NON-LOOPBACK bind WITHOUT the acknowledgement
        // is refused (the broker would never start). Remove the guard and this fails.
        let e = health_bind_decision("0.0.0.0:9095", false).unwrap_err();
        match e {
            CliError::Usage(m) => {
                assert!(m.contains("0.0.0.0:9095"), "names the address: {m}");
                assert!(
                    m.contains("UNAUTHENTICATED"),
                    "explains the missing auth: {m}"
                );
                assert!(
                    m.contains("--health-allow-public"),
                    "names the ack flag: {m}"
                );
            }
            other => panic!("expected a usage refusal, got {other:?}"),
        }
        // A hostname that resolves to a non-loopback IP is caught the same way (classification is on
        // the resolved address, not the literal string).
        assert!(
            matches!(
                health_bind_decision("192.0.2.7:9095", false),
                Err(CliError::Usage(_))
            ),
            "a routable address with no ack is refused"
        );
    }

    #[test]
    fn health_bind_decision_loopback_binds_silently_and_ack_binds_with_a_warning() {
        // Loopback MAY run unauthenticated with NO warning (the trust boundary is the host).
        let d = health_bind_decision("127.0.0.1:0", false).unwrap();
        assert!(!d.warn_public, "loopback never warns");
        assert!(
            !d.addrs.is_empty(),
            "loopback resolves to an address to bind"
        );
        // The ack flag has no effect on a loopback bind (still silent).
        let d = health_bind_decision("127.0.0.1:0", true).unwrap();
        assert!(!d.warn_public, "loopback stays silent even with the ack");
        // A NON-LOOPBACK bind WITH the acknowledgement starts, and flags the loud warning.
        let d = health_bind_decision("0.0.0.0:0", true).unwrap();
        assert!(
            d.warn_public,
            "an acknowledged non-loopback bind warns loudly"
        );
        assert!(!d.addrs.is_empty(), "it resolves an address to bind");
    }

    // ---- The fail-closed WIRE-BIND invariant (#629, V2-M7) — the load-bearing security property ----

    fn ts(
        tls_cert: Option<&str>,
        tls_key: Option<&str>,
        tls_client_ca: Option<&str>,
        auth_config: Option<&str>,
        insecure_plaintext_wire: bool,
    ) -> TransportSecurityFlags {
        TransportSecurityFlags {
            tls_cert: tls_cert.map(str::to_string),
            tls_key: tls_key.map(str::to_string),
            tls_client_ca: tls_client_ca.map(str::to_string),
            auth_config: auth_config.map(str::to_string),
            insecure_plaintext_wire,
            // The #1067 peer-wire fields default off/absent here; the peer_bind_decision tests
            // construct their own TransportSecurityFlags with these set.
            cluster_secret_file: None,
            insecure_plaintext_peers: false,
            max_preauth_connections: DEFAULT_MAX_PREAUTH_CONNECTIONS,
            preauth_rate_per_ip: DEFAULT_PREAUTH_RATE_PER_IP,
            auth_failure_lockout: DEFAULT_AUTH_FAILURE_LOCKOUT,
        }
    }

    /// Addresses that other hosts can reach.
    const PUBLIC: [&str; 3] = ["0.0.0.0:7777", "[::]:7777", "203.0.113.5:7777"];

    /// The text with which a port is refused before it is opened.
    fn usage_error<T: std::fmt::Debug>(decision: Result<T, CliError>) -> String {
        match decision {
            Err(CliError::Usage(text)) => text,
            other => panic!("not refused: {other:?}"),
        }
    }

    #[test]
    fn a_public_port_needs_encryption_and_a_login() {
        let login = Some("/auth.toml");
        for addr in PUBLIC {
            for login in [None, login] {
                let transport = ts(None, None, None, login, false);
                let text = usage_error(wire_bind_decision(addr, &transport));
                assert!(text.contains(addr), "{text}");
                assert!(text.contains("without encryption"), "{text}");
                assert!(text.contains("--insecure-plaintext-wire"), "{text}");
                // What to do about it depends on the build.
                assert_eq!(text.contains("--tls-cert"), cfg!(feature = "tls"), "{text}");
                assert_eq!(text.contains("no TLS"), !cfg!(feature = "tls"), "{text}");
            }

            // Who accepts a plaintext wire has not accepted yet that everyone comes in.
            let transport = ts(None, None, None, None, true);
            let text = usage_error(wire_bind_decision(addr, &transport));
            assert!(text.contains(addr), "{text}");
            assert!(text.contains("without a login"), "{text}");
            assert!(text.contains("--auth-config"), "{text}");
            assert_eq!(
                text.contains("--tls-client-ca"),
                cfg!(feature = "tls"),
                "{text}"
            );

            let decision = wire_bind_decision(addr, &ts(None, None, None, login, true)).unwrap();
            assert!(decision.is_public);
            let warning = decision.transport_plaintext_optin.unwrap();
            assert_eq!(warning.addr, addr);
        }
    }

    #[cfg(not(feature = "tls"))]
    #[test]
    fn a_non_loopback_bind_with_any_tls_material_is_refused_on_a_non_tls_build() {
        // On a build compiled WITHOUT the `tls` feature, a `--tls-*` value CANNOT encrypt the wire, so
        // accepting it would falsely imply encryption. Every `--tls-*` shape is REFUSED with a typed
        // usage error that names the offending flag — a cert can NEVER imply undelivered encryption.
        for (transport, flag) in [
            (ts(Some("/c.pem"), None, None, None, false), "--tls-cert"),
            (ts(None, Some("/k.pem"), None, None, false), "--tls-key"),
            (
                ts(None, None, Some("/ca.pem"), None, false),
                "--tls-client-ca",
            ),
            // Even alongside auth and the opt-in: the reserved-TLS refusal is checked FIRST.
            (
                ts(
                    Some("/c.pem"),
                    Some("/k.pem"),
                    None,
                    Some("/auth.toml"),
                    true,
                ),
                "--tls-cert",
            ),
        ] {
            let e = wire_bind_decision("0.0.0.0:7777", &transport).unwrap_err();
            assert_eq!(e.exit_code(), EXIT_USAGE);
            match e {
                CliError::Usage(m) => {
                    assert!(m.contains(flag), "names the offending flag {flag}: {m}");
                }
                other => panic!("expected Usage, got {other:?}"),
            }
        }
        // Refused even on a LOOPBACK bind, so a stray cert never creates a false impression of safety.
        let loopback_cert = ts(Some("/c.pem"), None, None, None, false);
        assert!(wire_bind_decision("127.0.0.1:7777", &loopback_cert).is_err());
    }

    /// A certificate encrypts the connections, but it does not say who may connect.
    #[cfg(feature = "tls")]
    #[test]
    fn a_public_port_with_a_certificate_needs_a_login_too() {
        let (cert, key) = (Some("/c.pem"), Some("/k.pem"));
        let (client_ca, login) = (Some("/ca.pem"), Some("/auth.toml"));
        for addr in PUBLIC {
            for accepts_plaintext in [false, true] {
                let transport = ts(cert, key, None, None, accepts_plaintext);
                let text = usage_error(wire_bind_decision(addr, &transport));
                assert!(text.contains("without a login"), "{text}");
                assert!(text.contains("--auth-config"), "{text}");
                assert!(text.contains("--tls-client-ca"), "{text}");
            }
            // The clients log in, or they show a certificate of their own, or both.
            for (client_ca, login) in [(None, login), (client_ca, None), (client_ca, login)] {
                let transport = ts(cert, key, client_ca, login, false);
                let decision = wire_bind_decision(addr, &transport).unwrap();
                assert!(decision.is_public, "there are limits before the login");
                assert!(decision.transport_plaintext_optin.is_none());
            }
        }
        let decision = wire_bind_decision("127.0.0.1:7777", &ts(cert, key, None, None, false));
        assert!(!decision.unwrap().is_public);
    }

    /// Only a part of the files would promise an encryption that the broker cannot deliver.
    #[cfg(feature = "tls")]
    #[test]
    fn incomplete_files_for_tls_are_refused() {
        let (cert, key, client_ca) = (Some("/c.pem"), Some("/k.pem"), Some("/ca.pem"));
        for (cert, key, client_ca) in [
            (cert, None, None),
            (None, key, None),
            (None, None, client_ca),
            (cert, None, client_ca),
            (None, key, client_ca),
        ] {
            let transport = ts(cert, key, client_ca, Some("/auth.toml"), true);
            for addr in ["127.0.0.1:7777", "0.0.0.0:7777"] {
                let text = usage_error(wire_bind_decision(addr, &transport));
                assert!(text.contains("incomplete TLS material"), "{text}");
            }
        }
    }

    // A long-lived self-signed server cert + key (the same fixtures the server/tls tests embed) for
    // exercising the real cert/key load path. Embedded, not rcgen-generated (rcgen pulls banned ring).
    #[cfg(all(feature = "tls", unix))]
    const TLS_TEST_CERT: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBVzCB/aADAgECAhMjGIxpQAwb+081fMl2nX2WEMQ8MAoGCCqGSM49BAMCMB4x
HDAaBgNVBAMME2lyb25idXMtdGVzdC1zZXJ2ZXIwIBcNMjAwMTAxMDAwMDAwWhgP
MjEwMDAxMDEwMDAwMDBaMB4xHDAaBgNVBAMME2lyb25idXMtdGVzdC1zZXJ2ZXIw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAS4ZuCioex4thlFvAdYg6ER4GlPiFK/
yqG6VNwt0cp7LoCwHmOkcr6JLYLNSa2mar9F2nTFk2cSj49+OzMYbF+AoxgwFjAU
BgNVHREEDTALgglsb2NhbGhvc3QwCgYIKoZIzj0EAwIDSQAwRgIhAJ+smDY9Jybx
FoJDOjOor9Cb56IyQQ64ts0roLO5NVx9AiEAnB1pAliacK3UDfG6xKEig12h4tzf
UrjVOalNQ4uwFJg=
-----END CERTIFICATE-----
";
    #[cfg(all(feature = "tls", unix))]
    const TLS_TEST_KEY: &[u8] = b"\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgWd4kisc5NnK6Nv0I
RL0rrbnn9ozoIOti7I4eisF3CHWhRANCAAS4ZuCioex4thlFvAdYg6ER4GlPiFK/
yqG6VNwt0cp7LoCwHmOkcr6JLYLNSa2mar9F2nTFk2cSj49+OzMYbF+A
-----END PRIVATE KEY-----
";

    /// `load_tls_termination` (ADR-0004, #766): a good cert+key with an owner-only key builds a
    /// terminator; a group/world-readable key is refused fail-closed by the `StrictModes` check.
    #[cfg(all(feature = "tls", unix))]
    #[test]
    fn load_tls_termination_builds_from_good_material_and_refuses_a_group_readable_key() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("c.pem");
        let key = dir.path().join("k.pem");
        std::fs::write(&cert, TLS_TEST_CERT).unwrap();
        std::fs::write(&key, TLS_TEST_KEY).unwrap();
        let transport = ts(
            Some(cert.to_str().unwrap()),
            Some(key.to_str().unwrap()),
            None,
            None,
            false,
        );

        // Owner-only key + valid material: loads a terminator.
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
        load_tls_termination(&transport, None).expect("good material loads a terminator");

        // Group-readable key: StrictModes refuses startup fail-closed.
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(
            load_tls_termination(&transport, None).is_err(),
            "a group-readable TLS key must be refused"
        );
    }

    // A test client-CA (self-signed, is_ca) for the mTLS load path. Embedded (rcgen pulls banned ring).
    #[cfg(all(feature = "tls", unix))]
    const TLS_TEST_CLIENT_CA: &[u8] = b"\
-----BEGIN CERTIFICATE-----
MIIBeDCCAR6gAwIBAgIUD1qVcCqTnuzk5f2PPxzBVwN3GOYwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWaXJvbmJ1cy10ZXN0LWNsaWVudC1jYTAgFw03NTAxMDEwMDAw
MDBaGA80MDk2MDEwMTAwMDAwMFowITEfMB0GA1UEAwwWaXJvbmJ1cy10ZXN0LWNs
aWVudC1jYTBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABDDYgFVNE0pzmAR9jf/e
HWGvwuFfXdWUQa9n2nxTYcncGE47i3G4Er2RKnsh6hEfzqliAnoG/DWQxUIJl4C2
euujMjAwMB0GA1UdDgQWBBQkZqZUZaw1BiRdd6FJjsPbMJq4lTAPBgNVHRMBAf8E
BTADAQH/MAoGCCqGSM49BAMCA0gAMEUCIQCjFMv+V2ep2/pvafj0nCL+OOH1glKT
eImsLe+T6lqrpgIgENKsK8qL9U5HkY7evGZM+CZNPHezUtmVVeASiOLgQO8=
-----END CERTIFICATE-----
";

    /// mTLS CLI load path (ADR-0004 increment 3b, #766): `--tls-cert` + `--tls-key` + `--tls-client-ca`
    /// loads an mTLS terminator; a malformed client-CA is refused fail-closed.
    #[cfg(all(feature = "tls", unix))]
    #[test]
    fn load_tls_termination_builds_an_mtls_config_from_a_client_ca() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("c.pem");
        let key = dir.path().join("k.pem");
        let ca = dir.path().join("ca.pem");
        std::fs::write(&cert, TLS_TEST_CERT).unwrap();
        std::fs::write(&key, TLS_TEST_KEY).unwrap();
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&ca, TLS_TEST_CLIENT_CA).unwrap();
        let good = ts(
            Some(cert.to_str().unwrap()),
            Some(key.to_str().unwrap()),
            Some(ca.to_str().unwrap()),
            None,
            false,
        );
        load_tls_termination(&good, None).expect("cert + key + client-CA loads an mTLS terminator");

        // A malformed client-CA is refused fail-closed.
        std::fs::write(&ca, b"not a certificate").unwrap();
        assert!(
            load_tls_termination(&good, None).is_err(),
            "a malformed --tls-client-ca must be refused"
        );
    }

    #[test]
    fn a_loopback_bind_needs_neither_tls_nor_auth_zero_config_dev() {
        // The loopback (zero-config dev) path: no TLS, no auth, no opt-in, and it is PERMITTED,
        // silently — the dev experience is byte-for-byte unchanged.
        let empty = ts(None, None, None, None, false);
        for addr in ["127.0.0.1:7777", "127.0.0.5:7777", "[::1]:7777"] {
            let d = wire_bind_decision(addr, &empty).unwrap();
            assert!(
                d.transport_plaintext_optin.is_none(),
                "a loopback bind ({addr}) needs no transport security and records no opt-in"
            );
            assert!(
                !d.is_public,
                "there are no limits before the login ({addr})"
            );
        }
    }

    /// The port for links between clusters has no login. So it must be opened neither where other hosts can reach it
    /// nor where clients need a login, unless the operator accepts that.
    #[cfg(unix)]
    #[test]
    fn the_port_for_links_needs_consent_where_it_lets_in_too_many() {
        let federation = |stream: &str| {
            let peers = ["east=10.0.0.2:7600".to_string()];
            parse_federation_config(Some("west"), &peers, &[stream.to_string()]).unwrap()
        };
        let serves = federation("orders=@west/orders");
        let copies = federation("orders=@east/orders");
        let nothing = FederationConfig::default();
        let decide = |addr, federation, hub, login: Option<&str>, accepts_plaintext| {
            let transport = TransportSecurityFlags {
                auth_config: login.map(str::to_string),
                insecure_plaintext_peers: accepts_plaintext,
                // This one is only for the port for clients.
                insecure_plaintext_wire: true,
                ..Default::default()
            };
            link_bind_decision(addr, federation, hub, &transport)
        };
        let login = Some("/auth.toml");
        for (federation, hub) in [
            (&serves, None),
            (&nothing, Some("hub")),
            (&serves, Some("hub")),
        ] {
            // Only programs on this host can reach it, and they need no login elsewhere either.
            for accepts_plaintext in [false, true] {
                let link = decide("127.0.0.1:7000", federation, hub, None, accepts_plaintext);
                assert_eq!(link.unwrap(), None);
            }
            for (addr, link_addr, login, reason) in [
                (
                    "127.0.0.1:7000",
                    "127.0.0.1:7002",
                    login,
                    "Clients need a login",
                ),
                ("0.0.0.0:7000", "0.0.0.0:7002", login, "Other hosts"),
                ("0.0.0.0:7000", "0.0.0.0:7002", None, "Other hosts"),
            ] {
                let text = usage_error(decide(addr, federation, hub, login, false));
                assert!(text.contains(link_addr), "{text}");
                assert!(text.contains(reason), "{text}");
                assert!(text.contains("--insecure-plaintext-peers"), "{text}");
                let accepted = decide(addr, federation, hub, login, true).unwrap();
                assert_eq!(
                    accepted,
                    Some(link_addr.parse().unwrap()),
                    "the start warns"
                );
            }
            // There must be a second port to open.
            let text = usage_error(decide("127.0.0.1:0", federation, hub, None, false));
            assert!(text.contains("fixed broker `--addr`"), "{text}");
        }
        // Who only copies from other clusters listens to nobody.
        for federation in [&copies, &nothing] {
            let link = decide("0.0.0.0:0", federation, None, login, false);
            assert_eq!(link.unwrap(), None);
        }
    }

    /// The dry runs and the start refuse the same, and nothing is opened or written before.
    #[cfg(unix)]
    #[test]
    fn a_way_around_the_login_is_refused_before_the_start() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let common = [
            "--addr",
            "127.0.0.1:7000",
            "--data-dir",
            data.to_str().unwrap(),
            "--auth-config",
            "/auth.toml",
        ];
        for ways in [
            &["--leaf-hub-serve", "hub"][..],
            &[
                "--gateway-domain",
                "west",
                "--federate",
                "orders=@west/orders",
            ],
            &["--cluster-id", "1", "--cluster-peer", "1=127.0.0.1:7900"],
        ] {
            let refused = [
                &["config", "validate"][..],
                &["serve", "--check-only"],
                &["serve"],
            ];
            for command in refused {
                let args = argv(&[command, &common[..], ways].concat());
                let text = usage_error(run(&args, &mut Vec::new()));
                assert!(text.contains("--insecure-plaintext-peers"), "{text}");
                assert!(text.contains("lients need a login"), "{text}");
            }
        }
        assert!(!data.exists());
    }

    #[test]
    fn the_wire_bind_classifies_loopback_vs_non_loopback_like_the_health_bind() {
        assert!(is_loopback("--addr", "127.0.0.1:7777").unwrap());
        assert!(is_loopback("--addr", "127.0.0.9:7777").unwrap());
        assert!(is_loopback("--addr", "[::1]:7777").unwrap());
        // The wildcard exposes every interface, so it is NOT loopback.
        assert!(!is_loopback("--addr", "0.0.0.0:7777").unwrap());
        assert!(!is_loopback("--addr", "[::]:7777").unwrap());
        assert!(!is_loopback("--addr", "203.0.113.1:7777").unwrap());
        // A typo fails closed (does not bind nothing).
        assert!(is_loopback("--addr", "not-a-host-port").is_err());
    }

    #[test]
    fn serve_parses_the_transport_security_flags() {
        // The honest surface (#629/#107): auth + the DoS knobs + the explicit plaintext-wire opt-in
        // parse; the `--tls-*` flags are RESERVED/NOT-YET-HONORED and refuse at parse time (asserted
        // separately below), so they never reach a parsed `ServeFlags` here.
        let set = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/x".to_string(),
            "--auth-config".to_string(),
            "/auth.toml".to_string(),
            "--insecure-plaintext-wire".to_string(),
            "--max-preauth-connections".to_string(),
            "64".to_string(),
            "--preauth-rate-per-ip".to_string(),
            "5".to_string(),
            "--auth-failure-lockout".to_string(),
            "3".to_string(),
        ])
        .unwrap();
        assert_eq!(set.transport.tls_cert.as_deref(), None);
        assert_eq!(set.transport.tls_key.as_deref(), None);
        assert_eq!(set.transport.tls_client_ca.as_deref(), None);
        assert_eq!(set.transport.auth_config.as_deref(), Some("/auth.toml"));
        assert!(
            set.transport.insecure_plaintext_wire,
            "the bare --insecure-plaintext-wire flag parses to true"
        );
        assert_eq!(set.transport.max_preauth_connections, 64);
        assert_eq!(set.transport.preauth_rate_per_ip, 5);
        assert_eq!(set.transport.auth_failure_lockout, 3);
        assert!(set.transport.has_auth_identity());
        assert_eq!(
            set.transport.reserved_tls_flag(),
            None,
            "no --tls-* material reached the parsed flags"
        );

        // `--tls-cert` / `--tls-key` / `--tls-client-ca`: REFUSED at parse on a NON-tls build (no TLS
        // stack, so a cert/CA cannot protect the wire and must not imply it); HONORED (parsed + stored)
        // behind `--features tls` (ADR-0004, #766 — server TLS and mTLS).
        for flag in ["--tls-cert", "--tls-key", "--tls-client-ca"] {
            let parsed = parse_serve_flags(&[
                "--data-dir".to_string(),
                "/tmp/x".to_string(),
                flag.to_string(),
                "/x.pem".to_string(),
            ]);
            #[cfg(not(feature = "tls"))]
            {
                let e = parsed.unwrap_err();
                assert_eq!(e.exit_code(), EXIT_USAGE);
                match e {
                    CliError::Usage(m) => assert!(m.contains(flag), "names the flag {flag}: {m}"),
                    other => panic!("expected Usage for {flag}, got {other:?}"),
                }
            }
            #[cfg(feature = "tls")]
            {
                let set = parsed
                    .expect("a --features tls build honors --tls-cert/--tls-key/--tls-client-ca");
                let stored = match flag {
                    "--tls-cert" => set.transport.tls_cert.as_deref(),
                    "--tls-key" => set.transport.tls_key.as_deref(),
                    _ => set.transport.tls_client_ca.as_deref(),
                };
                assert_eq!(
                    stored,
                    Some("/x.pem"),
                    "{flag} value is stored under --features tls"
                );
            }
        }

        // The DoS knobs and the opt-in take their safe defaults when absent.
        let def = parse_serve_flags(&["--data-dir".to_string(), "/tmp/x".to_string()]).unwrap();
        assert_eq!(
            def.transport.max_preauth_connections,
            DEFAULT_MAX_PREAUTH_CONNECTIONS
        );
        assert_eq!(
            def.transport.preauth_rate_per_ip,
            DEFAULT_PREAUTH_RATE_PER_IP
        );
        assert_eq!(
            def.transport.auth_failure_lockout,
            DEFAULT_AUTH_FAILURE_LOCKOUT
        );
        assert!(
            !def.transport.insecure_plaintext_wire,
            "the plaintext-wire opt-in defaults off"
        );
        assert!(!def.transport.has_auth_identity());
        assert_eq!(def.transport.reserved_tls_flag(), None);
    }

    // `#[cfg(unix)]`: the StrictModes secret-file check is inherently unix (POSIX mode bits + owner
    // uid), so `strict_mode_check_secret_file` is itself `#[cfg(unix)]` and the test uses
    // `std::os::unix::fs::PermissionsExt`/`from_mode`. Gated so the Windows build compiles (matching
    // the #683 `cfg(all(test, unix))` precedent for the other mode-bit tests in this module).
    #[cfg(unix)]
    #[test]
    fn a_group_or_world_readable_secret_file_is_refused_at_boot() {
        // The StrictModes check (#635): a 0o644 (group/world-readable) secret file fails closed.
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.toml");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "x = 1").unwrap();
        drop(f);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let e = strict_mode_check_secret_file(path.to_str().unwrap()).unwrap_err();
        match e {
            CliError::Usage(m) => {
                assert!(m.contains("group- or world-accessible"), "{m}");
                assert!(
                    m.contains("contents were not read"),
                    "never reads the file: {m}"
                );
            }
            other => panic!("expected Usage, got {other:?}"),
        }
        // The SAME file at 0o600 (owner-only) passes.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(strict_mode_check_secret_file(path.to_str().unwrap()).is_ok());
        // A missing file fails closed.
        assert!(strict_mode_check_secret_file("/no/such/secret/file").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn strict_mode_verdict_rejects_a_non_root_owned_file_even_when_the_broker_is_root() {
        // #881: a root broker (effective uid 0) must STILL reject a 0600 secret file owned by an
        // unprivileged local user — the wrong-owner check gates on the FILE owner, NOT on whether the
        // broker is root (the OLD code skipped the owner check entirely when our uid was 0). #886: the
        // identity compared is the EFFECTIVE uid. Tested on the pure verdict so arbitrary uids are
        // exercisable without needing to own a temp file as another user.
        const MALLORY: u32 = 1000;
        const ROOT: u32 = 0;

        // A root broker pointed at mallory's 0600 file fails closed (the #881 regression).
        let e = strict_mode_secret_file_verdict("/x", 0o600, MALLORY, ROOT).unwrap_err();
        assert_eq!(e.0, SECRET_REFUSAL_WRONG_OWNER);
        match e.1 {
            CliError::Usage(m) => {
                assert!(m.contains("owned by uid 1000"), "{m}");
                assert!(m.contains("effective uid 0 or root"), "{m}");
                assert!(m.contains("contents were not read"), "{m}");
            }
            other => panic!("expected Usage, got {other:?}"),
        }

        // A root-OWNED (uid 0) 0600 file is trusted by any broker (root could rewrite it anyway).
        assert!(strict_mode_secret_file_verdict("/x", 0o600, ROOT, ROOT).is_ok());
        assert!(strict_mode_secret_file_verdict("/x", 0o600, ROOT, MALLORY).is_ok());
        // A file owned by the broker's effective uid is trusted.
        assert!(strict_mode_secret_file_verdict("/x", 0o600, MALLORY, MALLORY).is_ok());

        // The ordinary (#635) non-root case: a non-root broker rejects a THIRD party's 0600 file.
        assert_eq!(
            strict_mode_secret_file_verdict("/x", 0o600, MALLORY, 2000)
                .unwrap_err()
                .0,
            SECRET_REFUSAL_WRONG_OWNER
        );

        // The mode check still fires regardless of owner: a group/world bit is fatal even self-owned.
        assert_eq!(
            strict_mode_secret_file_verdict("/x", 0o640, MALLORY, MALLORY)
                .unwrap_err()
                .0,
            SECRET_REFUSAL_GROUP_WORLD
        );
        assert_eq!(
            strict_mode_secret_file_verdict("/x", 0o604, ROOT, ROOT)
                .unwrap_err()
                .0,
            SECRET_REFUSAL_GROUP_WORLD
        );
        // Mode-vs-owner precedence: when BOTH would fail, the mode (group/world) check wins.
        assert_eq!(
            strict_mode_secret_file_verdict("/x", 0o640, MALLORY, ROOT)
                .unwrap_err()
                .0,
            SECRET_REFUSAL_GROUP_WORLD
        );
    }

    // `#[cfg(unix)]`: calls `load_auth_config` (itself `#[cfg(unix)]` — it StrictModes-checks the
    // secret file via POSIX mode bits) and uses `std::os::unix::fs::PermissionsExt`/`from_mode` to
    // stage the 0o600 file. Gated so the Windows build compiles (the #683 `cfg(unix)` precedent).
    #[cfg(unix)]
    #[test]
    fn load_auth_config_parses_a_three_mechanism_identity_table() {
        use ironbus_server::auth::Scope;
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auth.toml");
        // A SHA-256 hex digest for a token (the broker stores only the digest).
        let token_hex = {
            use sha2::{Digest, Sha256};
            use std::fmt::Write as _;
            let d = Sha256::digest(b"a-token");
            let mut s = String::new();
            for b in d {
                let _ = write!(s, "{b:02x}");
            }
            s
        };
        // A valid Argon2id PHC string for a password.
        let phc = {
            use argon2::password_hash::{PasswordHasher, SaltString};
            use argon2::Argon2;
            let salt = SaltString::encode_b64(b"a-fixed-test-salt").unwrap();
            Argon2::default()
                .hash_password(b"pw", &salt)
                .unwrap()
                .to_string()
        };
        let mut f = std::fs::File::create(&path).unwrap();
        write!(
            f,
            "[[identity]]\nname = \"producer\"\nscopes = [\"publish\"]\ntoken_hashes = [\"{token_hex}\"]\n\n\
             [[identity]]\nname = \"alice\"\nscopes = [\"subscribe\", \"admin\"]\nusername = \"alice\"\n\
             password_hashes = [\"{phc}\"]\n\n\
             [[identity]]\nname = \"fleet\"\nscopes = [\"publish\", \"subscribe\"]\n\
             mtls_san = [\"spiffe://x/fleet\"]\n",
        )
        .unwrap();
        drop(f);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let transport = ts(None, None, None, Some(path.to_str().unwrap()), false);
        let cfg = load_auth_config(&transport, None)
            .unwrap()
            .expect("an auth config")
            .config;
        assert!(cfg.has_any_identity());
        // Verify each mechanism authenticates with the right pinned scopes.
        let (id, _) = cfg
            .authenticate(
                &ironbus_proto::message::AuthCredential {
                    mechanism: ironbus_proto::message::AuthMechanism::Bearer,
                    material: b"a-token".to_vec(),
                },
                None,
            )
            .unwrap();
        assert!(id.scopes.has(Scope::Publish) && !id.scopes.has(Scope::Admin));
        let (id2, _) = cfg
            .authenticate(
                &ironbus_proto::message::AuthCredential {
                    mechanism: ironbus_proto::message::AuthMechanism::Password,
                    material: ironbus_proto::message::pack_password_material(b"alice", b"pw")
                        .unwrap(),
                },
                None,
            )
            .unwrap();
        assert!(id2.scopes.has(Scope::Subscribe) && id2.scopes.has(Scope::Admin));
    }

    #[test]
    fn serve_parses_the_health_liveness_window_and_allow_public_flags() {
        // The #95 knobs: the liveness window (ms) and the bare allow-public ack flag parse into the
        // ServeConfig with the documented defaults absent the flags.
        let def = parse_serve_flags(&["--data-dir".to_string(), "/tmp/x".to_string()]).unwrap();
        assert_eq!(
            def.config.health_liveness_window_ms, DEFAULT_HEALTH_LIVENESS_WINDOW_MS,
            "the liveness window defaults to 10 s"
        );
        assert!(
            !def.config.health_allow_public,
            "the public-bind ack is off by default (fail-closed)"
        );
        let set = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/x".to_string(),
            "--health-liveness-window-ms".to_string(),
            "0".to_string(),
            "--health-allow-public".to_string(),
            "--max-in-flight".to_string(),
            "8".to_string(),
        ])
        .unwrap();
        assert_eq!(
            set.config.health_liveness_window_ms, 0,
            "0 disables the watchdog"
        );
        assert!(
            set.config.health_allow_public,
            "the bare ack flag sets true"
        );
        assert_eq!(
            set.config.max_in_flight, 8,
            "the trailing flag still parses"
        );
    }

    #[test]
    fn serve_parses_the_actor_watchdog_bound_flag() {
        // #862: the append-actor wedge-watchdog bound (ms) parses into the ServeConfig with the 30 s
        // default absent the flag; an explicit value (incl. 0 = disabled) wins.
        let def = parse_serve_flags(&["--data-dir".to_string(), "/tmp/x".to_string()]).unwrap();
        assert_eq!(
            def.config.actor_watchdog_bound_ms, DEFAULT_ACTOR_WATCHDOG_BOUND_MS,
            "the actor-watchdog bound defaults to 30 s"
        );
        let set = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/x".to_string(),
            "--actor-watchdog-bound-ms".to_string(),
            "0".to_string(),
        ])
        .unwrap();
        assert_eq!(
            set.config.actor_watchdog_bound_ms, 0,
            "0 disables the actor-wedge watchdog"
        );
    }

    #[test]
    fn serve_rejects_a_non_numeric_health_liveness_window() {
        // A bad --health-liveness-window-ms value is a usage error naming the flag, like every other
        // numeric serve flag (it never silently falls back to a default).
        let e = parse_serve_flags(&[
            "--data-dir".to_string(),
            "/tmp/x".to_string(),
            "--health-liveness-window-ms".to_string(),
            "soon".to_string(),
        ])
        .unwrap_err();
        match e {
            CliError::Usage(m) => assert!(m.contains("--health-liveness-window-ms"), "{m}"),
            other => panic!("expected a usage error, got {other:?}"),
        }
    }

    // The guard runs inside the Unix `cmd_serve` (the non-Unix `cmd_serve` is a stub that errors
    // before it), so this end-to-end refusal test is Unix-only, like the other `serve` runtime tests.
    #[cfg(unix)]
    #[test]
    fn serve_refuses_a_non_loopback_health_addr_without_the_ack() {
        // END TO END through `run`: a non-loopback --health-addr with no acknowledgement fails to
        // start with a usage error (exit 1) and binds nothing. The data dir is never served.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-health-public-never-served".to_string(),
                "--health-addr".to_string(),
                "0.0.0.0:9099".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE, "the refusal is exit 1");
        match e {
            CliError::Usage(m) => {
                assert!(
                    m.contains("0.0.0.0:9099"),
                    "names the offending address: {m}"
                );
                assert!(
                    m.contains("--health-allow-public"),
                    "names the ack flag: {m}"
                );
            }
            other => panic!("expected a fail-closed usage error, got {other:?}"),
        }
    }

    #[test]
    fn serve_accepts_a_zero_consumer_credit_bytes_meaning_unlimited() {
        // `0` = unlimited (the byte budget is off), matching the `0` = off convention of the other
        // byte bounds. Unlike --consumer-credit (where 0 is a usage error), a 0 byte budget is a
        // valid, meaningful value (only the message credit binds), so it must parse and validate.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-ccb0-never-served".to_string(),
                "--consumer-credit-bytes".to_string(),
                "0".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "an explicit --consumer-credit-bytes 0 (unlimited) parses and validates: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-ccb0-never-served");
    }

    #[test]
    fn serve_rejects_a_non_numeric_consumer_credit_bytes() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--consumer-credit-bytes".to_string(),
                "lots".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--consumer-credit-bytes"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_accepts_repeated_key_shared_group_flags() {
        // The repeatable --key-shared-group flag (#64) parses and validates; the only failure is
        // the unrelated bind on an unreachable addr, proving the flag was accepted.
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-ksg-never-served".to_string(),
                "--key-shared-group".to_string(),
                "orders".to_string(),
                "--key-shared-group".to_string(),
                "events".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_ne!(
            e.exit_code(),
            EXIT_USAGE,
            "repeated --key-shared-group flags parse and validate: {e}"
        );
        let _ = std::fs::remove_dir_all("/tmp/ironbus-cli-ksg-never-served");
    }

    #[test]
    fn serve_rejects_a_key_shared_group_without_a_value() {
        let mut buf = Vec::new();
        let e = run(
            &["serve".to_string(), "--key-shared-group".to_string()],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--key-shared-group"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_tiny_max_segment_bytes() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-msb-never-created".to_string(),
                "--max-segment-bytes".to_string(),
                "100".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("at least"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_non_numeric_visibility_timeout() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--visibility-timeout-ms".to_string(),
                "soon".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("--visibility-timeout-ms"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn serve_rejects_a_zero_visibility_timeout() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "serve".to_string(),
                "--data-dir".to_string(),
                "/tmp/ironbus-cli-vt0-never-created".to_string(),
                "--visibility-timeout-ms".to_string(),
                "0".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(m.contains("at least 1"), "{m}"),
            other => panic!("expected Usage, got {other:?}"),
        }
    }

    #[test]
    fn an_unreachable_broker_maps_to_exit_five() {
        // Port 1 on loopback refuses immediately, so this does not hang on the connect timeout.
        let mut buf = Vec::new();
        let e = run(
            &[
                "sub".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_UNREACHABLE, "{e}");
        assert!(matches!(e, CliError::Unreachable(_)));
    }

    #[test]
    fn sub_rejects_two_dispositions() {
        let mut buf = Vec::new();
        let e = run(
            &["sub".to_string(), "--ack".to_string(), "--nack".to_string()],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        assert!(matches!(e, CliError::Usage(_)));
    }

    #[test]
    fn delay_ms_requires_nack() {
        let mut buf = Vec::new();
        let e = run(
            &[
                "sub".to_string(),
                "--ack".to_string(),
                "--delay-ms".to_string(),
                "5".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        assert!(matches!(e, CliError::Usage(m) if m.contains("--delay-ms")));
    }

    #[test]
    fn nack_delay_is_order_independent() {
        // `--delay-ms` before `--nack` must be accepted (the validation runs after the parse
        // loop). With no broker it then fails to connect (exit 5), proving the flags parsed
        // rather than tripping a usage error (exit 1).
        let mut buf = Vec::new();
        let e = run(
            &[
                "sub".to_string(),
                "--addr".to_string(),
                "127.0.0.1:1".to_string(),
                "--delay-ms".to_string(),
                "7".to_string(),
                "--nack".to_string(),
            ],
            &mut buf,
        )
        .unwrap_err();
        assert_eq!(
            e.exit_code(),
            EXIT_UNREACHABLE,
            "parsed then failed to connect: {e}"
        );
    }

    #[test]
    fn sub_nack_requeues_and_sub_term_drops() {
        let (addr, shutdown, handle) = start_inmem_server();
        let a = addr.to_string();

        // Nack: the message is requeued and redelivers on the next fetch (the default 30s
        // visibility means the redelivery is the nack's doing, not a timeout).
        cmd_pub(
            &a,
            &LoginFlags::default(),
            b"",
            b"",
            b"retry",
            &mut Vec::new(),
        )
        .unwrap();
        let mut nout = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Nack { delay_ms: None },
            &mut nout,
        )
        .unwrap();
        assert!(String::from_utf8(nout).unwrap().contains("nack requeued"));
        let mut aout = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Ack,
            &mut aout,
        )
        .unwrap();
        let atext = String::from_utf8(aout).unwrap();
        assert!(atext.contains("payload=retry"), "redelivered: {atext}");
        assert!(atext.contains("ack committed"), "acked: {atext}");

        // Term: the message is dropped (committed past) and a re-fetch is empty.
        cmd_pub(
            &a,
            &LoginFlags::default(),
            b"",
            b"",
            b"drop",
            &mut Vec::new(),
        )
        .unwrap();
        let mut tout = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Term,
            &mut tout,
        )
        .unwrap();
        assert!(String::from_utf8(tout).unwrap().contains("term dropped"));
        let mut eout = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Peek,
            &mut eout,
        )
        .unwrap();
        assert_eq!(String::from_utf8(eout).unwrap(), "fetched 0 message(s)\n");

        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
    }

    #[test]
    fn a_poison_message_is_dead_lettered_after_exceeding_max_deliver() {
        // The golden-path poison case end to end over the wire: a short visibility timeout
        // (so the redelivery is fast) and max_deliver = 1. The first peek leases the message
        // (delivery 1); after the timeout the next fetch is delivery 2, which exceeds the cap,
        // so the engine dead-letters it (parked, not redelivered) and records the drop with
        // its offset. This is platform-agnostic (in-memory fs) but uses the real clock for the
        // visibility timeout, with a 10x sleep margin so it is not flaky.
        let engine = Engine::open(
            InMemoryFs::new(),
            SystemClock::new(),
            EngineConfig {
                min_splice_bytes: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                consume_longpoll_ms: 0,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig::from_millis(50, 300_000),
                delivery: DeliveryConfig::new(1, false, Vec::new()).unwrap(),
                max_in_flight: 16,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: DEFAULT_MAX_GROUPS,
                max_streams: DEFAULT_MAX_STREAMS,
                max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
                max_metric_streams: ironbus_server::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: 0,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: ironbus_server::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert in this test EngineConfig.
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap();
        let (addr, shutdown, handle, actor) = serve_engine(engine, 16);
        let a = addr.to_string();

        cmd_pub(
            &a,
            &LoginFlags::default(),
            b"",
            b"",
            b"poison",
            &mut Vec::new(),
        )
        .unwrap();

        // Delivery 1: peeked (leased), not acked.
        let mut first = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Peek,
            &mut first,
        )
        .unwrap();
        assert!(
            String::from_utf8(first).unwrap().contains("payload=poison"),
            "the first delivery is served"
        );

        // Past the visibility timeout, delivery 2 exceeds max_deliver = 1: dead-lettered, so
        // the re-fetch is empty.
        std::thread::sleep(std::time::Duration::from_millis(500));
        let mut second = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Peek,
            &mut second,
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(second).unwrap(),
            "dead-letter offset=0 reason=max-deliver\nfetched 0 message(s)\n",
            "the consumer is told the poison message was dead-lettered via the in-band advisory \
             (#63); it is not redelivered"
        );

        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
        // The engine recorded the drop and its offset (the resilience signal). Recover it from the
        // actor after the clean stop and inspect it directly.
        let g = recover_engine(actor);
        assert_eq!(g.counters().dead_lettered, 1, "exactly one dead-letter");
        assert!(
            g.last_dead_lettered_offset().is_some_and(|o| o.get() == 0),
            "the dead-lettered offset is reported"
        );
    }

    #[test]
    fn the_in_flight_window_bounds_each_delivery_batch() {
        // Backpressure / no unbounded in-flight (#133 overload): with max_in_flight = 2, each
        // fetch delivers at most 2 messages even with a credit of 10 and 4 produced. The
        // window, not the credit, is the cap; acks free slots for the next batch.
        let engine = Engine::open(
            InMemoryFs::new(),
            SystemClock::new(),
            EngineConfig {
                min_splice_bytes: 0,
                storage_mode: ironbus_storage::shared_wal::StorageMode::PerStreamLogs,
                consume_longpoll_ms: 0,
                compression: ironbus_core::compress::Codec::None,
                log: LogConfig::default(),
                lease: LeaseConfig::from_millis(30_000, 300_000),
                delivery: DeliveryConfig::new(5, false, Vec::new()).unwrap(),
                max_in_flight: 2,
                consumer_credit: 64,
                consumer_credit_bytes: 0,
                checkpoint_interval: 1024,
                max_acked_ahead_runs: 1024,
                max_retained_bytes: 0,
                max_age_ms: 0,
                max_messages: 0,
                max_groups: DEFAULT_MAX_GROUPS,
                max_streams: DEFAULT_MAX_STREAMS,
                max_open_streams: DEFAULT_MAX_OPEN_STREAMS,
                max_metric_streams: ironbus_server::engine::DEFAULT_MAX_METRIC_STREAMS,
                group_idle_evict_ms: 0,
                ram_ceiling_bytes: 0,
                disk_full_policy: DiskFullPolicy::DropNew,
                dedup: ironbus_core::dedup::DedupConfig::default(),
                durability_level: ironbus_server::engine::DurabilityLevel::Sync,
                flush_interval_ms: 0,
                flush_max_bytes: 0,
                // Backpressure controls (#68, #69) default to inert in this test EngineConfig.
                codel_target_ms: 0,
                codel_interval_ms: 0,
                retry_budget_ratio_per_million: 0,
                retry_budget_window_ms: 0,
                fire_and_forget_msg_rate: 0,
                fire_and_forget_byte_rate: 0,
                fire_and_forget_refill_ms: 0,
                egress_limit: 0,
                wal_fsync_headroom_bytes: 0,
                sync_max_dirty_bytes: 0,
                // V2-M4 routing richness defaults to inert here (#549/#551): no message TTL, no
                // dead-letter exchange (the existing fixed-DLQ behavior) — back-compat byte-identical.
                default_message_ttl_ms: 0,
                max_delay_ms: 0,
                dead_letter_exchange: None,
                dead_letter_expired: false,
            },
        )
        .unwrap();
        let (addr, shutdown, handle, _actor) = serve_engine(engine, 16);
        let a = addr.to_string();

        for (i, payload) in [&b"a"[..], b"b", b"c", b"d"].into_iter().enumerate() {
            let mut out = Vec::new();
            cmd_pub(&a, &LoginFlags::default(), b"", b"", payload, &mut out).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), format!("{i}\n"));
        }

        // Observe the per-batch window at the Flow layer: `cmd_sub --ack` deliberately drains
        // across batches up to `--max` (#65 SHOULD-FIX), so a single CLI call no longer exposes one
        // window-bounded batch. Drive the protocol directly to assert each fetch is capped at the
        // in-flight window of 2, not the credit of 10.
        let mut client = Client::connect(&a).unwrap();

        // First fetch: capped at the window of 2 despite a credit of 10 and 4 available.
        let batch1 = client.fetch(10).unwrap();
        assert_eq!(
            batch1.messages.len(),
            2,
            "the in-flight window caps the batch at 2, not the credit of 10"
        );
        assert_eq!(batch1.messages[0].payload.as_slice(), b"a");
        assert_eq!(batch1.messages[1].payload.as_slice(), b"b");
        for m in &batch1.messages {
            assert!(client.ack(m.offset, m.generation).unwrap(), "ack committed");
        }

        // The acks freed the window; the next fetch delivers the next two.
        let batch2 = client.fetch(10).unwrap();
        assert_eq!(
            batch2.messages.len(),
            2,
            "the next batch is also capped at 2"
        );
        assert_eq!(batch2.messages[0].payload.as_slice(), b"c");
        assert_eq!(batch2.messages[1].payload.as_slice(), b"d");
        for m in &batch2.messages {
            assert!(client.ack(m.offset, m.generation).unwrap(), "ack committed");
        }

        // All four committed: the stream is drained.
        let batch3 = client.fetch(10).unwrap();
        assert!(batch3.messages.is_empty(), "the stream is drained");

        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn serve_on_disk_round_trips_and_survives_a_restart() {
        // Exercise the CLI-specific disk wiring (create dir, StdFs, Engine::open), a full
        // publish/fetch/ack round-trip over a real directory, and durability across a restart.
        let dir = std::env::temp_dir().join(format!("ironbus-cli-it-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        let engine = open_disk_engine(&dir, &test_serve_config(64, 1), &[], &[]).unwrap();
        let (addr, shutdown, handle, actor) = serve_engine(engine, 16);

        let a = addr.to_string();
        let mut published = Vec::new();
        cmd_pub(
            &a,
            &LoginFlags::default(),
            b"k",
            b"",
            b"on-disk",
            &mut published,
        )
        .unwrap();
        assert_eq!(String::from_utf8(published).unwrap(), "0\n");

        let mut consumed = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Ack,
            &mut consumed,
        )
        .unwrap();
        let text = String::from_utf8(consumed).unwrap();
        assert!(text.contains("payload=on-disk"), "missing payload: {text}");
        assert!(text.contains("ack committed"), "missing ack: {text}");

        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
        // Recover and DROP the engine before reopening the same dir, so the actor has drained every
        // queued checkpoint (the ack at checkpoint_interval = 1 and the close-path flush) and the
        // StdFs file handles are released. This makes the restart deterministic.
        drop(recover_engine(actor));

        // Restart: reopen the SAME data dir. With checkpoint_interval = 1, the server persisted the
        // committed cursor when it acked offset 0, so a clean restart RESUMES past the acked message
        // (it does not redeliver), and the durable log continues at offset 1 rather than overwriting
        // offset 0.
        let reopened = open_disk_engine(&dir, &test_serve_config(64, 1), &[], &[]).unwrap();
        let (addr2, shutdown2, handle2, actor2) = serve_engine(reopened, 16);
        let a2 = addr2.to_string();

        let mut after_restart = Vec::new();
        cmd_sub(
            &a2,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Peek,
            &mut after_restart,
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(after_restart).unwrap(),
            "fetched 0 message(s)\n",
            "acked message redelivered after restart: cursor was not checkpointed"
        );

        let mut next = Vec::new();
        cmd_pub(
            &a2,
            &LoginFlags::default(),
            b"k",
            b"",
            b"after-restart",
            &mut next,
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(next).unwrap(),
            "1\n",
            "log did not persist offset 0 across restart"
        );

        shutdown2.store(true, Ordering::Release);
        handle2.join().unwrap();
        drop(recover_engine(actor2));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[test]
    fn a_restart_redelivers_only_the_uncommitted_tail() {
        // Durability across a restart with a PARTIAL ack: produce three messages, ack only the
        // first, then restart on the same data dir. The acked message stays committed (never
        // redelivers), and the uncommitted tail (offsets 1 and 2) redelivers. The core
        // no-acked-write-lost / uncommitted-tail-redelivers invariant, end to end over the wire.
        let dir = std::env::temp_dir().join(format!("ironbus-cli-restart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);

        let engine = open_disk_engine(&dir, &test_serve_config(64, 1), &[], &[]).unwrap();
        let (addr, shutdown, handle, actor) = serve_engine(engine, 16);
        let a = addr.to_string();
        for (i, payload) in [&b"m0"[..], b"m1", b"m2"].into_iter().enumerate() {
            let mut out = Vec::new();
            cmd_pub(&a, &LoginFlags::default(), b"", b"", payload, &mut out).unwrap();
            assert_eq!(String::from_utf8(out).unwrap(), format!("{i}\n"));
        }
        // A credit of 1 leases and acks exactly the first message (offset 0); the cursor is
        // checkpointed (checkpoint_interval = 1, plus the clean disconnect).
        let mut acked = Vec::new();
        cmd_sub(
            &a,
            &LoginFlags::default(),
            "",
            1,
            Disposition::Ack,
            &mut acked,
        )
        .unwrap();
        let acked = String::from_utf8(acked).unwrap();
        assert!(
            acked.contains("payload=m0"),
            "acked the first message: {acked}"
        );
        assert!(acked.contains("ack committed"), "committed: {acked}");
        shutdown.store(true, Ordering::Release);
        handle.join().unwrap();
        // Drain the actor and release the StdFs handles before reopening the same dir.
        drop(recover_engine(actor));

        // Restart on the same dir: only the uncommitted tail (offsets 1 and 2) redelivers.
        let reopened = open_disk_engine(&dir, &test_serve_config(64, 1), &[], &[]).unwrap();
        let (addr2, shutdown2, handle2, actor2) = serve_engine(reopened, 16);
        let a2 = addr2.to_string();
        let mut tail = Vec::new();
        cmd_sub(
            &a2,
            &LoginFlags::default(),
            "",
            10,
            Disposition::Peek,
            &mut tail,
        )
        .unwrap();
        let tail = String::from_utf8(tail).unwrap();
        assert!(
            tail.contains("fetched 2 message(s)"),
            "the two uncommitted messages redeliver: {tail}"
        );
        assert!(
            tail.contains("payload=m1") && tail.contains("payload=m2"),
            "the tail content redelivers: {tail}"
        );
        assert!(
            !tail.contains("payload=m0"),
            "the acked message must not redeliver after a restart: {tail}"
        );

        shutdown2.store(true, Ordering::Release);
        handle2.join().unwrap();
        drop(recover_engine(actor2));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mirror_and_source_flags_parse_into_a_geo_config() {
        let parsed = parse_serve_flags(&serve_args(&[
            "--mirror",
            "mirror-orders=10.0.0.1:7500/orders",
            "--source",
            "events=10.0.0.2:7500/a,10.0.0.3:7500/b",
        ]))
        .unwrap();
        assert_eq!(parsed.geo.streams.len(), 2);
        // The mirror is read-only with exactly one origin; the source fans in two origins.
        assert_eq!(
            parsed.geo.read_only_streams(),
            vec!["mirror-orders".to_string()]
        );
        match &parsed.geo.streams[0].mode {
            GeoMode::Mirror(o) => {
                assert_eq!(o.addr, "10.0.0.1:7500");
                assert_eq!(o.stream, "orders");
            }
            GeoMode::Source(_) => panic!("expected a mirror, got a source"),
        }
        match &parsed.geo.streams[1].mode {
            GeoMode::Source(os) => {
                assert_eq!(os.len(), 2);
                assert_eq!(os[0].addr, "10.0.0.2:7500");
                assert_eq!(os[1].stream, "b");
            }
            GeoMode::Mirror(_) => panic!("expected a source, got a mirror"),
        }
    }

    #[test]
    fn no_geo_flags_is_the_empty_non_geo_default() {
        let parsed = parse_serve_flags(&serve_args(&[])).unwrap();
        assert!(parsed.geo.is_empty(), "no --mirror/--source = no geo plane");
    }

    #[test]
    fn a_malformed_mirror_spec_is_a_typed_usage_error() {
        // Missing `=`.
        assert!(matches!(
            parse_serve_flags(&serve_args(&["--mirror", "no-equals-sign"])),
            Err(CliError::Usage(_))
        ));
        // A mirror with two origins is rejected (use --source for fan-in).
        assert!(matches!(
            parse_serve_flags(&serve_args(&["--mirror", "m=a:1/s1,b:2/s2"])),
            Err(CliError::Usage(_))
        ));
        // Origin missing its `/stream`.
        assert!(matches!(
            parse_serve_flags(&serve_args(&["--mirror", "m=10.0.0.1:7500"])),
            Err(CliError::Usage(_))
        ));
        // Duplicate local stream across a mirror and a source.
        assert!(matches!(
            parse_serve_flags(&serve_args(&[
                "--mirror",
                "dup=a:1/s",
                "--source",
                "dup=b:2/t",
            ])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn geo_flags_under_storage_memory_are_rejected() {
        let parsed = parse_serve_flags(&serve_args(&[
            "--storage",
            "memory",
            "--ephemeral-loss-ack",
            "--max-total-bytes",
            "1048576",
            "--mirror",
            "m=10.0.0.1:7500/orders",
        ]))
        .unwrap();
        assert!(!parsed.geo.is_empty(), "the flags parse into a geo config");
        let mut buf = Vec::new();
        let e = finish_serve(&parsed, &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(
                m.contains("--storage disk") && m.contains("durable"),
                "the rejection must explain the durable-disk requirement: {m}"
            ),
            other => panic!("expected a Usage error, got {other:?}"),
        }
    }

    /// FAIL-CLOSED (#738): `--leaf-hub-serve` under `--storage memory` is rejected (a leaf hub keeps a
    /// durable on-disk receive log — fsync-before-ack — so a leaf resumes across a hub restart).
    #[test]
    fn leaf_hub_serve_under_storage_memory_is_rejected() {
        let parsed = parse_serve_flags(&serve_args(&[
            "--storage",
            "memory",
            "--ephemeral-loss-ack",
            "--max-total-bytes",
            "1048576",
            "--leaf-hub-serve",
            "hub-inbox",
        ]))
        .unwrap();
        assert_eq!(parsed.leaf_hub_serve.as_deref(), Some("hub-inbox"));
        let mut buf = Vec::new();
        let e = finish_serve(&parsed, &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(
                m.contains("--leaf-hub-serve") && m.contains("--storage disk"),
                "the rejection must name the flag + the durable-disk requirement: {m}"
            ),
            other => panic!("expected a Usage error, got {other:?}"),
        }
    }

    #[test]
    fn leaf_flags_parse_into_a_leaf_config() {
        // `--leaf-hub` + per-stream `--leaf-mirror` / `--leaf-forward` make this node an edge leaf.
        let parsed = parse_serve_flags(&serve_args(&[
            "--leaf-hub",
            "10.0.0.1:7500",
            "--leaf-mirror",
            "edge-orders=orders",
            "--leaf-forward",
            "edge-events=events",
        ]))
        .unwrap();
        assert!(
            !parsed.leaf.is_empty(),
            "the flags parse into a leaf config"
        );
        assert_eq!(parsed.leaf.hub_addr, "10.0.0.1:7500");
        assert_eq!(parsed.leaf.bridges.len(), 2);
        // The mirror local is read-only; the forward local is the leaf's own produced stream (NOT
        // read-only).
        assert_eq!(
            parsed.leaf.read_only_streams(),
            vec!["edge-orders".to_string()]
        );
        // The read-side bridge surfaces as a geo Mirror of the hub stream over the hub address.
        let modes = parsed.leaf.mirror_geo_modes();
        assert_eq!(modes.len(), 1);
        assert_eq!(modes[0].0, "edge-orders");
        match &modes[0].1 {
            GeoMode::Mirror(o) => {
                assert_eq!(o.addr, "10.0.0.1:7500");
                assert_eq!(o.stream, "orders");
            }
            GeoMode::Source(_) => panic!("a leaf mirror is a geo Mirror"),
        }
    }

    #[test]
    fn no_leaf_flags_is_the_empty_non_leaf_default() {
        let parsed = parse_serve_flags(&serve_args(&[])).unwrap();
        assert!(parsed.leaf.is_empty(), "no --leaf-hub = no leaf plane");
    }

    #[test]
    fn a_leaf_bridge_without_a_hub_is_a_typed_usage_error() {
        assert!(matches!(
            parse_serve_flags(&serve_args(&["--leaf-mirror", "m=orders"])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn a_leaf_local_as_both_mirror_and_forward_is_rejected_no_loop() {
        // THE LOOP-SAFETY GUARD at the CLI: the same local stream as both a mirror local and a forward
        // local would echo a record across the link. Rejected fail-closed.
        assert!(matches!(
            parse_serve_flags(&serve_args(&[
                "--leaf-hub",
                "10.0.0.1:7500",
                "--leaf-mirror",
                "shared=orders",
                "--leaf-forward",
                "shared=events",
            ])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn a_leaf_hub_can_be_a_domain_reference() {
        // A `@<domain>` hub resolves through the SAME `--cluster-link` table the geo plane uses.
        let parsed = parse_serve_flags(&serve_args(&[
            "--cluster-link",
            "hub-east=10.9.9.9:7500",
            "--leaf-hub",
            "@hub-east",
            "--leaf-mirror",
            "edge-orders=orders",
        ]))
        .unwrap();
        assert_eq!(parsed.leaf.hub_addr, "10.9.9.9:7500");
    }

    #[test]
    fn a_leaf_hub_with_an_unconfigured_domain_is_a_typed_usage_error() {
        // No `--cluster-link` for `@nope`: fail-closed (no auto-discovery).
        assert!(matches!(
            parse_serve_flags(&serve_args(&[
                "--leaf-hub",
                "@nope",
                "--leaf-mirror",
                "m=orders",
            ])),
            Err(CliError::Usage(_))
        ));
    }

    // ---- #738: `--leaf-hub-serve` (the leaf-hub serve enablement) ----

    /// `--leaf-hub-serve <receive-stream>` parses into the leaf-hub receive-stream name.
    #[test]
    fn leaf_hub_serve_flag_parses_into_the_receive_stream() {
        let parsed = parse_serve_flags(&serve_args(&[
            "--data-dir",
            "/tmp/x",
            "--leaf-hub-serve",
            "hub-inbox",
        ]))
        .unwrap();
        assert_eq!(parsed.leaf_hub_serve.as_deref(), Some("hub-inbox"));
    }

    /// No `--leaf-hub-serve` = `None` (the default: NO leaf-hub listener). The byte-identical-off-flag
    /// guarantee for #738.
    #[test]
    fn no_leaf_hub_serve_is_none() {
        let parsed = parse_serve_flags(&serve_args(&[])).unwrap();
        assert!(
            parsed.leaf_hub_serve.is_none(),
            "no --leaf-hub-serve = no leaf-hub listener"
        );
    }

    /// FAIL-CLOSED: an empty or over-long `--leaf-hub-serve` receive-stream name is a typed usage error.
    #[test]
    fn a_malformed_leaf_hub_serve_is_a_usage_error() {
        // an empty stream name (the default stream cannot be a hub receive stream)
        let e = parse_serve_flags(&serve_args(&[
            "--data-dir",
            "/tmp/x",
            "--leaf-hub-serve",
            "",
        ]))
        .unwrap_err();
        assert!(
            matches!(&e, CliError::Usage(m) if m.contains("empty")),
            "an empty receive-stream name must be a usage error, got {e:?}"
        );
        // an over-long stream name (past MAX_ORIGIN_STREAM_LEN)
        let long = "x".repeat(ironbus_server::cluster::MAX_ORIGIN_STREAM_LEN + 1);
        let e = parse_serve_flags(&serve_args(&[
            "--data-dir",
            "/tmp/x",
            "--leaf-hub-serve",
            &long,
        ]))
        .unwrap_err();
        assert!(
            matches!(&e, CliError::Usage(m) if m.contains("cap")),
            "an over-long receive-stream name must be a usage error, got {e:?}"
        );
    }

    #[test]
    fn federation_flags_parse_into_a_symmetric_config() {
        // `west` is this cluster; it peers `east`. `orders` originates in `west` (SERVED to peers);
        // `east-events` mirrors `east`'s `events` (read-only). The symmetric supercluster shape.
        let parsed = parse_serve_flags(&serve_args(&[
            "--gateway-domain",
            "west",
            "--gateway",
            "east=10.0.0.2:7600",
            "--federate",
            "orders=@west/orders",
            "--federate",
            "east-events=@east/events",
        ]))
        .unwrap();
        assert!(!parsed.federation.is_empty());
        // Only the peer-origin mirror is read-only; the self-origin served stream is locally produced.
        assert_eq!(
            parsed.federation.read_only_streams(),
            vec!["east-events".to_string()]
        );
        // SERVED = only the self-originated `orders` (the no-loop core: never the peer mirror).
        let served = parsed.federation.served_streams();
        assert_eq!(served.len(), 1);
        assert_eq!(served[0].local_stream, "orders");
        // MIRRORED = only the peer-originated `east-events`, over east's gateway.
        let mirrored = parsed.federation.mirrored_streams();
        assert_eq!(mirrored.len(), 1);
        assert_eq!(mirrored[0].origin.addr, "10.0.0.2:7600");
        assert_eq!(mirrored[0].origin.stream, "events");
    }

    #[test]
    fn no_federation_flags_is_the_empty_non_federated_default() {
        let parsed = parse_serve_flags(&serve_args(&[])).unwrap();
        assert!(
            parsed.federation.is_empty(),
            "no --gateway-domain = no federation plane"
        );
    }

    #[test]
    fn the_federation_own_domain_falls_back_to_cluster_domain() {
        // With only `--cluster-domain` set (no explicit `--gateway-domain`), the federation own-domain
        // reuses it, so the geo-namespace and federation identities are one.
        let parsed = parse_serve_flags(&serve_args(&[
            "--cluster-domain",
            "west",
            "--gateway",
            "east=e:1",
            "--federate",
            "orders=@west/orders",
        ]))
        .unwrap();
        assert_eq!(
            parsed.federation.served_streams().len(),
            1,
            "orders is served by west"
        );
    }

    #[test]
    fn a_federate_without_a_gateway_domain_is_a_typed_usage_error() {
        assert!(matches!(
            parse_serve_flags(&serve_args(&["--federate", "orders=@west/orders"])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn a_peer_origin_federated_stream_with_no_gateway_is_rejected_no_leakage() {
        // `south` originates a federated stream but is NOT in the peer table -> fail-closed (no
        // auto-discovery, the namespace no-leakage rule).
        assert!(matches!(
            parse_serve_flags(&serve_args(&[
                "--gateway-domain",
                "west",
                "--federate",
                "south-s=@south/s",
            ])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn a_gateway_peer_naming_this_clusters_own_domain_is_rejected() {
        // A cluster does not federate with itself.
        assert!(matches!(
            parse_serve_flags(&serve_args(&[
                "--gateway-domain",
                "west",
                "--gateway",
                "west=self:1",
            ])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn two_federated_streams_sharing_a_local_name_are_rejected() {
        // A local log is either ONE peer's mirror or this cluster's own served origin, never both / two.
        assert!(matches!(
            parse_serve_flags(&serve_args(&[
                "--gateway-domain",
                "west",
                "--gateway",
                "east=e:1",
                "--gateway",
                "south=s:1",
                "--federate",
                "dup=@east/a",
                "--federate",
                "dup=@south/b",
            ])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn leaf_flags_under_storage_memory_are_rejected() {
        let parsed = parse_serve_flags(&serve_args(&[
            "--storage",
            "memory",
            "--ephemeral-loss-ack",
            "--max-total-bytes",
            "1048576",
            "--leaf-hub",
            "10.0.0.1:7500",
            "--leaf-mirror",
            "edge-orders=orders",
        ]))
        .unwrap();
        assert!(
            !parsed.leaf.is_empty(),
            "the flags parse into a leaf config"
        );
        let mut buf = Vec::new();
        let e = finish_serve(&parsed, &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);
        match e {
            CliError::Usage(m) => assert!(
                m.contains("--storage disk") && m.contains("durable"),
                "the rejection must explain the durable-disk requirement: {m}"
            ),
            other => panic!("expected a Usage error, got {other:?}"),
        }
    }

    #[test]
    fn a_domain_qualified_origin_resolves_through_the_link_table() {
        // `--cluster-domain` + `--cluster-link` let a `--mirror`/`--source` origin be a stable
        // `@<domain>/<stream>` reference; it resolves at parse time to the configured endpoint, flowing
        // into the SAME GeoOrigin a raw address would (the downstream pull plane never sees a domain).
        let parsed = parse_serve_flags(&serve_args(&[
            "--cluster-domain",
            "home",
            "--cluster-link",
            "east=10.0.0.1:7500",
            "--cluster-link",
            "west=10.0.0.2:7500",
            "--mirror",
            "mirror-orders=@east/orders",
            "--source",
            "events=@east/a,@west/b",
        ]))
        .unwrap();
        assert_eq!(parsed.geo.streams.len(), 2);
        match &parsed.geo.streams[0].mode {
            GeoMode::Mirror(o) => {
                assert_eq!(
                    o.addr, "10.0.0.1:7500",
                    "@east resolved to its link address"
                );
                assert_eq!(o.stream, "orders");
            }
            GeoMode::Source(_) => panic!("expected a mirror, got a source"),
        }
        match &parsed.geo.streams[1].mode {
            GeoMode::Source(os) => {
                assert_eq!(os.len(), 2);
                assert_eq!(os[0].addr, "10.0.0.1:7500");
                assert_eq!(os[0].stream, "a");
                assert_eq!(os[1].addr, "10.0.0.2:7500");
                assert_eq!(os[1].stream, "b");
            }
            GeoMode::Mirror(_) => panic!("expected a source, got a mirror"),
        }
    }

    #[test]
    fn a_raw_address_and_a_domain_reference_can_be_mixed_in_one_source() {
        // Back-compat + namespace coexist: a source can fan in a RAW `<addr>/<stream>` (the #623/#728
        // path) AND a `@<domain>/<stream>` reference, in any order.
        let parsed = parse_serve_flags(&serve_args(&[
            "--cluster-link",
            "east=10.0.0.1:7500",
            "--source",
            "events=10.9.9.9:7500/raw,@east/named",
        ]))
        .unwrap();
        match &parsed.geo.streams[0].mode {
            GeoMode::Source(os) => {
                assert_eq!(os[0].addr, "10.9.9.9:7500", "the raw origin is untouched");
                assert_eq!(os[0].stream, "raw");
                assert_eq!(os[1].addr, "10.0.0.1:7500", "the @east origin resolved");
                assert_eq!(os[1].stream, "named");
            }
            GeoMode::Mirror(_) => panic!("expected a source"),
        }
    }

    #[test]
    fn a_self_domain_reference_is_a_typed_usage_error() {
        // A `@<own-domain>/...` reference is rejected fail-closed (a self-mirror is not a valid topology).
        let e = parse_serve_flags(&serve_args(&[
            "--cluster-domain",
            "home",
            "--mirror",
            "m=@home/orders",
        ]))
        .unwrap_err();
        match e {
            CliError::Usage(m) => assert!(
                m.contains("home") && m.contains("own"),
                "the rejection must name the self-referenced domain: {m}"
            ),
            other => panic!("expected a Usage error, got {other:?}"),
        }
    }

    #[test]
    fn an_unconfigured_domain_reference_is_a_typed_usage_error_no_leakage() {
        // A `@<domain>/...` with NO `--cluster-link` is rejected (never auto-discovered): no silent
        // cross-domain leakage to an unconfigured address.
        let e = parse_serve_flags(&serve_args(&["--mirror", "m=@nowhere/orders"])).unwrap_err();
        match e {
            CliError::Usage(m) => assert!(
                m.contains("nowhere") && m.contains("cluster-link"),
                "the rejection must name the unknown domain + the link flag: {m}"
            ),
            other => panic!("expected a Usage error, got {other:?}"),
        }
    }

    #[test]
    fn a_malformed_cluster_domain_or_link_is_a_typed_usage_error() {
        // An uppercase own-domain (outside the [a-z0-9-] grammar) is rejected.
        assert!(matches!(
            parse_serve_flags(&serve_args(&["--cluster-domain", "Home"])),
            Err(CliError::Usage(_))
        ));
        // A link with no `=`.
        assert!(matches!(
            parse_serve_flags(&serve_args(&["--cluster-link", "no-equals"])),
            Err(CliError::Usage(_))
        ));
        // A link with an empty address.
        assert!(matches!(
            parse_serve_flags(&serve_args(&["--cluster-link", "east="])),
            Err(CliError::Usage(_))
        ));
        // A duplicate link domain.
        assert!(matches!(
            parse_serve_flags(&serve_args(&[
                "--cluster-link",
                "east=a:1",
                "--cluster-link",
                "east=b:2",
            ])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn a_local_stream_and_a_remote_domain_stream_do_not_collide_at_the_cli() {
        // The NAMESPACE-collision guarantee at the CLI: a LOCAL mirror named `s` (raw origin) and a
        // REMOTE `@east/s` origin are distinct — the local name is `s`, and `@east/s` resolves to east's
        // address with origin stream `s`. No collision between local `s` and remote east/s.
        let parsed = parse_serve_flags(&serve_args(&[
            "--cluster-link",
            "east=10.0.0.1:7500",
            "--mirror",
            "s=10.0.0.9:7500/s",
            "--mirror",
            "from-east=@east/s",
        ]))
        .unwrap();
        // Two distinct local streams.
        let locals: Vec<&str> = parsed
            .geo
            .streams
            .iter()
            .map(|st| st.local_stream.as_str())
            .collect();
        assert_eq!(locals, vec!["s", "from-east"]);
        // The remote `@east/s` resolved to east, origin stream `s` — a different endpoint than local `s`.
        match &parsed.geo.streams[1].mode {
            GeoMode::Mirror(o) => {
                assert_eq!(o.addr, "10.0.0.1:7500");
                assert_eq!(o.stream, "s");
            }
            GeoMode::Source(_) => panic!("expected a mirror"),
        }
    }

    #[test]
    fn a_raw_mirror_still_works_with_no_domain_flags() {
        // BACK-COMPAT: a raw-address mirror (the #623/#728 path) parses identically with NO
        // `--cluster-domain`/`--cluster-link`, byte-for-byte the pre-#624 behavior.
        let parsed =
            parse_serve_flags(&serve_args(&["--mirror", "m=10.0.0.1:7500/orders"])).unwrap();
        match &parsed.geo.streams[0].mode {
            GeoMode::Mirror(o) => {
                assert_eq!(o.addr, "10.0.0.1:7500");
                assert_eq!(o.stream, "orders");
            }
            GeoMode::Source(_) => panic!("expected a mirror"),
        }
    }

    /// GATING (the byte-identical guarantee): with NO federation own-origin served stream, the
    /// cross-cluster serve-accept listener is NOT spawned — nothing binds, the broker is byte-for-byte
    /// today's. A non-federated config and a peer-MIRROR-only config (no own-origin served stream) both
    /// gate it OFF.
    #[cfg(unix)]
    #[test]
    fn no_served_stream_spawns_no_cross_cluster_serve() {
        struct RemoveDirOnDrop(std::path::PathBuf);
        impl Drop for RemoveDirOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let data_dir = std::env::temp_dir().join(format!(
            "ironbus-cli-xcluster-gate-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&data_dir).unwrap();
        let _guard = RemoveDirOnDrop(data_dir.clone());
        let config = test_serve_config(64, 1);
        let engine = open_disk_engine(&data_dir, &config, &[], &[]).expect("disk engine");

        // The NON-federated default: nothing served, and no leaf-hub-serve.
        let empty = FederationConfig::default();
        assert!(
            spawn_cross_cluster_serve_if_configured(
                &engine,
                &empty,
                None,
                &data_dir,
                &config,
                "127.0.0.1:7700"
            )
            .expect("gating never errors")
            .is_none(),
            "no federation config + no --leaf-hub-serve => no cross-cluster serve listener"
        );

        // A PEER-MIRROR-only federation (own domain `west`, mirroring east's `events`, serving NOTHING of
        // its own): served_streams() is empty, so still no serve listener (the no-loop core: a gateway
        // serves only its OWN origin).
        let mirror_only = parse_federation_config(
            Some("west"),
            &["east=10.0.0.2:7600".to_string()],
            &["east-events=@east/events".to_string()],
        )
        .expect("federation parses");
        assert!(
            mirror_only.served_streams().is_empty(),
            "a peer-mirror-only gateway serves nothing of its own"
        );
        assert!(
            spawn_cross_cluster_serve_if_configured(
                &engine,
                &mirror_only,
                None,
                &data_dir,
                &config,
                "127.0.0.1:7700"
            )
            .expect("gating never errors")
            .is_none(),
            "a peer-mirror-only federation + no --leaf-hub-serve serves nothing => no listener"
        );
    }

    /// The CLI WIRING end-to-end: with a FEDERATION own-origin served stream, the broker spawns the
    /// cross-cluster serve-accept listener at the derived `--addr + 2` port, a real client `TcpStream`
    /// CONNECTS to it (proving the accept loop is live), and `stop()` tears it down cleanly. The
    /// byte-faithful serve over the socket is proven by the `serve_accept` module's real-socket test; this
    /// proves the CLI gate + read-plane capture + derived-addr bind + teardown.
    #[cfg(unix)]
    #[test]
    fn a_served_stream_binds_the_cross_cluster_serve_listener_a_client_can_dial() {
        use std::net::{Ipv4Addr, TcpListener, TcpStream};
        use std::time::{Duration, Instant};

        struct RemoveDirOnDrop(std::path::PathBuf);
        impl Drop for RemoveDirOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let data_dir = std::env::temp_dir().join(format!(
            "ironbus-cli-xcluster-bind-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&data_dir).unwrap();
        let _guard = RemoveDirOnDrop(data_dir.clone());
        let config = test_serve_config(64, 1);
        let engine = open_disk_engine(&data_dir, &config, &[], &[]).expect("disk engine");

        // A free client-wire port; the cross-cluster serve binds at port + 2.
        let client_port = {
            let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
            l.local_addr().unwrap().port()
        };
        let broker_addr = format!("127.0.0.1:{client_port}");
        let expected_serve_port = client_port + CROSS_CLUSTER_SERVE_PORT_OFFSET;

        // `west` serves its OWN `orders` (origin domain == own) => served_streams() is non-empty.
        let federation =
            parse_federation_config(Some("west"), &[], &["orders=@west/orders".to_string()])
                .expect("federation parses");
        assert_eq!(
            federation.served_streams().len(),
            1,
            "one own-origin served stream"
        );

        let mut serve = spawn_cross_cluster_serve_if_configured(
            &engine,
            &federation,
            None,
            &data_dir,
            &config,
            &broker_addr,
        )
        .expect("serve spawns")
        .expect("a served stream binds the listener");

        // A real client socket can CONNECT to the spawned accept loop at the derived address — the
        // accept loop is LIVE. (A produce-and-pull byte-faithful proof over the socket is the
        // serve_accept module's real-socket test; here we prove the CLI brought the listener up.)
        let serve_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, expected_serve_port));
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut connected = false;
        while Instant::now() < deadline {
            if TcpStream::connect(serve_addr).is_ok() {
                connected = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            connected,
            "a client dialed the cross-cluster serve listener at the derived addr {serve_addr}"
        );

        // Clean teardown: signal shutdown + join the accept thread.
        serve.stop();
    }

    /// GATING (#738, the byte-identical guarantee): with NO `--leaf-hub-serve` AND no federation served
    /// stream, the cross-cluster serve-accept listener is NOT spawned — no leaf-hub listener binds, the
    /// broker is byte-for-byte today's. (The federation half is covered by
    /// `no_served_stream_spawns_no_cross_cluster_serve`; this asserts the leaf-hub half of the same gate.)
    #[cfg(unix)]
    #[test]
    fn no_leaf_hub_serve_spawns_no_cross_cluster_serve() {
        struct RemoveDirOnDrop(std::path::PathBuf);
        impl Drop for RemoveDirOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let data_dir = std::env::temp_dir().join(format!(
            "ironbus-cli-leafhub-gate-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&data_dir).unwrap();
        let _guard = RemoveDirOnDrop(data_dir.clone());
        let config = test_serve_config(64, 1);
        let engine = open_disk_engine(&data_dir, &config, &[], &[]).expect("disk engine");

        // No federation served stream AND no --leaf-hub-serve: nothing binds.
        let empty = FederationConfig::default();
        assert!(
            spawn_cross_cluster_serve_if_configured(
                &engine,
                &empty,
                None,
                &data_dir,
                &config,
                "127.0.0.1:7700"
            )
            .expect("gating never errors")
            .is_none(),
            "no --leaf-hub-serve + no federation => no cross-cluster serve listener"
        );
    }

    /// THE #738 CLI WIRING end-to-end: with `--leaf-hub-serve <receive-stream>`, the broker spawns the
    /// cross-cluster serve-accept listener as a leaf HUB, a real leaf dials it over a real `TcpStream` and
    /// PUSHES a local stream's committed records, and the hub ACCEPTS + applies them into its OWN on-disk
    /// receive log under `<data_dir>/leaf-hub/<hex(receive-stream)>/`, byte-faithfully. This extends the
    /// #734 serve-accept real-socket proof to the CLI enablement gate (the flag opens the listener + routes
    /// `LeafPush` to the `HubPushReceiver`).
    // A single coherent end-to-end scenario whose length is intrinsic (open the hub engine, enable the
    // leaf hub, seed a leaf log, drive the push protocol over a real socket, assert byte-identity).
    #[cfg(unix)]
    #[test]
    #[allow(clippy::too_many_lines)]
    fn leaf_hub_serve_accepts_a_real_leaf_push_into_the_receive_stream() {
        use ironbus_core::types::Offset;
        use std::net::{Ipv4Addr, TcpListener, TcpStream};
        use std::time::{Duration, Instant};

        struct RemoveDirOnDrop(std::path::PathBuf);
        impl Drop for RemoveDirOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let base = std::env::temp_dir().join(format!(
            "ironbus-cli-leafhub-push-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let hub_dir = base.join("hub");
        let leaf_dir = base.join("leaf");
        let cursor_dir = base.join("cursor");
        for d in [&hub_dir, &leaf_dir, &cursor_dir] {
            std::fs::create_dir_all(d).unwrap();
        }
        let _guard = RemoveDirOnDrop(base.clone());

        let config = test_serve_config(64, 1);
        // The hub broker engine (its own client log; the hub receive-log is a DISTINCT log under
        // `<data_dir>/leaf-hub/<hex(stream)>/`, opened by the spawn fn — never the client log).
        let engine = open_disk_engine(&hub_dir, &config, &[], &[]).expect("hub disk engine");

        // ENABLE the leaf hub via the flag's parsed value (no federation served stream — a PURE leaf hub).
        // The serve listener binds at the DERIVED port `client_port + 2`. Picking an ephemeral client port
        // and deriving + 2 races another parallel test that could grab the derived port between our probe
        // and the serve bind; retry with a fresh client port until the bind succeeds (a transient
        // resource race, never a logic failure — distinguished from a Usage error, which is fatal here).
        let receive_stream = "hub-inbox";
        let (mut serve, serve_port) = {
            let mut attempt = 0;
            loop {
                attempt += 1;
                assert!(
                    attempt < 50,
                    "could not find a free derived serve port to bind"
                );
                let client_port = {
                    let l = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
                    l.local_addr().unwrap().port()
                };
                let broker_addr = format!("127.0.0.1:{client_port}");
                let serve_port = client_port + CROSS_CLUSTER_SERVE_PORT_OFFSET;
                match spawn_cross_cluster_serve_if_configured(
                    &engine,
                    &FederationConfig::default(),
                    Some(receive_stream),
                    &hub_dir,
                    &config,
                    &broker_addr,
                ) {
                    Ok(Some(runtime)) => break (runtime, serve_port),
                    // A bind race (the derived port was taken between probe and bind): the loop retries a
                    // fresh client port on the next pass.
                    Err(CliError::Internal(_)) => {}
                    Ok(None) => panic!("--leaf-hub-serve must bind a listener"),
                    Err(e) => panic!("unexpected serve-spawn error: {e:?}"),
                }
            }
        };

        // Seed a real on-disk LEAF log with records to push up (a separate stream the leaf forwards). A
        // SMALL segment cap so the records roll to sealed segments — the LeafForwarder only forwards the
        // sealed/flushed prefix (the same discipline the #734 serve-accept real-socket test uses).
        let leaf_log_cfg = LogConfig {
            max_segment_bytes: 256,
            max_total_bytes: 0,
            ..LogConfig::default()
        };
        let mut leaf_log = ironbus_storage::log::Log::open(
            StdFs::new(leaf_dir.clone()),
            SystemClock::new(),
            leaf_log_cfg,
        )
        .expect("leaf log opens");
        let n: u64 = 40;
        for i in 0..n {
            leaf_log
                .append(&Append {
                    timestamp_ms: 7,
                    flags: RecordFlags::EMPTY,
                    key: b"",
                    headers: b"",
                    payload: format!("hub-{i:02}").as_bytes(),
                })
                .unwrap();
        }
        leaf_log.sync().unwrap();
        // The SEALED served prefix the leaf can forward (the read plane serves only sealed segments). The
        // last, still-open segment is not forwardable; assert against this sealed end, not the raw count.
        let served = {
            let plane = leaf_log.read_plane().unwrap();
            let flushed = plane.flushed();
            let mut next = 0u64;
            let mut guard = 0u32;
            while next < flushed {
                guard += 1;
                assert!(guard < 100_000);
                let raw = plane
                    .read_range_raw(Offset::new(next), 1_000, None)
                    .unwrap();
                let adv = raw.run.next_offset.get();
                if adv > next {
                    next = adv;
                } else {
                    break;
                }
            }
            next
        };
        assert!(served > 0, "the leaf has a non-empty sealed prefix to push");

        // A real leaf client dials the spawned listener and pushes its stream up to the hub, advancing a
        // durable push cursor to the hub's ack — exactly the #734 serve-accept protocol over a real socket.
        let serve_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, serve_port));
        let key = format!("{serve_addr}/{receive_stream}");
        let mut cursor =
            LeafPushCursor::open(&StdFs::new(cursor_dir.clone())).expect("push cursor");
        // Scale a GENEROUS base wait by the observed host slowdown (#618) so the connect-then-push retry
        // loop stays flake-free on a contended host WITHOUT weakening what it proves (it exits the instant
        // the whole sealed prefix is acked). The same `host_scaled` discipline the serve_accept tests use.
        let deadline = Instant::now() + host_scaled(Duration::from_secs(20));
        // A GENEROUS, host-scaled per-read timeout so a slow hub reply under heavy parallel-test
        // contention does NOT break the connection mid-push (the hub's accept loop polls every 100ms and
        // the hub append + fsync can lag under CPU starvation); the connection stays productive across the
        // whole multi-round push instead of churning reconnects.
        let read_timeout = host_scaled(Duration::from_secs(2));
        let mut pushed_all = false;
        while Instant::now() < deadline {
            let Ok(stream) = TcpStream::connect(serve_addr) else {
                std::thread::sleep(Duration::from_millis(20));
                continue;
            };
            stream.set_read_timeout(Some(read_timeout)).unwrap();
            let mut link = LeafLink::new(stream);
            loop {
                let plane = leaf_log.read_plane().unwrap();
                let fwd = LeafForwarder::new(&plane);
                let Ok(req) = fwd.next_push(receive_stream, cursor.cursor(&key)) else {
                    break;
                };
                if req.record_count == 0 {
                    break;
                }
                if link.send_request(&req).is_err() {
                    break;
                }
                match link.recv() {
                    Ok(Some(ironbus_server::cluster::LeafFrame::Response(ack))) => {
                        cursor
                            .commit(&key, ack.accepted_through_leaf_offset)
                            .unwrap();
                    }
                    _ => break,
                }
            }
            if cursor.cursor(&key) == served {
                pushed_all = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            pushed_all,
            "the leaf pushed its whole sealed prefix up to the hub over the real socket (cursor {} of {served})",
            cursor.cursor(&key)
        );

        // The hub's receive log holds the leaf's records byte-faithfully, in order — the leaf-hub listener
        // accepted + applied each push into its OWN receive log under `<data_dir>/leaf-hub/<hex(stream)>/`.
        let hub_receive_dir = hub_dir.join("leaf-hub").join(hex_dir_name(receive_stream));
        let hub_log = ironbus_storage::log::Log::open(
            StdFs::new(hub_receive_dir.clone()),
            SystemClock::new(),
            LogConfig::new(config.max_segment_bytes)
                .unwrap()
                .with_max_total_bytes(config.max_total_bytes),
        )
        .expect("hub receive log re-opens");
        let recs = hub_log.read_from(Offset::new(0), 10_000).unwrap();
        assert_eq!(
            recs.len() as u64,
            served,
            "every pushed (sealed) record landed in the hub"
        );
        for (i, r) in recs.iter().enumerate() {
            assert_eq!(r.payload.as_ref(), format!("hub-{i:02}").as_bytes());
        }

        serve.stop();
    }

    /// An OS-assigned (`:0`) client `--addr` has no stable derived cross-cluster serve port, so a served
    /// stream on it is a fail-closed usage error (an operator learns why nothing serves) rather than a
    /// silent no-serve.
    #[cfg(unix)]
    #[test]
    fn an_ephemeral_addr_with_a_served_stream_is_a_usage_error() {
        struct RemoveDirOnDrop(std::path::PathBuf);
        impl Drop for RemoveDirOnDrop {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let data_dir = std::env::temp_dir().join(format!(
            "ironbus-cli-xcluster-eph-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&data_dir).unwrap();
        let _guard = RemoveDirOnDrop(data_dir.clone());
        let config = test_serve_config(64, 1);
        let engine = open_disk_engine(&data_dir, &config, &[], &[]).expect("disk engine");
        let federation =
            parse_federation_config(Some("west"), &[], &["orders=@west/orders".to_string()])
                .expect("federation parses");
        assert!(matches!(
            spawn_cross_cluster_serve_if_configured(
                &engine,
                &federation,
                None,
                &data_dir,
                &config,
                "127.0.0.1:0"
            ),
            Err(CliError::Usage(_))
        ));
    }

    // ============================================================================================
    // V2-M6 (#579): FROZEN exit-code table + FROZEN uniform `--json` envelope contract.
    // These tests PIN the contract so it cannot silently change. A change that trips one of these
    // is a deliberate, reviewed contract change (and downstream-breaking), never an accident.
    // ============================================================================================

    /// FROZEN exit-code table. The numeric meaning of each code is a stability contract: a script
    /// keys off these numbers. Changing a value here breaks every consumer and must be a deliberate,
    /// documented contract bump.
    #[test]
    fn frozen_exit_code_table() {
        assert_eq!(EXIT_USAGE, 1, "usage error is exit 1");
        assert_eq!(EXIT_NOT_FOUND, 2, "not found is exit 2");
        assert_eq!(EXIT_HANDLED_CORRUPTION, 3, "handled corruption is exit 3");
        assert_eq!(EXIT_CORRUPT, 4, "corrupt (blocked) is exit 4");
        assert_eq!(EXIT_UNREACHABLE, 5, "broker unreachable is exit 5");
        assert_eq!(EXIT_INTERNAL, 70, "internal failure is exit 70");
        // 0 is success, returned by `main` as `ExitCode::SUCCESS`, NEVER produced by a `CliError`.
        // Every CliError variant maps to a distinct, non-zero, frozen code.
        assert_eq!(CliError::Usage(String::new()).exit_code(), 1);
        assert_eq!(CliError::NotFound(String::new()).exit_code(), 2);
        assert_eq!(CliError::HandledCorruption(String::new()).exit_code(), 3);
        assert_eq!(CliError::Corrupt(String::new()).exit_code(), 4);
        assert_eq!(CliError::Unreachable(String::new()).exit_code(), 5);
        assert_eq!(CliError::Internal(String::new()).exit_code(), 70);
    }

    /// FROZEN stable `error.kind` strings — the machine-readable discriminator a `--json` consumer
    /// switches on without parsing the human message. The mapping is part of the frozen contract.
    #[test]
    fn frozen_error_kinds() {
        use json_envelope::error_kind;
        assert_eq!(error_kind(&CliError::Usage(String::new())), "usage");
        assert_eq!(error_kind(&CliError::NotFound(String::new())), "not_found");
        assert_eq!(
            error_kind(&CliError::HandledCorruption(String::new())),
            "handled_corruption"
        );
        assert_eq!(error_kind(&CliError::Corrupt(String::new())), "corrupt");
        assert_eq!(
            error_kind(&CliError::Unreachable(String::new())),
            "unreachable"
        );
        assert_eq!(error_kind(&CliError::Internal(String::new())), "internal");
    }

    /// FROZEN success-envelope shape: the schema tag, the key order, and the `data.{stdout,lines}`
    /// structure are pinned byte-for-byte (a snapshot of the shape). A drift fails here.
    #[test]
    fn frozen_json_success_envelope_shape() {
        let env = json_envelope::success_envelope("hello\nworld\n");
        assert_eq!(
            env,
            "{\"schema\":\"ironbus.cli.v1\",\"ok\":true,\"exit_code\":0,\
\"data\":{\"stdout\":\"hello\\nworld\\n\",\"lines\":[\"hello\",\"world\"]}}"
        );
        // Empty output still produces a well-formed envelope with an empty line list.
        let empty = json_envelope::success_envelope("");
        assert_eq!(
            empty,
            "{\"schema\":\"ironbus.cli.v1\",\"ok\":true,\"exit_code\":0,\
\"data\":{\"stdout\":\"\",\"lines\":[]}}"
        );
    }

    /// FROZEN error-envelope shape: schema, ok=false, the mapped `exit_code`, and `error.{kind,message}`
    /// in fixed key order, with the message escaped. A snapshot of the shape.
    #[test]
    fn frozen_json_error_envelope_shape() {
        let env = json_envelope::error_envelope(&CliError::NotFound("no dir at /x".to_string()));
        assert_eq!(
            env,
            "{\"schema\":\"ironbus.cli.v1\",\"ok\":false,\"exit_code\":2,\
\"error\":{\"kind\":\"not_found\",\"message\":\"no dir at /x\"}}"
        );
        // A message with characters needing escaping is escaped (valid JSON out).
        let env = json_envelope::error_envelope(&CliError::Usage("bad \"quote\"".to_string()));
        assert!(
            env.contains("\\\"quote\\\""),
            "message must be JSON-escaped: {env}"
        );
    }

    /// The success and error envelopes are MUTUALLY EXCLUSIVE on their distinguishing key: success
    /// carries `data` and never `error`; error carries `error` and never `data`. So `ok` alone tells
    /// a consumer which key to read.
    #[test]
    fn json_envelope_data_and_error_are_mutually_exclusive() {
        let ok = json_envelope::success_envelope("x");
        assert!(ok.contains("\"data\""));
        assert!(!ok.contains("\"error\""));
        let err = json_envelope::error_envelope(&CliError::Internal("boom".to_string()));
        assert!(err.contains("\"error\""));
        assert!(!err.contains("\"data\""));
    }

    /// Per-representative-command `--json` output: a real command (`version`) run through the SAME
    /// capture-and-wrap path `main_json` uses produces the frozen success envelope carrying the
    /// command's exact human output. This proves the uniform `--json` is honored end-to-end, not
    /// just in the envelope unit.
    #[test]
    fn representative_command_json_output() {
        // The global flag is stripped, then `run` is dispatched into a buffer and wrapped — the
        // exact sequence `main_json` performs.
        let argv = vec!["--json".to_string(), "version".to_string()];
        let (rest, json) = json_envelope::strip_global_json(&argv);
        assert!(json);
        let mut captured = Vec::new();
        run(&rest, &mut captured).unwrap();
        let envelope = json_envelope::success_envelope(&String::from_utf8_lossy(&captured));
        assert!(envelope.starts_with("{\"schema\":\"ironbus.cli.v1\",\"ok\":true,\"exit_code\":0,"));
        assert!(
            envelope.contains("ironbus "),
            "carries the version line: {envelope}"
        );
    }

    /// BACK-COMPAT: WITHOUT the global `--json` flag, a command's stdout is byte-identical to before
    /// this work — the envelope path is never entered and `run` writes plain output. Pinned with
    /// `version` (a deterministic, broker-free command).
    #[test]
    fn back_compat_no_json_is_byte_identical() {
        let mut buf = Vec::new();
        run(&["version".to_string()], &mut buf).unwrap();
        let plain = String::from_utf8(buf).unwrap();
        assert!(plain.starts_with("ironbus "));
        assert!(
            !plain.contains("\"schema\""),
            "plain output must NOT be JSON: {plain}"
        );
        // The same args parsed by the global stripper leave `version` untouched and report no json.
        let (rest, json) = json_envelope::strip_global_json(&["version".to_string()]);
        assert!(!json);
        assert_eq!(rest, vec!["version".to_string()]);
    }

    /// BACK-COMPAT: with NO context configured, a client verb resolves its address to the historical
    /// default — `context::resolve_addr` returns `DEFAULT_ADDR` unchanged. (An explicit flag always
    /// wins, proven in the context module's own tests.)
    #[test]
    fn back_compat_no_context_resolves_default_addr() {
        // Point the config path at a guaranteed-absent file so no ambient user config interferes.
        let dir = tempfile::tempdir().unwrap();
        let absent = dir.path().join("contexts.toml");
        let cfg = context::load(&absent).unwrap();
        assert!(cfg.current_context().is_none());
        assert_eq!(
            cfg.current_context()
                .and_then(|c| c.addr.clone())
                .unwrap_or_else(|| DEFAULT_ADDR.to_string()),
            DEFAULT_ADDR
        );
    }

    /// The `context`/`completion`/`cheat` verbs are wired into the dispatcher: an unknown
    /// `context` subcommand is a usage error (proving `run` routes to the context handler), and
    /// `completion`/`cheat` dispatch to their generators.
    #[test]
    fn new_subcommands_are_dispatched() {
        let mut buf = Vec::new();
        let e = run(&["context".to_string(), "bogus".to_string()], &mut buf).unwrap_err();
        assert_eq!(e.exit_code(), EXIT_USAGE);

        let mut buf = Vec::new();
        run(&["completion".to_string(), "bash".to_string()], &mut buf).unwrap();
        assert!(String::from_utf8(buf)
            .unwrap()
            .contains("complete -F _ironbus"));

        let mut buf = Vec::new();
        run(&["cheat".to_string()], &mut buf).unwrap();
        assert!(String::from_utf8(buf)
            .unwrap()
            .contains("ironbus cheat-sheet"));
    }
}
