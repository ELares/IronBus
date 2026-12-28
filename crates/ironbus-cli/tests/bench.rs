// SPDX-License-Identifier: MIT OR Apache-2.0
//! End-to-end integration tests for `ironbus bench` (#94), driving the ACTUAL built `ironbus`
//! binary as a subprocess so the production-safety and flash-endurance guards, the isolated
//! auto-create/auto-delete lifecycle, and the honest round-trip fsync cost are proven against the
//! real product, not a stub.
//!
//! `bench` spins up the Unix-only on-disk broker (the storage path uses positioned IO the Windows
//! path lacks), so the run tests are gated to Unix. The cross-platform guard parsing is unit-tested
//! in `src/bench.rs` on every target; Windows still compiles this file to an empty module, so the
//! `-D warnings` clean-on-all-targets requirement holds.
#![cfg(unix)]
// A few tests build small ad-hoc JSON-field assertions and run the binary in a linear script; the
// pedantic style lints fire on those shapes and are not correctness lints (the CI clippy gate is
// `-D warnings` without pedantic and is clean without these). Allowing them keeps the tests
// readable.
#![allow(clippy::doc_markdown)]

mod broker;

use broker::{message, Broker};
use ironbus_client::Client;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// The freshly-built `ironbus` binary (Cargo sets this for the crate's integration tests).
const BIN: &str = env!("CARGO_BIN_EXE_ironbus");

/// A per-test private temp directory, so the synthetic-directory auto-delete check is not polluted
/// by other bench tests running in parallel (they all default to the shared system temp dir). Each
/// test points the bench subprocess at this directory via `TMPDIR`, which `std::env::temp_dir`
/// honors on Unix.
struct PrivateTmp(PathBuf);

impl PrivateTmp {
    fn new() -> PrivateTmp {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("ironbus-bench-test-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create private temp dir");
        PrivateTmp(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    /// Counts the synthetic `ironbus-bench-*` directories under THIS private temp dir, so a test
    /// can assert auto-delete left none behind without racing sibling tests.
    fn count_bench_dirs(&self) -> usize {
        let mut n = 0;
        if let Ok(rd) = std::fs::read_dir(&self.0) {
            for entry in rd.flatten() {
                if entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("ironbus-bench-")
                    && entry.path().is_dir()
                {
                    n += 1;
                }
            }
        }
        n
    }
}

impl Drop for PrivateTmp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs `ironbus bench <args>` with the bench subprocess pointed at `tmp` for its synthetic data
/// directories, and returns the captured output.
fn run_bench_in(tmp: &PrivateTmp, args: &[&str]) -> Output {
    Command::new(BIN)
        .arg("bench")
        .args(args)
        .env("TMPDIR", tmp.path())
        .env("IRONBUS_CONFIG", tmp.path().join("contexts.toml"))
        .output()
        .expect("spawn ironbus bench")
}

/// Runs `ironbus bench <args>` in a throwaway private temp dir (for guard tests that never spawn a
/// broker, so the synthetic dir is irrelevant).
fn run_bench(args: &[&str]) -> Output {
    let tmp = PrivateTmp::new();
    run_bench_in(&tmp, args)
}

/// Extracts a numeric JSON field's value (e.g. `"fsync_cost_us":5019.084`) from the one-line bench
/// JSON object, or `None` if absent or `null`. A tiny scanner so the test pulls no serde dependency.
fn json_number(json: &str, field: &str) -> Option<f64> {
    let key = format!("\"{field}\":");
    let start = json.find(&key)? + key.len();
    let rest = &json[start..];
    let end = rest
        .find(|c: char| !(c.is_ascii_digit() || c == '.' || c == '-' || c == 'e' || c == 'E'))
        .unwrap_or(rest.len());
    rest[..end].parse::<f64>().ok()
}

#[test]
fn round_trip_count_run_measures_fsync_cost_and_cleans_up() {
    // A small bounded round-trip run against the DEFAULT isolated synthetic broker. It must exit 0,
    // emit a versioned JSON object with the explicitly-named latency-histogram fields, measure the
    // fsync cost through the real per-ack durable path (round-trip mode, not --no-fsync), and leave
    // NO synthetic directory behind (auto-create then auto-delete).
    let tmp = PrivateTmp::new();
    let out = run_bench_in(&tmp, &["--count", "500", "--mode", "round-trip", "--json"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "bench should exit 0; stderr: {stderr}\nstdout: {stdout}"
    );
    // Versioned schema.
    assert!(stdout.contains("\"schema_version\":1"), "json: {stdout}");
    assert!(stdout.contains("\"mode\":\"round-trip\""), "json: {stdout}");
    // The run is isolated by default.
    assert!(stdout.contains("\"isolated\":true"), "json: {stdout}");
    // Explicitly-named latency-histogram fields, and they are populated (not null) for a 500-message
    // round trip.
    for field in [
        "\"latency_p50_us\":",
        "\"latency_p99_us\":",
        "\"latency_p999_us\":",
        "\"latency_max_us\":",
    ] {
        assert!(stdout.contains(field), "missing {field} in json: {stdout}");
    }
    assert!(
        !stdout.contains("\"latency_p50_us\":null"),
        "p50 should be measured for a 500-message round trip: {stdout}"
    );
    // The fsync cost is measured through the real durable path (round-trip, fsync on).
    assert!(stdout.contains("\"fsync_measured\":true"), "json: {stdout}");
    assert!(
        !stdout.contains("\"fsync_cost_us\":null"),
        "fsync cost should be measured: {stdout}"
    );
    // TEETH: the fsync cost must be the ISOLATED per-produce durable-write cost, not the round-trip
    // latency (which is inflated by queue-wait under the per-ack durable path). So the fsync cost
    // must be strictly below the round-trip max latency. This FAILS if the cost is reverted to
    // attributing the round-trip p50/max as the fsync number.
    let fsync_cost = json_number(&stdout, "fsync_cost_us").expect("fsync_cost_us present");
    let max_latency = json_number(&stdout, "latency_max_us").expect("latency_max_us present");
    assert!(
        fsync_cost < max_latency,
        "fsync cost ({fsync_cost}) must be below the round-trip max latency ({max_latency}), \
         proving it isolates the durable-write cost from queue-wait: {stdout}"
    );
    // bytes/op and throughput present.
    assert!(stdout.contains("\"bytes_per_op\":"), "json: {stdout}");
    assert!(stdout.contains("\"msgs_per_sec\":"), "json: {stdout}");
    // Auto-delete: no synthetic directory left behind in the private temp dir the run used.
    assert_eq!(
        tmp.count_bench_dirs(),
        0,
        "the synthetic data directory must be auto-deleted, none should remain"
    );
}

#[test]
fn publish_mode_run_nulls_latency_and_still_cleans_up() {
    let tmp = PrivateTmp::new();
    let out = run_bench_in(&tmp, &["--count", "200", "--mode", "publish", "--json"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("\"mode\":\"publish\""), "json: {stdout}");
    // Publish does not read back, so latency fields are null.
    assert!(stdout.contains("\"latency_p50_us\":null"), "json: {stdout}");
    assert_eq!(
        tmp.count_bench_dirs(),
        0,
        "synthetic dir must be cleaned up"
    );
}

#[test]
fn awaited_publish_reports_ack_percentiles_on_disk_and_memory_but_windowed_does_not() {
    // #1024 ACCEPTANCE: a plain `--mode publish --pubwindow 1` run awaits every produce, so the
    // additive ack RTT percentile fields are POPULATED — on the disk backend AND on the memory
    // backend (an ack RTT is honest without an fsync; it is just not a durable-write cost) — while
    // a pipelined window (>1) amortizes its flushes and must emit null for all four.
    let tmp = PrivateTmp::new();
    let out = run_bench_in(&tmp, &["--count", "200", "--mode", "publish", "--json"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    for field in ["ack_p50_us", "ack_p99_us", "ack_p999_us", "ack_max_us"] {
        assert!(
            json_number(&stdout, field).is_some(),
            "{field} should be measured for an awaited disk publish: {stdout}"
        );
    }
    // The ack tail is ordered, and on disk the ack p50 IS the produce-call median the fsync cost
    // reports (same awaited samples).
    let ack_p50 = json_number(&stdout, "ack_p50_us").expect("ack_p50_us");
    let ack_max = json_number(&stdout, "ack_max_us").expect("ack_max_us");
    let fsync_cost = json_number(&stdout, "fsync_cost_us").expect("fsync_cost_us");
    assert!(ack_p50 <= ack_max, "ordered: {stdout}");
    assert!(
        (ack_p50 - fsync_cost).abs() < f64::EPSILON,
        "disk window=1: ack p50 ({ack_p50}) and fsync cost ({fsync_cost}) share the samples"
    );
    // MEMORY: ack percentiles populated, fsync cost honestly null.
    let out = run_bench_in(
        &tmp,
        &[
            "--count",
            "200",
            "--mode",
            "publish",
            "--storage",
            "memory",
            "--json",
        ],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        json_number(&stdout, "ack_p50_us").is_some(),
        "memory ack p50 should be measured: {stdout}"
    );
    assert!(stdout.contains("\"fsync_cost_us\":null"), "json: {stdout}");
    // WINDOWED (>1): amortized attribution, so every ack field is null.
    let out = run_bench_in(
        &tmp,
        &[
            "--count",
            "200",
            "--mode",
            "publish",
            "--pubwindow",
            "8",
            "--json",
        ],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    for field in [
        "\"ack_p50_us\":null",
        "\"ack_p99_us\":null",
        "\"ack_p999_us\":null",
        "\"ack_max_us\":null",
    ] {
        assert!(stdout.contains(field), "missing {field} in json: {stdout}");
    }
}

#[test]
fn round_trip_reports_ack_percentiles_from_the_awaited_producer_leg() {
    // #1024: round-trip's producer leg awaits every produce, so the ack RTT percentiles are
    // populated alongside the (strictly harder) e2e delivery percentiles.
    let tmp = PrivateTmp::new();
    let out = run_bench_in(&tmp, &["--count", "300", "--mode", "round-trip", "--json"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    for field in ["ack_p50_us", "ack_p99_us", "ack_p999_us", "ack_max_us"] {
        assert!(
            json_number(&stdout, field).is_some(),
            "{field} should be measured for a round trip: {stdout}"
        );
    }
}

#[test]
fn no_fsync_dry_run_flags_the_cost_not_measured() {
    let out = run_bench(&["--count", "100", "--no-fsync", "--json"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr: {stderr}");
    assert!(stdout.contains("\"no_fsync\":true"), "json: {stdout}");
    assert!(
        stdout.contains("\"fsync_measured\":false"),
        "json: {stdout}"
    );
    assert!(stdout.contains("\"fsync_cost_us\":null"), "json: {stdout}");
    // #1027 TEETH: the spawned broker must MATERIALIZE the relaxed tier, not just batch the
    // checkpoints — the stderr materialized-config line names the effective durability level the
    // dry run really measured. This FAILS on the pre-#1027 code (which stayed on `sync` and
    // emitted no materialized-config line at all).
    assert!(
        stderr.contains("materialized-config")
            && stderr.contains("durability_level=interval")
            && stderr.contains("power_loss_safe=false"),
        "the --no-fsync spawned broker must run (and report) interval durability; stderr: {stderr}"
    );
}

#[test]
fn the_default_spawned_broker_reports_the_sync_tier_on_its_materialized_config_line() {
    // The #1027 counterpart: WITHOUT --no-fsync the spawned broker stays on the power-loss-safe
    // per-ack sync tier, and its stderr materialized-config line says so, so an honest run's
    // numbers are auditable as sync-tier numbers.
    let out = run_bench(&["--count", "50", "--mode", "publish", "--json"]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr: {stderr}");
    assert!(
        stderr.contains("materialized-config")
            && stderr.contains("durability_level=sync")
            && stderr.contains("power_loss_safe=true"),
        "the default spawned broker must run (and report) sync durability; stderr: {stderr}"
    );
}

#[test]
fn memory_storage_run_reports_and_never_claims_an_fsync_cost() {
    // #445: `ironbus bench --storage memory` runs the isolated broker over the REAL
    // `serve --storage memory` engine path and reports honest RAM-path numbers. The load-bearing
    // assertions: the run completes and reports (exit 0, populated latency fields for a
    // round-trip), the additive `storage` JSON field names the backend, the fsync cost is
    // HONESTLY not measured (the in-memory engine issues no fsync at all, so claiming a cost
    // would be dishonest), and NO synthetic data directory is ever created (nothing to
    // auto-delete: the memory broker owns no files).
    let tmp = PrivateTmp::new();
    let out = run_bench_in(
        &tmp,
        &[
            "--count",
            "300",
            "--mode",
            "round-trip",
            "--storage",
            "memory",
            "--json",
        ],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "bench --storage memory should exit 0; stderr: {stderr}\nstdout: {stdout}"
    );
    // The additive backend echo: a recorded RAM-path run is never mistaken for a disk number.
    assert!(stdout.contains("\"storage\":\"memory\""), "json: {stdout}");
    assert!(stdout.contains("\"schema_version\":1"), "json: {stdout}");
    // It really measured: a 300-message round trip populates the latency histogram fields.
    assert!(
        !stdout.contains("\"latency_p50_us\":null"),
        "p50 should be measured for a 300-message memory round trip: {stdout}"
    );
    assert!(stdout.contains("\"msgs_per_sec\":"), "json: {stdout}");
    // THE HONESTY TEETH: no fsync exists in the in-memory engine, so the cost is not measured
    // and never reported as a number. This FAILS if memory mode starts claiming an fsync cost.
    assert!(
        stdout.contains("\"fsync_measured\":false"),
        "json: {stdout}"
    );
    assert!(stdout.contains("\"fsync_cost_us\":null"), "json: {stdout}");
    // NO files: the memory bench broker never creates a synthetic data directory at all.
    assert_eq!(
        tmp.count_bench_dirs(),
        0,
        "a memory-mode bench run must never create a synthetic data directory"
    );
}

#[test]
fn memory_storage_keeps_the_entropy_modes_and_names_the_target() {
    // #439's payload-entropy knob applies UNCHANGED over the memory backend (the fill is
    // payload-side and storage-agnostic), and the human view names the in-memory target plus the
    // memory-specific not-measured fsync wording.
    let tmp = PrivateTmp::new();
    let out = run_bench_in(
        &tmp,
        &[
            "--count",
            "100",
            "--storage",
            "memory",
            "--payload-shape",
            "random",
        ],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        stdout.contains("isolated synthetic IN-MEMORY broker"),
        "the human view names the in-memory target: {stdout}"
    );
    assert!(
        stdout.contains("issues no fsync"),
        "the human fsync line states the memory-mode reason, not the dry-run one: {stdout}"
    );
    assert_eq!(tmp.count_bench_dirs(), 0, "no synthetic dir in memory mode");
}

#[test]
fn storage_with_a_live_addr_is_refused_at_the_binary() {
    // `--storage` shapes only the isolated spawned broker; on a live run it would silently mean
    // nothing, so the real binary refuses it (exit 1) even with the live acknowledgement, and
    // never connects.
    let out = run_bench(&[
        "--count",
        "1",
        "--storage",
        "memory",
        "--addr",
        "127.0.0.1:7777",
        "--i-understand-this-is-live",
    ]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "--storage with --addr must be exit 1 (usage)"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("ISOLATED"), "stderr: {stderr}");
}

#[test]
fn a_bounded_run_is_required() {
    // FLASH-ENDURANCE guard: no --duration/--count is a usage error (exit 1). This FAILS if the
    // required-bound guard is removed.
    let out = run_bench(&["--mode", "publish"]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "missing bound must be exit 1 (usage)"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("bounded run"), "stderr: {stderr}");
}

#[test]
fn targeting_a_live_broker_without_the_ack_is_refused() {
    // PRODUCTION-SAFETY guard: --addr without the acknowledgement is a usage error (exit 1), and
    // crucially it never connects or produces. This FAILS if the live-target guard is removed.
    let out = run_bench(&["--count", "1", "--addr", "127.0.0.1:7777"]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "live target without ack must be exit 1"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("i-understand-this-is-live"),
        "stderr: {stderr}"
    );
}

#[test]
fn joining_a_non_bench_group_without_the_ack_is_refused() {
    // PRODUCTION-SAFETY guard: a non-bench group name could be a real consumer group; joining it
    // would steal its messages, so it is refused without the ack (exit 1). This FAILS if the
    // named-group guard is removed.
    let out = run_bench(&["--count", "1", "--group", "orders"]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "non-bench group without ack must be exit 1"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("real consumer group"), "stderr: {stderr}");
}

#[test]
fn a_zero_duration_is_rejected() {
    let out = run_bench(&["--duration", "0"]);
    assert_eq!(out.status.code(), Some(1));
}

#[test]
fn multi_subject_publish_distributes_across_live_bound_subjects() {
    // #1126 HARNESS SELF-TEST (publish side): a `--subjects 3` publish against the isolated (but
    // REAL, wire-served) broker live-binds bench.s0..bench.s2 (`BindSubject`), distributes the 60
    // records round-robin via `PubSubject`, and reports the per-subject tallies plus the
    // aggregate. The path is the plain awaited subject publish, so the ack RTT percentiles (which
    // now INCLUDE the routing-trie resolve, the #606 measurement) and the disk fsync cost are
    // honestly claimed.
    let tmp = PrivateTmp::new();
    let out = run_bench_in(
        &tmp,
        &[
            "--count",
            "60",
            "--mode",
            "publish",
            "--subjects",
            "3",
            "--json",
        ],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "bench --subjects should exit 0; stderr: {stderr}\nstdout: {stdout}"
    );
    assert!(stdout.contains("\"subjects\":3"), "json: {stdout}");
    assert!(stdout.contains("\"produced\":60"), "json: {stdout}");
    // The round-robin split is exact: 60 records across 3 subjects, in slot order.
    assert!(
        stdout.contains(
            "\"per_subject\":[{\"subject\":\"bench.s0\",\"produced\":20},\
             {\"subject\":\"bench.s1\",\"produced\":20},\
             {\"subject\":\"bench.s2\",\"produced\":20}]"
        ),
        "json: {stdout}"
    );
    // Awaited per-record path: the ack percentiles are measured, and on disk so is the fsync cost.
    assert!(
        json_number(&stdout, "ack_p50_us").is_some(),
        "subject publish awaits every record, so ack RTTs are honest: {stdout}"
    );
    assert!(stdout.contains("\"fsync_measured\":true"), "json: {stdout}");
    assert_eq!(tmp.count_bench_dirs(), 0, "synthetic dir cleaned up");
}

#[test]
fn filtered_consume_delivers_only_the_matching_subset_with_gap_markers() {
    // #1126 HARNESS SELF-TEST (the #594 filtered-consume side): preload an INTERLEAVED 3-subject
    // stream (round-robin bench.s0/s1/s2, offsets 0..60), then drain it through a FILTERED
    // subscription (`--filter bench.s1`: SubSubject filter_mode=1 + the capability bit). The drain
    // must deliver ONLY the 20 matching records, and the 40 non-matching offsets must arrive as
    // coalesced FILTERED gap markers — the wire-visible skip accounting the #606
    // filtered-vs-unfiltered ratio is computed from. This FAILS if the filter silently delivers
    // everything (recorded would be 60) or the markers are not surfaced/counted.
    let tmp = PrivateTmp::new();
    let out = run_bench_in(
        &tmp,
        &[
            "--count",
            "60",
            "--mode",
            "subscribe",
            "--subjects",
            "3",
            "--filter",
            "bench.s1",
            "--json",
        ],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "filtered bench should exit 0; stderr: {stderr}\nstdout: {stdout}"
    );
    assert!(stdout.contains("\"filter\":\"bench.s1\""), "json: {stdout}");
    // Exactly the matching third is delivered.
    let recorded = json_number(&stdout, "recorded").expect("recorded present");
    assert!(
        (recorded - 20.0).abs() < f64::EPSILON,
        "the filtered drain must record EXACTLY the 20 bench.s1 records, got {recorded}: {stdout}"
    );
    // The 40 skipped offsets arrive as coalesced FILTERED markers: one per skipped run (the
    // leading run before the first match, one between each pair of matches, and possibly a
    // trailing run after the last match, depending on when the head is reached).
    let markers = json_number(&stdout, "gap_markers").expect("gap_markers present");
    assert!(
        (19.0..=21.0).contains(&markers),
        "expected one coalesced marker per skipped run (~20), got {markers}: {stdout}"
    );
    let skipped = json_number(&stdout, "gap_offsets_skipped").expect("gap_offsets_skipped");
    assert!(
        (39.0..=40.0).contains(&skipped),
        "the markers must account the ~40 non-matching offsets, got {skipped}: {stdout}"
    );
    assert_eq!(tmp.count_bench_dirs(), 0, "synthetic dir cleaned up");
}

#[test]
fn unfiltered_consume_on_the_same_multi_subject_stream_gets_everything() {
    // The #1126 control leg: the SAME interleaved 3-subject preload drained UNFILTERED delivers
    // every record (recorded == 60) and reports NO filter accounting (null fields) — the
    // denominator of the #606 filtered-vs-unfiltered ratio, over the same wire and data shape.
    let tmp = PrivateTmp::new();
    let out = run_bench_in(
        &tmp,
        &[
            "--count",
            "60",
            "--mode",
            "subscribe",
            "--subjects",
            "3",
            "--json",
        ],
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "unfiltered multi-subject bench should exit 0; stderr: {stderr}\nstdout: {stdout}"
    );
    let recorded = json_number(&stdout, "recorded").expect("recorded present");
    assert!(
        (recorded - 60.0).abs() < f64::EPSILON,
        "the unfiltered drain must record ALL 60 records, got {recorded}: {stdout}"
    );
    assert!(stdout.contains("\"filter\":null"), "json: {stdout}");
    assert!(stdout.contains("\"gap_markers\":null"), "json: {stdout}");
    assert_eq!(tmp.count_bench_dirs(), 0, "synthetic dir cleaned up");
}

#[test]
fn subject_and_filter_guards_hold_at_the_binary() {
    // The #1126 parse guards, proven at the real binary (exit 1, never a spawned broker): a
    // filter without the multi-subject preload, and --subjects with a pipelined publish shape.
    let out = run_bench(&[
        "--count",
        "10",
        "--mode",
        "subscribe",
        "--filter",
        "bench.s1",
    ]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "--filter without --subjects must be exit 1 (usage)"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("--subjects"), "stderr: {stderr}");
    let out = run_bench(&[
        "--count",
        "10",
        "--mode",
        "publish",
        "--subjects",
        "3",
        "--pubwindow",
        "2",
    ]);
    assert_eq!(
        out.status.code(),
        Some(1),
        "--subjects with a pipelined shape must be exit 1 (usage)"
    );
}

#[test]
fn human_output_describes_the_isolated_target() {
    // Without --json the human view names the isolated synthetic broker and the synthetic group.
    let out = run_bench(&["--count", "50"]);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        stdout.contains("isolated synthetic broker"),
        "stdout: {stdout}"
    );
    assert!(stdout.contains("ironbus-bench-"), "stdout: {stdout}");
    assert!(stdout.contains("fsync cost"), "stdout: {stdout}");
}

/// Others use a live broker, too: before the run, and at the same time.
#[test]
fn a_live_run_counts_its_own_messages_only() {
    struct Ended<'a>(&'a AtomicBool);
    impl Drop for Ended<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    let tmp = PrivateTmp::new();
    // Without a sync for each message, one publisher is faster than a consumer that confirms each one.
    let settings = ["--durability-level", "none", "--async-loss-ack"];
    let broker = Broker::start(&tmp.path().join("data"), &settings);
    let addr = broker.addr();
    let publish = |count: u32, has_ended: &AtomicBool| {
        let mut client = Client::connect(addr).unwrap();
        for _ in 0..count {
            if has_ended.load(Ordering::Relaxed) {
                break;
            }
            client.produce(&message(&[7; 100])).unwrap();
        }
    };
    let has_ended = AtomicBool::new(false);
    let bench = |count: &str, arguments: &str, expected: f64| {
        let mut all = vec!["--count", count, "--json", "--addr", addr];
        all.push("--i-understand-this-is-live");
        all.extend(arguments.split(' '));
        let output = run_bench_in(&tmp, &all);
        let report = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{arguments}: {output:?}");
        assert_eq!(json_number(&report, "produced"), count.parse().ok());
        let recorded = json_number(&report, "recorded");
        assert_eq!(recorded, Some(expected), "{arguments}: {report}");
    };
    publish(500, &has_ended);
    bench("5", "--mode round-trip", 5.0);
    std::thread::scope(|scope| {
        let _ended = Ended(&has_ended);
        let others = scope.spawn(|| publish(1_000_000, &has_ended));
        // Each run has more messages than all runs before it, so it cannot do with theirs.
        bench("10", "--mode round-trip", 10.0);
        bench("20", "--mode subscribe", 20.0);
        bench("40", "--mode subscribe --per-message-ack", 40.0);
        bench("80", "--mode subscribe --consume-tier streaming", 80.0);
        bench(
            "160",
            "--mode subscribe --subjects 2 --filter bench.s0",
            80.0,
        );
        assert!(!others.is_finished(), "the others have stopped publishing");
    });
}
