// SPDX-License-Identifier: MIT OR Apache-2.0
//! The tiny-profile EDGE-BUDGET gate (#118, the last residual now that the #87 `edge-tiny` profile
//! exists). This is the CI gate the issue's final acceptance criterion asks for ("power-loss and
//! RAM-burst tests gate the `tiny` profile in CI"), in the form the task prefers: a Rust integration
//! test that runs in the existing `test` CI matrix, so no new workflow is needed.
//!
//! It boots the REAL `ironbus serve --profile edge-tiny` binary over a real loopback wire socket and
//! a real loopback health socket, produces a small bounded workload, scrapes `GET /metrics`, and
//! asserts the edge-resource metrics are within the DOCUMENTED tiny-profile budget. The boot/scrape
//! mechanics mirror `acceptance.rs` (parse the bound wire and health addresses from the startup
//! stdout lines; the materialized-config line is on STDERR now, #87, so it is captured separately).
//!
//! WHAT THIS GATE PROVES (all CI-runnable, all structural/budget properties, NONE a flaky RSS
//! number):
//!
//! 1. The tiny-profile KNOBS ARE IN EFFECT. The binary's own materialized-config startup line (#87)
//!    reports `profile=edge-tiny` plus every resolved knob; this test asserts the edge-tiny preset
//!    values from `docs/EDGE_CONSTRAINTS.md` section 2 are the effective config (8 MiB segments,
//!    8 / 256 KiB consumer credits, 32 connections, 64 groups, 256 in-flight, `drop-new`, 1024
//!    checkpoint). This is the "the tiny budget is actually applied" half of the gate: a regression
//!    that silently dropped the edge-tiny knobs (or a profile-content drift) fails here.
//!
//! 2. The WRITE-AMPLIFICATION budget holds. `docs/EDGE_CONSTRAINTS.md` (the flash-endurance row)
//!    fixes the edge gate at `>= 4x fails the run`: a design that writes four or more device bytes
//!    per user byte burns out the card. A producer sends 1 MiB in messages of 4 KiB, without waiting for
//!    each of them, and the broker must have written less than four times as much to its disk
//!    (`ironbus_physical_bytes_written`). That counts whole blocks of everything that it writes. So this
//!    would find a broker that syncs again and again, or saves too much beside the messages.
//!
//! 3. The RAM-headroom gauge reports a REAL value. The edge-tiny profile now wires a runtime RAM
//!    ceiling: the `serve` path sets `ram_ceiling_bytes = 64 MiB` for `--profile edge-tiny` (#115),
//!    and the refuse-to-boot RAM guard let the broker start because the worst-case bounded-buffer
//!    footprint the edge-tiny caps imply (~62 MiB) fits under 64 MiB. So `ironbus_ram_headroom_bytes`
//!    reports a REAL `ceiling - RSS` headroom (a non-negative number BELOW the 64 MiB ceiling), NOT
//!    the `-1` UNAVAILABLE sentinel it reported when no ceiling was configured. This test asserts the
//!    gauge is non-negative and under the ceiling. It deliberately does NOT assert a tight RSS
//!    number: a precise on-device RSS-under-64-MiB measurement is DEVICE-ONLY (a shared CI runner's
//!    RSS is meaningless and would flake), so the full RAM-burst-under-ceiling RSS assertion is the
//!    device-only residual, called out below and in the docs.
//!
//! 4. The edge series are PRESENT and BOUNDED. The portable throughput-collapse gauge
//!    (`ironbus_produce_saturated`) reads 0 under this within-budget workload (no shed), and the
//!    opt-in daily-write-budget series are present and off (`ironbus_daily_write_budget_over 0`),
//!    confirming the budget governor is wired but unset by default.
//!
//! A second test does the same with the codec that a broker has if nobody says anything (`lz4`, #439).
//!
//! WHAT THIS GATE DELIBERATELY LEAVES DEVICE-ONLY:
//! - A precise RSS-under-the-64-MiB-ceiling assertion. The guard proves the CONFIGURED CAPS fit (a
//!   provable-from-config property, asserted here via the real headroom value), but a shared CI
//!   runner's measured RSS is not a meaningful or stable edge signal. The RAM-burst RSS-ceiling
//!   measurement is exercised on the reference device under the run discipline (`docs/RAM_BUDGET.md`,
//!   `docs/EDGE_RUN_DISCIPLINE.md`). This test asserts the real headroom and the write-amp + knob
//!   budget that ARE meaningful in CI, so it is neither flaky nor vacuous.
//!
//! `serve` and `/metrics` are Unix-only in v1 (the on-disk store uses positioned IO the Windows path
//! lacks), so the whole gate is gated to Unix. Windows still compiles this file (the `#[cfg(unix)]`
//! leaves an empty module) so the `-D warnings` clean-on-all-targets requirement holds.
#![cfg(unix)]

use ironbus_client::proto::PubBody;
use ironbus_client::publish::Destination;
use ironbus_client::Client;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

/// The freshly-BUILT `ironbus` binary (Cargo sets this for the crate's integration tests). The gate
/// boots THIS artifact, the same binary a release would ship.
const BUILT_BIN: &str = env!("CARGO_BIN_EXE_ironbus");

/// The documented edge write-amplification gate from `docs/EDGE_CONSTRAINTS.md` (the flash-endurance
/// row): a design that writes `>= 4x` device bytes per user byte FAILS on the edge.
const WRITE_AMP_GATE: u64 = 4;

/// What a producer sends to the broker: 1 MiB.
const MESSAGES: usize = 256;
const MESSAGE_BYTES: usize = 4096;

/// The `-1` sentinel `ironbus_ram_headroom_bytes` reports when no RAM ceiling is configured or RSS
/// is unavailable. See `crates/ironbus-server/src/rss.rs`. The edge-tiny serve path now sets a real
/// ceiling, so the gauge reports a real headroom and this is what it must NO LONGER be.
const RAM_HEADROOM_UNAVAILABLE: i64 = -1;

/// The edge-tiny RAM ceiling (#115): `serve --profile edge-tiny` wires `ram_ceiling_bytes = 64 MiB`,
/// so the headroom gauge reports a real `ceiling - RSS` value strictly under this. Mirrors
/// `EDGE_TINY_RAM_CEILING` in `crates/ironbus-cli/src/main.rs`.
const EDGE_TINY_RAM_CEILING: i64 = 64 * 1024 * 1024;

/// Kills and reaps the broker on drop, so a panicking assertion never leaks a serve process.
struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// A self-cleaning scratch directory under the system temp root, unique per run AND per test. The
/// process-wide counter is load-bearing now that this binary holds TWO tests: they start
/// concurrently in one process, so pid + wall-clock nanos alone COLLIDED on a coarse-granularity
/// clock (both tests read the same nanosecond), making the second broker hit the #89 single-broker
/// data-dir lock while the colliding `remove_dir_all` raced the first broker's live data dir.
struct Scratch(std::path::PathBuf);
impl Scratch {
    fn new() -> Self {
        static UNIQUE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "ironbus-edge-tiny-budget-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system time after the epoch")
                .as_nanos(),
            UNIQUE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("create the scratch dir");
        Scratch(p)
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// What a successful `edge-tiny` boot yields: the kill-guard, the bound wire address, the bound
/// health address, and the captured `materialized-config` STDERR line (#87).
struct Booted {
    _guard: ChildGuard,
    wire: String,
    health: String,
    materialized_config: String,
}

/// Boots the REAL `ironbus serve --profile edge-tiny` on ephemeral loopback wire and health ports
/// over `data_dir`, parsing the bound addresses from the startup STDOUT lines and capturing the
/// `materialized-config` line from STDERR (the same boot/parse pattern as `acceptance.rs`; the
/// config line moved to stderr in #87). Fails fast (a bounded recv timeout) if the broker dies
/// before announcing both addresses, so a broken boot is a prompt failure, never a hang.
///
/// `compression` is the `--compression` value to pin, or `None` to pass NO flag at all so the
/// broker runs whatever codec the SHIPPED binary defaults to (the #439 lz4 companion gate boots
/// this way on purpose: it gates the default configuration, not a hand-picked one).
fn boot_edge_tiny(data_dir: &str, compression: Option<&str>) -> Booted {
    let mut args = vec![
        "serve",
        "--profile",
        "edge-tiny",
        "--data-dir",
        data_dir,
        "--addr",
        "127.0.0.1:0",
        "--health-addr",
        "127.0.0.1:0",
    ];
    if let Some(codec) = compression {
        args.extend(["--compression", codec]);
    }
    let mut child = Command::new(BUILT_BIN)
        .args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn ironbus serve --profile edge-tiny");

    // Drain STDOUT on a thread, forwarding the startup lines (the "listening on" wire line and the
    // "health endpoints on" line). A few extra lines are forwarded to absorb any future startup line.
    let stdout = child.stdout.take().expect("piped stdout");
    let (otx, orx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stdout);
        for _ in 0..8 {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            if otx.send(line).is_err() {
                break;
            }
        }
    });

    // Drain STDERR on a thread, capturing the `materialized-config` line (#87). Kept separate so a
    // consumer that stops reading stdout after the startup lines never SIGPIPEs the broker.
    let stderr = child.stderr.take().expect("piped stderr");
    let (etx, erx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        for _ in 0..8 {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            if line.contains("materialized-config") && etx.send(line).is_err() {
                break;
            }
        }
    });

    let guard = ChildGuard(child);

    // Read startup lines until BOTH the wire and health addresses are seen (the #87 config line is on
    // stderr, so it never sits between these two on stdout, but loop until both are bound regardless).
    let mut wire = None;
    let mut health = None;
    while wire.is_none() || health.is_none() {
        let Ok(line) = orx.recv_timeout(Duration::from_secs(10)) else {
            break;
        };
        if let Some(addr) = line
            .split("listening on ")
            .nth(1)
            .and_then(|rest| rest.split(',').next())
            .map(str::trim)
        {
            wire = Some(addr.to_string());
        } else if let Some(addr) = line
            .split("health endpoints on ")
            .nth(1)
            .and_then(|rest| rest.split(' ').next())
            .map(str::trim)
        {
            health = Some(addr.to_string());
        }
    }
    let (Some(wire), Some(health)) = (wire, health) else {
        panic!("edge-tiny broker did not announce both wire and health addresses before timeout");
    };

    // The materialized-config line is emitted right after the listen line, so it is available by now;
    // give the stderr drain a brief bounded window to deliver it.
    let materialized_config = erx
        .recv_timeout(Duration::from_secs(10))
        .expect("edge-tiny broker logs its materialized-config line on stderr")
        .trim()
        .to_string();

    Booted {
        _guard: guard,
        wire,
        health,
        materialized_config,
    }
}

/// Publishes the messages without waiting for each of them. They have text that a compression makes much smaller.
fn publish_messages(wire: &str) {
    let text = r#"{"device":"pump-7","temperature":21.5,"pressure":1.02,"state":"running"} "#;
    let payload: Vec<u8> = text.bytes().cycle().take(MESSAGE_BYTES).collect();
    let message = PubBody {
        payload: &payload,
        flags: 0,
        timestamp_ms: 0,
        key: b"",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
    };
    let mut client = Client::connect(wire).unwrap();
    let messages = vec![(Destination::Stream(""), message); MESSAGES];
    let results = client.publish_window(&messages).unwrap();
    assert_eq!(results.iter().flatten().count(), MESSAGES);
}

/// Checks how much the broker has written for these messages, and returns how much of it are the messages.
fn check_what_was_written(metrics: &str) -> u64 {
    let [sent, logical, physical] = [
        "ironbus_produced_bytes_total",
        "ironbus_logical_bytes_written",
        "ironbus_physical_bytes_written",
    ]
    .map(|name| metric_u64(metrics, name).unwrap());
    eprintln!("[edge-tiny-budget] sent={sent} logical={logical} physical={physical}");
    assert_eq!(sent, (MESSAGES * MESSAGE_BYTES) as u64);
    assert!(0 < logical && logical < physical, "{metrics}");
    assert!(
        physical < WRITE_AMP_GATE * sent,
        "the broker has written {physical} bytes for {sent} bytes of messages: {metrics}"
    );
    let thousandths = (physical * 1000 + logical / 2) / logical;
    let ratio = format!("{}.{:03}", thousandths / 1000, thousandths % 1000);
    let shown = metric_raw(metrics, "ironbus_write_amp_ratio");
    assert_eq!(shown, Some(&*ratio));
    logical
}

/// A minimal blocking HTTP/1.0 GET against a loopback health `addr`, retrying a just-spawned health
/// thread, used to read the broker's `/metrics`. Bounded retries + a read timeout keep it from
/// hanging on a dead endpoint.
fn http_get(addr: &str, path: &str) -> String {
    for _ in 0..40 {
        if let Ok(body) = http_get_once(addr, path) {
            if !body.is_empty() {
                return body;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("health endpoint {addr} did not answer GET {path} in time");
}

fn http_get_once(addr: &str, path: &str) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(addr)?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    write!(
        stream,
        "GET {path} HTTP/1.0\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )?;
    let mut body = String::new();
    stream.read_to_string(&mut body)?;
    Ok(body)
}

/// Reads a single Prometheus sample by EXACT line key (`<key> <value>`), skipping `# HELP`/`# TYPE`,
/// returning the raw value token (so the caller can parse it as the right numeric type).
fn metric_raw<'a>(body: &'a str, key: &str) -> Option<&'a str> {
    let prefix = format!("{key} ");
    body.lines().find_map(|line| {
        let line = line.trim();
        if line.starts_with('#') {
            return None;
        }
        line.strip_prefix(&prefix)
            .and_then(|rest| rest.split_whitespace().next())
    })
}

/// A `u64` counter/gauge sample.
fn metric_u64(body: &str, key: &str) -> Option<u64> {
    metric_raw(body, key).and_then(|v| v.parse().ok())
}

/// An `i64` gauge sample (the `ram_headroom` gauge can be the `-1` sentinel).
fn metric_i64(body: &str, key: &str) -> Option<i64> {
    metric_raw(body, key).and_then(|v| v.parse().ok())
}

/// Reads one `key=value` field out of the `materialized-config` line, returning the value token.
fn config_field<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_whitespace().find_map(|tok| {
        tok.split_once('=')
            .filter(|(k, _)| *k == key)
            .map(|(_, v)| v)
    })
}

/// Asserts a `materialized-config` field equals the expected edge-tiny preset value.
fn assert_config(line: &str, key: &str, want: &str) {
    let got = config_field(line, key)
        .unwrap_or_else(|| panic!("materialized-config is missing {key}: {line}"));
    assert_eq!(
        got, want,
        "edge-tiny preset {key} must be {want}, materialized-config reports {got}: {line}"
    );
}

/// THE tiny-profile edge-budget CI gate (#118). Boots `serve --profile edge-tiny`, runs a bounded
/// workload, scrapes `/metrics`, and asserts the documented tiny-profile edge-budget properties.
#[test]
fn edge_tiny_profile_is_within_the_documented_edge_budget() {
    let scratch = Scratch::new();
    let data_dir = scratch
        .0
        .join("data")
        .to_str()
        .expect("utf8 data dir")
        .to_string();

    let booted = boot_edge_tiny(&data_dir, Some("none"));

    // ====================================================================================
    // PROPERTY 1: the tiny-profile KNOBS ARE IN EFFECT (the budget is actually applied).
    // The binary's own #87 materialized-config line reports the EFFECTIVE config; assert the
    // edge-tiny preset from docs/EDGE_CONSTRAINTS.md section 2. A profile-content drift or a
    // dropped edge-tiny knob fails HERE, before any metric is read.
    // ====================================================================================
    let cfg = &booted.materialized_config;
    assert_config(cfg, "profile", "edge-tiny");
    assert_config(cfg, "max_segment_bytes", "8388608"); // 8 MiB, erase-block-friendly
    assert_config(cfg, "consumer_credit", "8");
    assert_config(cfg, "consumer_credit_bytes", "262144"); // 256 KiB, the firm RAM bound
    assert_config(cfg, "max_connections", "32");
    assert_config(cfg, "max_groups", "64");
    assert_config(cfg, "max_in_flight", "256");
    assert_config(cfg, "disk_full_policy", "drop-new"); // brownout-friendly shed
    assert_config(cfg, "checkpoint_interval", "1024");
    assert_config(cfg, "ram_ceiling_bytes", "67108864"); // 64 MiB, the refuse-to-boot RAM guard (#115)

    // ====================================================================================
    // PROPERTY 2: the WRITE-AMPLIFICATION budget holds (the documented `>= 4x fails` edge gate).
    // ====================================================================================
    publish_messages(&booted.wire);
    let metrics = http_get(&booted.health, "/metrics");
    let logical = check_what_was_written(&metrics);
    assert_eq!(logical, (MESSAGES * MESSAGE_BYTES) as u64);

    // ====================================================================================
    // PROPERTY 3: the RAM-headroom gauge reports a REAL value (#115). The edge-tiny serve path now
    // wires a 64 MiB ram_ceiling_bytes and the refuse-to-boot guard let the broker start (the
    // edge-tiny caps' worst-case bounded-buffer footprint, ~62 MiB, fits under 64 MiB), so
    // ram_headroom is a real `ceiling - RSS`: NON-NEGATIVE (so NOT the -1 sentinel) and strictly
    // BELOW the 64 MiB ceiling (RSS is non-zero). We deliberately do NOT assert a tight RSS number:
    // a precise RSS-under-64-MiB measurement is DEVICE-ONLY (a shared CI runner's RSS would flake).
    // This is the honest, non-flaky form: the guard's provable-from-config fit is asserted, the live
    // RSS magnitude is left to the device residual.
    // ====================================================================================
    let headroom = metric_i64(&metrics, "ironbus_ram_headroom_bytes")
        .expect("/metrics exposes ironbus_ram_headroom_bytes");
    assert_ne!(
        headroom, RAM_HEADROOM_UNAVAILABLE,
        "with the edge-tiny 64 MiB RAM ceiling configured, ram_headroom reports a REAL value, NOT \
         the -1 unavailable sentinel: {metrics}"
    );
    assert!(
        headroom >= 0,
        "a real headroom is never negative (the -1 sentinel was ruled out above): got {headroom}: {metrics}"
    );
    assert!(
        headroom < EDGE_TINY_RAM_CEILING,
        "headroom (ceiling - RSS) is strictly under the 64 MiB ceiling because RSS is non-zero: \
         got {headroom}, ceiling {EDGE_TINY_RAM_CEILING}: {metrics}"
    );

    // ====================================================================================
    // PROPERTY 4: the edge series are PRESENT and BOUNDED. The within-budget workload shed nothing,
    // so the portable throughput-collapse gauge reads 0; the opt-in daily-write-budget governor is
    // wired but unset by default (over = 0). These confirm the edge observability surface is live
    // under edge-tiny and bounded (not firing) for a healthy within-budget broker.
    // ====================================================================================
    let saturated = metric_u64(&metrics, "ironbus_produce_saturated")
        .expect("/metrics exposes ironbus_produce_saturated");
    assert_eq!(
        saturated, 0,
        "the within-budget workload shed nothing, so the throughput-collapse gauge is 0: {metrics}"
    );
    let budget_over = metric_u64(&metrics, "ironbus_daily_write_budget_over")
        .expect("/metrics exposes ironbus_daily_write_budget_over");
    assert_eq!(
        budget_over, 0,
        "the daily write budget is unset by default, so the over-budget gauge is 0: {metrics}"
    );
}

/// The same with the codec that a broker has if nobody says anything (`lz4`, ADR-0003, #439).
#[test]
fn edge_tiny_write_amp_is_bounded_under_the_shipped_default_lz4_codec() {
    let scratch = Scratch::new();
    let data_dir = scratch
        .0
        .join("data")
        .to_str()
        .expect("utf8 data dir")
        .to_string();

    // NO --compression flag: this gate exercises the DEFAULT the shipped binary boots with.
    let booted = boot_edge_tiny(&data_dir, None);

    assert_config(&booted.materialized_config, "compression", "lz4");
    publish_messages(&booted.wire);
    let metrics = http_get(&booted.health, "/metrics");
    let logical = check_what_was_written(&metrics);
    assert!(logical < (MESSAGES * MESSAGE_BYTES / 10) as u64);
}
