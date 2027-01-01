// SPDX-License-Identifier: MIT OR Apache-2.0
//! End-to-end proof for the atomic in-place upgrade/rollback and the `migrate` format gate (#104).
//!
//! These drive the REAL `ironbus` binary (the same artifact a release ships) over real files, in
//! the style of `installer_verify.rs` and `acceptance.rs`, so the product invariants are proved on
//! the shipped surface, not only on the library's unit tests:
//!
//! - `upgrade` swaps an already-verified new binary over the live one and retains the prior binary
//!   as `<dest>.prev` (committed only AFTER the single atomic swap, so a failed swap leaves the
//!   destination and any pre-existing `.prev` untouched, #421; a byte-identical re-run is a no-op
//!   touching neither, #422), and `rollback` restores it; the start-attempt counter
//!   (`record-start`) drives the fall-back-after-N decision.
//! - `migrate` says whether this version can read everything in a data directory.
//!
//! The on-disk verbs are Unix-only in v1 (the storage uses positioned IO the Windows path lacks),
//! so the whole file is gated to Unix, matching `serve`/`peek`/`dump`.
#![cfg(unix)]

mod broker;
mod commands;

use broker::{message, Broker};
use commands::{fails, ironbus, ORDERS};
use ironbus_core::format::SEGMENT_HEADER_CRC_RANGE;
use ironbus_storage::fs::StdFs;
use ironbus_storage::layout::mark_unfinished_restore;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

/// The freshly-built `ironbus` binary under test (cargo sets this for an integration test).
const BUILT_BIN: &str = env!("CARGO_BIN_EXE_ironbus");

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// A unique scratch directory under the system temp dir, created fresh and removed on drop.
struct Scratch(PathBuf);
impl Scratch {
    fn new(tag: &str) -> Self {
        let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
        let p = std::env::temp_dir().join(format!(
            "ironbus-upgrade-it-{tag}-{}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        Scratch(p)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Runs `ironbus <args...>` and returns (`exit_code`, stdout, stderr).
fn run_ironbus(args: &[&str]) -> (i32, String, String) {
    run_ironbus_env(args, &[])
}

/// Like [`run_ironbus`] but with extra environment variables set ON THE CHILD process only (so a
/// test-only failpoint can be armed without mutating this multi-threaded test process's env).
fn run_ironbus_env(args: &[&str], env: &[(&str, &str)]) -> (i32, String, String) {
    let mut cmd = Command::new(BUILT_BIN);
    cmd.args(args);
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = cmd.output().expect("failed to run the ironbus binary");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

// --- upgrade / rollback / fall-back-counter over the real binary --------------------------------

#[test]
fn upgrade_retains_prev_and_rollback_restores_it() {
    // The core lifecycle (#104): `ironbus upgrade` swaps a (stand-in) verified new binary over the
    // live one and retains the prior bytes as `<dest>.prev`; `ironbus rollback` restores them. The
    // live binary is NEVER overwritten in place (atomic rename), so a power cut mid-upgrade keeps
    // either the old or the new binary intact.
    let scr = Scratch::new("lifecycle");
    let dest = scr.path().join("ironbus");
    let prev = scr.path().join("ironbus.prev");

    // A prior install: bytes already at the destination.
    let old = b"ironbus v1 (prior installed bytes)";
    std::fs::write(&dest, old).unwrap();

    // The "verified new binary" the installer would have downloaded and checked. upgrade is the
    // post-verify atomic swap, so a script stands in for the verified download here.
    let new = version("v2 (the upgrade)");
    let staged = scr.path().join("staged-new");
    std::fs::write(&staged, &new).unwrap();

    let (code, out, err) = run_ironbus(&[
        "upgrade",
        "--new-binary",
        staged.to_str().unwrap(),
        "--dest",
        dest.to_str().unwrap(),
    ]);
    assert_eq!(code, 0, "upgrade must succeed (stdout={out} stderr={err})");
    assert_eq!(
        std::fs::read_to_string(&dest).unwrap(),
        new,
        "the new binary is installed"
    );
    assert_eq!(
        std::fs::read(&prev).unwrap(),
        old,
        "the prior binary is retained verbatim as ironbus.prev (the rollback copy)"
    );

    // Roll back: the retained prior bytes come back over the destination.
    let (code, out, err) = run_ironbus(&["rollback", "--dest", dest.to_str().unwrap()]);
    assert_eq!(code, 0, "rollback must succeed (stdout={out} stderr={err})");
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        old,
        "rollback restored the prior known-good bytes over the destination"
    );
}

#[test]
fn a_fresh_upgrade_creates_no_prev() {
    // A fresh install (nothing at the destination) must not fabricate a `.prev`.
    let scr = Scratch::new("freshit");
    let dest = scr.path().join("ironbus");
    let prev = scr.path().join("ironbus.prev");

    let new = version("v1 (first install)");
    let staged = scr.path().join("staged");
    std::fs::write(&staged, &new).unwrap();

    let (code, _o, err) = run_ironbus(&[
        "upgrade",
        "--new-binary",
        staged.to_str().unwrap(),
        "--dest",
        dest.to_str().unwrap(),
    ]);
    assert_eq!(code, 0, "fresh upgrade must succeed (stderr={err})");
    assert_eq!(std::fs::read_to_string(&dest).unwrap(), new);
    assert!(!prev.exists(), "a fresh install creates no ironbus.prev");
}

#[test]
fn a_same_version_upgrade_is_a_noop_that_preserves_prev() {
    // SAME-VERSION GUARD (#422) over the real verb, the twin of the installer's: `ironbus upgrade`
    // with a new binary byte-identical to the live one is a no-op SUCCESS that touches NOTHING:
    // not the live binary, not `ironbus.prev` (clobbering it would replace the only rollback copy
    // with bytes identical to the live binary), and not the start-attempt counter (a no-op re-run
    // must not clear the failure budget of a binary that may be mid-failure-streak).
    let scr = Scratch::new("same-version-it");
    let dest = scr.path().join("ironbus");
    let prev = scr.path().join("ironbus.prev");
    let counter = scr.path().join(".ironbus-start-attempts");
    let v1 = b"ironbus v1 (the rollback copy)";
    let v2 = b"ironbus v2 (the live binary)";
    std::fs::write(&dest, v2).unwrap();
    std::fs::write(&prev, v1).unwrap();
    std::fs::write(&counter, "2").unwrap();

    let staged = scr.path().join("staged-v2-again");
    std::fs::write(&staged, v2).unwrap();
    let (code, out, err) = run_ironbus(&[
        "upgrade",
        "--new-binary",
        staged.to_str().unwrap(),
        "--dest",
        dest.to_str().unwrap(),
    ]);
    assert_eq!(
        code, 0,
        "a same-version upgrade is a no-op SUCCESS (stdout={out} stderr={err})"
    );
    assert!(
        out.contains("nothing to do"),
        "the no-op is reported, not silently absorbed (got: {out})"
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        v2,
        "the live binary is unchanged"
    );
    assert_eq!(
        std::fs::read(&prev).unwrap(),
        v1,
        "a same-version upgrade MUST NOT clobber ironbus.prev (#422)"
    );
    assert_eq!(
        std::fs::read_to_string(&counter).unwrap(),
        "2",
        "a same-version no-op leaves the failure budget untouched"
    );
}

#[test]
fn a_failed_final_rename_leaves_dest_present_and_the_old_prev_intact() {
    // THE #421 ORDERING TEETH over the real verb: the pre-fix `atomic_swap_with_prev` retained the
    // live binary by RENAME before the final rename, so a failed final rename stranded the host
    // with NO binary at the destination (and the retention had clobbered any pre-existing good
    // `.prev`). With copy-based retention staged until the swap succeeds, a failed final rename
    // leaves BOTH the destination AND the old rollback copy byte-identical to before, with no
    // staging temps left behind. The failure is forced exactly at the final rename via the
    // debug-build-only IRONBUS_TEST_FAIL_FINAL_RENAME failpoint (set on the child process only).
    if !cfg!(debug_assertions) {
        // The failpoint is compiled out of release builds, so the failure cannot be injected there;
        // the contract is still proved by every debug CI run of this test.
        return;
    }
    let scr = Scratch::new("failed-final-rename-it");
    let dest = scr.path().join("ironbus");
    let prev = scr.path().join("ironbus.prev");
    let v1 = b"ironbus v1 (the prior known-good rollback copy)";
    let v2 = b"ironbus v2 (the live binary)";
    std::fs::write(&dest, v2).unwrap();
    std::fs::write(&prev, v1).unwrap();
    let staged = scr.path().join("staged-v3");
    std::fs::write(&staged, version("v3 (the upgrade that fails to land)")).unwrap();

    let (code, _out, err) = run_ironbus_env(
        &[
            "upgrade",
            "--new-binary",
            staged.to_str().unwrap(),
            "--dest",
            dest.to_str().unwrap(),
        ],
        &[("IRONBUS_TEST_FAIL_FINAL_RENAME", "1")],
    );
    assert_eq!(
        code, 70,
        "an IO fault at the final rename is the frozen internal exit code (stderr={err})"
    );
    assert!(
        err.contains("installing to"),
        "the error names the failing step (stderr={err})"
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        v2,
        "the live binary is byte-identical to before the failed rename (the host is never \
         stranded without a binary, #421)"
    );
    assert_eq!(
        std::fs::read(&prev).unwrap(),
        v1,
        "the PRE-EXISTING rollback copy is byte-identical to before (never clobbered by a failed \
         install, #421)"
    );
    let leftovers: Vec<String> = std::fs::read_dir(scr.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n != "ironbus" && n != "ironbus.prev" && n != "staged-v3")
        .collect();
    assert!(
        leftovers.is_empty(),
        "no staging temps survive a failed final rename: {leftovers:?}"
    );
}

#[test]
fn the_fall_back_counter_reaches_the_threshold_after_n_failed_starts() {
    // The fall-back-after-N decision (#104), driven through the real `record-start` verb the
    // systemd unit calls: with a `.prev` present and the default N=3, the third failed start
    // reports that the fall-back threshold is reached; a healthy `--ok` clears the budget.
    let scr = Scratch::new("counter");
    let dest = scr.path().join("ironbus");
    std::fs::write(&dest, b"new (failing) binary").unwrap();
    std::fs::write(scr.path().join("ironbus.prev"), b"old known-good binary").unwrap();

    // Below the threshold: no fall-back yet.
    for n in 1..=2 {
        let (code, out, _e) =
            run_ironbus(&["record-start", "--dest", dest.to_str().unwrap(), "--failed"]);
        assert_eq!(code, 0);
        assert!(
            out.contains(&format!("failed start {n}/3")) && out.contains("no fall-back yet"),
            "below the threshold reports no fall-back (got: {out})"
        );
    }
    // The third failed start: the threshold is reached and a .prev exists, so it instructs rollback.
    let (code, out, _e) =
        run_ironbus(&["record-start", "--dest", dest.to_str().unwrap(), "--failed"]);
    assert_eq!(code, 0);
    assert!(
        out.contains("failed start 3/3") && out.contains("fall-back threshold reached"),
        "the third failed start reaches the fall-back threshold (got: {out})"
    );

    // A healthy start clears the budget back to a clean slate.
    let (code, out, _e) = run_ironbus(&["record-start", "--dest", dest.to_str().unwrap(), "--ok"]);
    assert_eq!(code, 0);
    assert!(out.contains("start counter cleared"), "got: {out}");
    let (_c, out, _e) =
        run_ironbus(&["record-start", "--dest", dest.to_str().unwrap(), "--failed"]);
    assert!(
        out.contains("failed start 1/3"),
        "the counter restarted from 1 after a healthy start (got: {out})"
    );
}

/// Writes an executable file. Not in this process: another test could start a program meanwhile, which would have the file open for
/// writing, and then Linux runs it for nobody.
fn install(path: &Path, content: &str) {
    let script = r#"printf %s "$1" > "$0" && chmod 755 "$0""#;
    let status = Command::new("/bin/sh")
        .arg("-c")
        .arg(script)
        .arg(path)
        .arg(content)
        .status();
    assert!(status.unwrap().success());
}

/// A version of IronBus. It leaves everything to the program that is tested, but its bytes are its own.
fn version(name: &str) -> String {
    format!("#!/bin/sh\n# {name}\nexec '{BUILT_BIN}' \"$@\"\n")
}

/// The number of a process that has ended.
fn ended_process() -> u32 {
    let mut child = Command::new("true").spawn().unwrap();
    assert!(child.wait().unwrap().success());
    child.id()
}

/// Runs the line of the packaged systemd unit that begins with `hook`, as systemd would do it, with what systemd puts into these
/// variables. Returns whether it has succeeded, and what it printed.
fn unit_line(hook: &str, dest: &Path, variables: &[(&str, &str)]) -> (bool, String) {
    let unit =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packaging/systemd/ironbus.service");
    let unit = std::fs::read_to_string(unit).unwrap();
    let line = unit.lines().find_map(|line| line.strip_prefix(hook));
    let script = line.and_then(|line| line.strip_prefix("+/bin/sh -c '")?.strip_suffix('\''));
    let dest = dest.to_str().unwrap();
    let mut script = script.expect(hook).replace("/usr/bin/ironbus", dest);
    for (name, value) in variables.iter().chain([&("IRONBUS_BIN", dest)]) {
        script = script.replace(&format!("${{{name}}}"), value);
    }
    let out = Command::new("/bin/sh")
        .args(["-c", &script.replace("$$", "$")])
        .envs(variables.iter().copied())
        .env("IRONBUS_STARTUP_GRACE_SEC", "0")
        .output()
        .unwrap();
    let printed = [out.stdout, out.stderr].concat();
    (
        out.status.success(),
        String::from_utf8_lossy(&printed).into_owned(),
    )
}

/// What the unit does before a start. Returns whether it has taken the old version back.
fn unit_rolls_back(dest: &Path) -> bool {
    let before = std::fs::read(dest).unwrap();
    let (works, printed) = unit_line("ExecStartPre=", dest, &[]);
    assert!(works, "{printed}");
    std::fs::read(dest).unwrap() != before
}

/// What the unit does when the service has ended with this result, and the broker with this status. Returns what it printed.
fn unit_stops(dest: &Path, result: &str, status: &str) -> String {
    let variables = [("SERVICE_RESULT", result), ("EXIT_STATUS", status)];
    let (works, printed) = unit_line("ExecStopPost=", dest, &variables);
    assert!(works, "{printed}");
    printed
}

/// A broker that ends soon after its start. systemd goes on with the line for a healthy start nevertheless, and then runs the one
/// for the end.
fn unit_start_fails(dest: &Path) {
    let broker = ended_process().to_string();
    let (_, printed) = unit_line("ExecStartPost=", dest, &[("MAINPID", &broker)]);
    assert!(!printed.contains("healthy start: "), "{printed}");
    unit_stops(dest, "exit-code", "1");
}

/// A broker that stays.
fn unit_start_works(dest: &Path) {
    let broker = std::process::id().to_string();
    let (works, printed) = unit_line("ExecStartPost=", dest, &[("MAINPID", &broker)]);
    assert!(works, "{printed}");
}

/// The new version may not even run, for example because it is for another kind of processor.
#[test]
fn the_unit_takes_the_old_version_back_after_three_failed_starts() {
    for new in [version("new"), "not a program".to_string(), String::new()] {
        let scr = Scratch::new("unit-3fail");
        let dest = scr.path().join("ironbus");
        install(&dest, &new);
        install(&scr.path().join("ironbus.prev"), &version("old"));
        for _ in 0..3 {
            assert!(!unit_rolls_back(&dest), "too early for {new:?}");
            unit_start_fails(&dest);
        }
        assert!(unit_rolls_back(&dest), "never for {new:?}");
        assert_eq!(std::fs::read_to_string(&dest).unwrap(), version("old"));
        // That was the only way back.
        for _ in 0..4 {
            unit_start_fails(&dest);
            assert!(!unit_rolls_back(&dest));
        }
    }
}

#[test]
fn a_healthy_start_and_a_normal_stop_do_not_count_as_failed_starts() {
    let scr = Scratch::new("unit-reset");
    let dest = scr.path().join("ironbus");
    install(&dest, &version("new"));
    install(&scr.path().join("ironbus.prev"), &version("old"));
    for _ in 0..2 {
        unit_start_fails(&dest);
    }
    // Somebody has stopped the broker, in the last two cases so soon that systemd has to stop the line for a healthy start, too.
    for (result, status) in [
        ("success", "0"),
        ("success", "TERM"),
        ("signal", "0"),
        ("signal", "TERM"),
    ] {
        let printed = unit_stops(&dest, result, status);
        assert!(
            !printed.contains("failed start 3/3"),
            "{result} {status}: {printed}"
        );
        assert!(!unit_rolls_back(&dest));
    }
    unit_start_works(&dest);
    for (result, status) in [
        ("signal", "KILL"),
        ("exit-code", "203"),
        ("core-dump", "ABRT"),
    ] {
        let printed = unit_stops(&dest, result, status);
        assert!(
            printed.starts_with("failed start "),
            "{result} {status}: {printed}"
        );
    }
    let (_, printed, _) =
        run_ironbus(&["record-start", "--dest", dest.to_str().unwrap(), "--check"]);
    assert!(
        printed.starts_with("failed start 3/3: no fall-back, because "),
        "{printed}"
    );
    // After a power failure, the next start only looks.
    for _ in 0..10 {
        assert!(!unit_rolls_back(&dest));
    }
}

#[test]
fn unit_wiring_a_version_that_has_run_well_stays() {
    let scr = Scratch::new("unit-stays");
    let dest = scr.path().join("ironbus");
    let new = scr.path().join("new");
    install(&dest, &version("old"));
    install(&new, &version("new"));
    let there = || std::fs::read_to_string(&dest).unwrap();
    let [dest_text, new_text] = [&dest, &new].map(|path| path.to_str().unwrap());
    let upgrade = ["upgrade", "--new-binary", new_text, "--dest", dest_text];
    let fail_three_times = || {
        for _ in 0..3 {
            assert!(!unit_rolls_back(&dest));
            unit_start_fails(&dest);
        }
    };
    unit_start_works(&dest);
    // An upgrade that never comes up is undone.
    assert_eq!(run_ironbus(&upgrade).0, 0);
    fail_three_times();
    assert!(unit_rolls_back(&dest));
    assert_eq!(there(), version("old"));
    // One that has come up stays, whatever happens later.
    assert_eq!(run_ironbus(&upgrade).0, 0);
    unit_start_works(&dest);
    fail_three_times();
    assert!(!unit_rolls_back(&dest));
    let (code, printed, _) = run_ironbus(&["record-start", "--dest", dest_text, "--check"]);
    assert_eq!(code, 0);
    let expected = format!(
        "failed start 3/3: no fall-back, because {dest_text} has come up well before; its output says \
         what is wrong now\n"
    );
    assert_eq!(printed, expected);
    // Somebody can still take the old one back.
    assert_eq!(run_ironbus(&["rollback", "--dest", dest_text]).0, 0);
    assert_eq!(there(), version("old"));
}

/// systemd goes on with the line for a healthy start when the broker ends, so the command looks itself whether it is still there.
#[test]
fn a_start_is_not_healthy_if_the_broker_has_ended() {
    let scr = Scratch::new("ended");
    let dest = scr.path().join("ironbus");
    install(&dest, &version("new"));
    let dest = dest.to_str().unwrap();
    let record = |mode, broker: &str| {
        run_ironbus_env(
            &["record-start", "--dest", dest, mode],
            &[("MAINPID", broker)],
        )
    };
    assert_eq!(record("--failed", "").0, 0);
    let ended = ended_process().to_string();
    let (code, printed, complaint) = record("--ok", &ended);
    assert_eq!((code, printed.as_str()), (70, ""));
    assert!(
        complaint.contains(&format!("the broker (process {ended}) has ended already")),
        "{complaint}"
    );
    assert_eq!(
        record("--check", "").1,
        "failed start 1/3: no fall-back yet\n"
    );
    for broker in [
        std::process::id().to_string().as_str(),
        "",
        "no number",
        "0",
        "-1",
    ] {
        assert_eq!(record("--failed", "").0, 0);
        assert_eq!(
            record("--ok", broker).1,
            "healthy start: start counter cleared\n",
            "{broker:?}"
        );
        assert!(record("--check", "").1.starts_with("failed start 0/3"));
    }
}

#[test]
fn an_upgrade_to_something_that_does_not_work_changes_nothing() {
    let scr = Scratch::new("does-not-work");
    let dir = scr.path();
    let dest = dir.join("ironbus");
    for (new, reason) in [
        ("#!/no/such/shell\n", "No such file or directory"),
        (
            "#!/bin/sh\nexit 3\n",
            "it cannot even print its version (exit status: 3)",
        ),
        (
            "#!/bin/sh\nkill -9 $$\n",
            "it cannot even print its version (signal: 9",
        ),
        (
            "#!/bin/sh\necho nginx 1.31\n",
            "it does not say that it is IronBus",
        ),
        (
            "#!/bin/sh\nprintf iron\n",
            "it does not say that it is IronBus",
        ),
        ("#!/bin/sh\n", "it does not say that it is IronBus"),
        ("\u{1}\u{2} not a program", ""),
    ] {
        install(&dest, &version("old"));
        install(&dir.join("ironbus.prev"), &version("older"));
        std::fs::write(dir.join(".ironbus-start-attempts"), "2").unwrap();
        std::fs::write(dir.join("new"), new).unwrap();
        let files = || {
            let files = std::fs::read_dir(dir)
                .unwrap()
                .map(|entry| entry.unwrap().path());
            let mut files: Vec<_> = files
                .map(|path| (std::fs::read(&path).unwrap(), path))
                .collect();
            files.sort();
            files
        };
        let before = files();
        let [dest, new_binary] =
            [&dest, &dir.join("new")].map(|path| path.to_str().unwrap().to_string());
        let (code, printed, complaint) =
            run_ironbus(&["upgrade", "--new-binary", &new_binary, "--dest", &dest]);
        assert_eq!((code, printed.as_str()), (1, ""), "{new:?}: {complaint}");
        let expected = format!("{new_binary} does not work on this machine: {reason}");
        assert!(complaint.contains(&expected), "{new:?}: {complaint}");
        assert!(
            complaint.contains(". Nothing has changed"),
            "{new:?}: {complaint}"
        );
        assert!(files() == before, "{new:?}");
    }
}

// --- #420: the packaged unit file's privileged-helper wiring ------------------------------------

#[test]
fn the_packaged_unit_keeps_the_privileged_helper_wiring() {
    // The root cause of #420 was that NOTHING asserted the shipped unit's content: dropping a `+`
    // Exec prefix re-ships the fleet-wide healthy-broker kill loop (the EROFS-failed ExecStartPost
    // makes systemd kill a HEALTHY broker at the end of the grace window, and Restart=on-failure
    // with the rate limiter disabled retries forever), and no compile, unit-test, or release gate
    // catches it. So this test pins the unit file's load-bearing lines: the three lifecycle helpers
    // run privileged (`+`), the broker itself does NOT, and the directives the fall-back-after-N
    // design leans on are present.
    let unit_path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packaging/systemd/ironbus.service");
    let unit = std::fs::read_to_string(&unit_path).unwrap_or_else(|e| {
        panic!(
            "the packaged unit must exist at {}: {e}",
            unit_path.display()
        )
    });

    // (a) Each lifecycle hook appears EXACTLY once (the counter means "consecutive genuinely-failed
    // starts" only if each hook has ONE job) and runs with the `+` full-privilege prefix.
    for hook in ["ExecStartPre=", "ExecStartPost=", "ExecStopPost="] {
        let values: Vec<&str> = unit.lines().filter_map(|l| l.strip_prefix(hook)).collect();
        assert_eq!(
            values.len(),
            1,
            "{hook} must appear exactly once in the packaged unit, got {values:?}"
        );
        assert!(
            values[0].starts_with("+/bin/sh"),
            "{hook} must run privileged via `+/bin/sh` (#420): a dropped `+` makes every counter \
             write fail with EROFS under ProtectSystem=strict and re-ships the healthy-broker \
             kill loop (got: {hook}{})",
            values[0]
        );
    }

    // (b) The broker itself stays fully sandboxed: no `+` on ExecStart. (strip_prefix("ExecStart=")
    // cannot match the Pre/Post hook lines above, whose prefix continues with "Pre="/"Post=".)
    let exec_start: Vec<&str> = unit
        .lines()
        .filter_map(|l| l.strip_prefix("ExecStart="))
        .collect();
    assert_eq!(
        exec_start.len(),
        1,
        "the packaged unit must hold exactly one ExecStart=, got {exec_start:?}"
    );
    assert!(
        !exec_start[0].starts_with('+'),
        "ExecStart (the broker) must NOT carry the `+` prefix; the sandbox exemption is for the \
         three helpers only (got: ExecStart={})",
        exec_start[0]
    );

    // (c) The directives the fall-back-after-N design leans on. Losing any of these silently
    // changes the failure semantics the unit-wiring lifecycle tests above prove.
    for line in [
        "StartLimitIntervalSec=0",
        "Restart=on-failure",
        "ProtectSystem=strict",
        "User=ironbus",
    ] {
        assert!(
            unit.lines().any(|l| l.trim() == line),
            "the packaged unit must keep `{line}` (the fall-back-after-N design depends on it)"
        );
    }
}

// --- #348: two-rename re-entry window, over the real binary -------------------------------------

/// The fingerprint the CLI records for the known-bad guard: `"<crc32c hex>-<len>"`. Kept in lockstep
/// with `upgrade::fingerprint_bytes`; the integration test recomputes it to assert the guard file.
fn known_bad_fingerprint(bytes: &[u8]) -> String {
    format!("{:08x}-{}", crc32c::crc32c(bytes), bytes.len())
}

#[test]
fn a_power_cut_between_the_renames_never_promotes_the_bad_binary_over_the_real_binary() {
    // #348 over the SHIPPED verbs: drive `record-start --failed` to the cap (which records the
    // known-bad guard), then reproduce the EXACT on-disk state a power cut between the two rollback
    // renames leaves (dest holding nothing useful, `ironbus.prev` holding the BAD bytes), then run
    // the real `ironbus rollback` as the next boot's ExecStartPre would. It MUST refuse to promote
    // the known-bad `.prev` rather than installing the bad binary.
    let scr = Scratch::new("powercut-it");
    let dest = scr.path().join("ironbus");
    let prev = scr.path().join("ironbus.prev");
    let good = b"ironbus v1 (known good)";
    let bad = b"ironbus v2 (broken upgrade)";

    // The failing binary is at dest with a good rollback copy; N=3 failed starts record the guard.
    std::fs::write(&dest, bad).unwrap();
    std::fs::write(&prev, good).unwrap();
    for _ in 0..3 {
        let (code, _o, _e) =
            run_ironbus(&["record-start", "--dest", dest.to_str().unwrap(), "--failed"]);
        assert_eq!(code, 0);
    }
    let guard = scr.path().join(".ironbus-failed-fingerprint");
    assert_eq!(
        std::fs::read_to_string(&guard).unwrap().trim(),
        known_bad_fingerprint(bad),
        "reaching the cap records the failing binary's fingerprint as the known-bad guard"
    );

    // Reproduce the mid-rollback crash state: the first rename (dest -> .prev) landed, so `.prev`
    // now holds the BAD bytes and dest is gone. This is the precise hazard window.
    std::fs::rename(&dest, &prev).unwrap();
    assert!(!dest.exists());
    assert_eq!(
        std::fs::read(&prev).unwrap(),
        bad,
        "the crash left .prev bad"
    );

    // Re-enter the rollback as the next boot would. It must REFUSE (exit 1), never promoting the bad
    // bytes to the destination.
    let (code, _o, err) = run_ironbus(&["rollback", "--dest", dest.to_str().unwrap()]);
    assert_eq!(
        code, 1,
        "the re-entry refuses to promote the known-bad .prev (stderr={err})"
    );
    assert!(
        err.contains("known-bad"),
        "the refusal names the known-bad guard (stderr={err})"
    );
    assert!(
        !dest.exists() || std::fs::read(&dest).unwrap() != bad,
        "the known-bad bytes were never promoted to the destination"
    );
}

#[test]
fn a_crash_during_rollback_then_re_entry_converges_to_the_good_binary_over_the_real_binary() {
    // CRASH-DURING-ROLLBACK over the shipped verbs: the counter reached the cap (guard recorded) and
    // a rollback was attempted but power was cut BEFORE the dest rename landed, so dest still holds
    // the bad bytes and `ironbus.prev` is still good. Re-entering `ironbus rollback` must complete
    // the rollback and converge dest to the GOOD binary (the good `.prev` is not the known-bad bytes).
    let scr = Scratch::new("crash-during-it");
    let dest = scr.path().join("ironbus");
    let prev = scr.path().join("ironbus.prev");
    let good = b"ironbus v1 (known good)";
    let bad = b"ironbus v2 (broken upgrade)";

    std::fs::write(&dest, bad).unwrap();
    std::fs::write(&prev, good).unwrap();
    for _ in 0..3 {
        let (code, _o, _e) =
            run_ironbus(&["record-start", "--dest", dest.to_str().unwrap(), "--failed"]);
        assert_eq!(code, 0);
    }

    // Re-enter: the good `.prev` does NOT match the known-bad guard, so the rollback proceeds.
    let (code, out, err) = run_ironbus(&["rollback", "--dest", dest.to_str().unwrap()]);
    assert_eq!(
        code, 0,
        "the re-entry completes the rollback (stdout={out} stderr={err})"
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        good,
        "the re-entry converged the destination to the good binary"
    );
    // The completed rollback cleared the counter and the known-bad guard.
    assert!(
        !scr.path().join(".ironbus-start-attempts").exists(),
        "the completed rollback reset the failure budget"
    );
    assert!(
        !scr.path().join(".ironbus-failed-fingerprint").exists(),
        "the completed rollback cleared the known-bad guard"
    );
}

#[test]
fn upgrade_rejects_a_missing_new_binary() {
    // Fail-closed: upgrade refuses to run if the (would-be verified) new binary is absent, rather
    // than touching the live binary.
    let scr = Scratch::new("missing");
    let dest = scr.path().join("ironbus");
    std::fs::write(&dest, b"live binary").unwrap();
    let (code, _o, err) = run_ironbus(&[
        "upgrade",
        "--new-binary",
        scr.path().join("does-not-exist").to_str().unwrap(),
        "--dest",
        dest.to_str().unwrap(),
    ]);
    assert_eq!(
        code, 1,
        "a missing new binary is a usage error (stderr={err})"
    );
    assert_eq!(
        std::fs::read(&dest).unwrap(),
        b"live binary",
        "the live binary is untouched when the swap is refused"
    );
}

// --- migrate format gate over the real binary ---------------------------------------------------

/// Before an update, somebody asks the new version whether it can read what the old one has stored. It has to look at every stream.
#[test]
fn migrate_looks_at_every_segment_of_every_stream() {
    let data = tempfile::tempdir().unwrap();
    let data = data.path();
    let broker = Broker::start(data, &[]);
    let mut client = broker.connect();
    client.declare_priority_stream("jobs", 2).unwrap();
    for stream in ["", "orders"] {
        client.publish_to(stream, &message(b"first")).unwrap();
    }
    broker.stop();
    let not_needed = |segments| {
        let at = data.display();
        format!("no migration needed: this version of IronBus can read the format of all {segments} segment(s) in {at}\n")
    };
    assert_eq!(ironbus(data, "migrate"), not_needed(4));

    for log in ["", ORDERS, "prstreams/6a6f6273/p-00000001"] {
        let path = Path::new(log).join("seg-0000000000000000.log");
        let segment = data.join(&path);
        let original = std::fs::read(&segment).unwrap();
        // The checksum says that the version is not what the broker has written, so this is damage. `ironbus verify` finds it.
        let mut changed = original.clone();
        for version in [0, 2, 3, 9] {
            changed[8] = version;
            std::fs::write(&segment, &changed).unwrap();
            assert_eq!(ironbus(data, "migrate"), not_needed(4), "{path:?}");
        }
        let checksum = crc32c::crc32c(&changed[SEGMENT_HEADER_CRC_RANGE]);
        changed[SEGMENT_HEADER_CRC_RANGE.end..][..4].copy_from_slice(&checksum.to_le_bytes());
        std::fs::write(&segment, &changed).unwrap();
        for (command, expected) in [
            ("migrate", "REFUSING a silent format bump"),
            ("migrate --allow 2", "REFUSING a silent format bump"),
            ("migrate --allow 1", "there is no in-place migration path"),
        ] {
            let (printed, complaint) = fails(data, command, 1);
            assert_eq!(printed, "");
            for part in [
                expected,
                &format!("cannot read {} in ", path.display()),
                "unsupported segment format version 9",
            ] {
                assert!(complaint.contains(part), "{command}: {complaint}");
            }
        }
        std::fs::write(&segment, &original).unwrap();
    }

    // The broker was killed right after it had made a file for the next segment.
    std::fs::write(data.join(ORDERS).join("seg-0000000000000001.log"), "").unwrap();
    assert_eq!(ironbus(data, "migrate"), not_needed(5));

    // A version of the broker that is too old for the directory itself does not even look at the segments.
    mark_unfinished_restore(&StdFs::new(data.to_path_buf())).unwrap();
    let (_, complaint) = fails(data, "migrate", 4);
    assert!(
        complaint.contains("cannot read the data directory at "),
        "{complaint}"
    );
}

#[test]
fn migrate_has_nothing_to_do_in_an_empty_directory() {
    let data = tempfile::tempdir().unwrap();
    let printed = ironbus(data.path(), "migrate");
    assert!(printed.starts_with("no migration needed: "), "{printed}");
    assert!(printed.contains("holds no segments yet"), "{printed}");
}
