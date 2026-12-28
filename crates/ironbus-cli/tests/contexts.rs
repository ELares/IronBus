// SPDX-License-Identifier: MIT OR Apache-2.0
//! Commands take from the current context what nobody has told them (#581).
#![cfg(unix)]

mod broker;

use broker::Broker;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

/// Runs a command in the folder `at`, with the contexts in the file `config`. Returns its exit code, what it prints, and
/// what it complains about.
fn ironbus(at: &Path, config: &Path, command: &str) -> (Option<i32>, String, String) {
    let mut process = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .env_clear()
        .env("IRONBUS_CONFIG", config)
        .current_dir(at)
        .args(command.split_whitespace())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + broker::PATIENCE;
    while process.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    let _ = process.kill();
    let output = process.wait_with_output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let code = output.status.code();
    (code, text(output.stdout), text(output.stderr))
}

#[test]
fn a_context_has_every_place_that_a_command_needs() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("contexts.toml");
    let data = dir.path().join("data");
    let (broker, health) = Broker::start_with_health(&data, &["--enable-admin"]);
    let ironbus = |command: &str| ironbus(dir.path(), &config, command);
    let works = |command: &str| {
        let (code, printed, complaint) = ironbus(command);
        assert_eq!(code, Some(0), "{command}: {printed}{complaint}");
        printed
    };
    let is_refused = |command: &str, flag: &str| {
        let (code, _, complaint) = ironbus(command);
        assert_eq!(code, Some(1), "{command}: {complaint}");
        assert!(complaint.contains(flag), "{command}: {complaint}");
    };
    let about_a_broker = [
        "report storage",
        "server info",
        "server check",
        "top --once",
        "admin",
    ];
    let about_files = [
        "peek",
        "dump",
        "scrub",
        "verify",
        "group ls",
        "stream ls",
        "dlq ls",
        "dlq peek",
    ];
    for command in about_a_broker {
        is_refused(command, "--health-addr");
    }
    for command in about_files {
        is_refused(command, "--data-dir");
    }

    let (addr, data) = (broker.addr(), data.to_str().unwrap());
    let places = format!("--addr {addr} --health-addr {health} --data-dir {data}");
    works(&format!("context create all {places}"));
    assert!(works("context show").contains(&format!("\nhealth_addr: {health}\n")));
    works("pub hello");
    for command in about_a_broker {
        works(command);
    }
    assert!(works("top --once").contains(&health));
    broker.stop();
    for command in about_files {
        works(command);
    }
    assert!(works("peek").contains("offset=0 "));
    is_refused("peek --limit", "`--limit` needs");

    // Whoever wants to change something has to say where.
    for command in [
        "repair",
        "group rm workers --force",
        "stream rm orders --force",
        "stream create orders",
        "dlq purge --force",
    ] {
        is_refused(command, "--data-dir");
    }
    works(&format!("context create files --data-dir {data} --use"));
    assert!(works("top --once").contains(data));
    is_refused("server check", "--health-addr");
}

#[test]
fn a_context_works_in_every_folder() {
    let dir = tempfile::tempdir().unwrap();
    // The system can know this folder under a longer name, too.
    let here = dir.path().canonicalize().unwrap();
    let config = here.join("contexts.toml");
    let create = "context create x --data-dir data --tls-ca ca.pem --tls-client-cert a/c.pem \
                  --tls-client-key /key.pem";
    let (code, _, complaint) = ironbus(&here, &config, create);
    assert_eq!(code, Some(0), "{complaint}");
    let (_, shown, _) = ironbus(Path::new("/"), &config, "context show");
    for name in ["data", "ca.pem", "a/c.pem"] {
        let path = here.join(name);
        assert!(shown.contains(path.to_str().unwrap()), "{name}: {shown}");
    }
    assert!(shown.contains(" /key.pem\n"), "{shown}");
}
