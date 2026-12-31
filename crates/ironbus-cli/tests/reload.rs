// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a running broker does if its configuration file has changed (SIGHUP, #380).
#![cfg(unix)]

mod broker;

use broker::{ironbus, message, random, Broker, PATIENCE};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime};

/// Writes the `file` again and tells the broker. Returns what it says about that, without what is always the same.
fn reload(broker: &Broker, file: &Path, text: &str) -> Vec<String> {
    std::fs::write(file, text).unwrap();
    broker.signal(libc::SIGHUP);
    let end = Instant::now() + PATIENCE;
    let applied = format!("config reload applied (re-read {}): ", file.display());
    let mut said = Vec::new();
    loop {
        let line = broker.log.recv_timeout(end - Instant::now()).unwrap();
        if let Some(settings) = line.strip_prefix(&applied) {
            said.push(settings.to_string());
            return said;
        }
        if let Some(what) = line.strip_prefix("WARN: config reload: ") {
            said.push(what.to_string());
            if what.starts_with("nothing has changed") {
                return said;
            }
        } else if line.starts_with("config reload applied: ") {
            said.push(line);
        }
    }
}

#[test]
fn a_reload_has_the_same_result_as_a_start() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ironbus.toml");
    let start = "[storage]\nsegment_size = \"1MiB\"\n[retention]\nmax_messages = 1000\nmax_age_ms = \"1h\"\n\
                 [backpressure]\ndisk_full_policy = \"drop-oldest\"\n";
    std::fs::write(&file, start).unwrap();
    let flags = [
        "--config",
        file.to_str().unwrap(),
        "--max-segment-bytes",
        "65536",
        "--max-age-ms",
        "7200000",
    ];
    let broker = Broker::start(&dir.path().join("data"), &flags);
    // A broker that answers has its signal handler in place.
    let mut client = broker.connect();
    client.ping().unwrap();
    let with_budget = |max_messages: u64, policy: &str, budget: u64| {
        format!(
            "max_retained_bytes=0, max_age_ms=7200000, max_messages={max_messages}, disk_full_policy={policy}, \
             daily_write_budget_bytes={budget}"
        )
    };
    let applied = |max_messages, policy| with_budget(max_messages, policy, 0);

    // The flags count more than the file, as before.
    let same = reload(&broker, &file, start);
    assert_eq!(same, [applied(1000, "drop-oldest")]);
    let more = start.replace("1000", "2000");
    assert_eq!(
        reload(&broker, &file, &more),
        [applied(2000, "drop-oldest")]
    );

    let other = "[storage]\nsegment_size = \"2MiB\"\n[backpressure]\nmax_connections = 7\n\
                 [observability]\nlog_level = \"warn\"\n";
    let needs_a_restart = "the change of `backpressure.max_connections` needs a restart";
    let does_not_count = |key: &str| {
        format!(
            "the change of `{key}` does not count, because a flag or an environment variable sets the same thing"
        )
    };
    let mut said = reload(&broker, &file, other);
    // What is no longer in the file is as if it had never been there.
    assert_eq!(said.pop().unwrap(), applied(0, "drop-new"));
    assert_eq!(said.pop().unwrap(), "config reload applied: log_level=warn");
    said.sort();
    let mut expected = [
        needs_a_restart.to_string(),
        does_not_count("storage.segment_size"),
        does_not_count("retention.max_age_ms"),
    ];
    expected.sort();
    assert_eq!(said, expected);

    // The broker would not start with these.
    for wrong in [
        "[retention]\nmax_messages = -1\n",
        "[retention]\nmax_mesages = 5\n",
        "[backpressure]\nmax_connections = 0\n",
        "[retention]\nmax_messages = 5\n[storage]\ndata_dir = \n",
    ] {
        let said = reload(&broker, &file, wrong);
        assert_eq!(said.len(), 1, "{wrong}: {said:?}");
        assert!(said[0].starts_with("nothing has changed"), "{said:?}");
    }
    client.ping().unwrap();

    let mut back = reload(&broker, &file, start);
    assert_eq!(back.pop().unwrap(), applied(1000, "drop-oldest"));
    assert_eq!(back, ["config reload applied: log_level=info"]);
}

/// A broker that has written as much as it may on a day takes no messages any more, also after a restart. If it may write more,
/// it goes on at once. Consumers can go on all the time.
#[test]
fn a_broker_that_may_write_more_takes_messages_again() {
    // At midnight, it would have a new budget.
    let seconds_left = || {
        let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
        86_400 - now.unwrap().as_secs() % 86_400
    };
    while seconds_left() < 30 {
        std::thread::sleep(Duration::from_secs(1));
    }

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("ironbus.toml");
    let budget = |size| format!("[storage]\ndaily_write_budget_bytes = \"{size}\"\n");
    std::fs::write(&file, budget("1MiB")).unwrap();
    let data = dir.path().join("data");
    let start = || Broker::start_with_health(&data, &["--config", file.to_str().unwrap()]);
    let (broker, health) = start();
    let mut client = broker.connect();
    let is_stored = |number: &u64| client.produce(&message(&random(*number))).is_ok();
    // Each of them has 96 kB.
    let stored = (0..20).take_while(is_stored).count();
    assert!((6..=11).contains(&stored), "{stored}");
    let why =
        "new messages are refused until midnight UTC because the daily write budget is used up";
    let check = |health: &str| {
        let command = format!("server check --health-addr {health}");
        let (code, said, _) = ironbus(dir.path(), &dir.path().join("contexts.toml"), &command);
        (code, said)
    };
    let (code, said) = check(&health);
    assert_eq!(code, Some(3), "{said}");
    assert!(said.contains(why), "{said}");

    broker.stop();
    let (broker, health) = start();
    let mut client = broker.connect();
    let refused = client.produce(&message(b"small")).unwrap_err().to_string();
    assert!(refused.contains("at capacity"), "{refused}");
    client.subscribe("workers").unwrap();
    let got = client.fetch(100).unwrap().messages;
    assert_eq!(got.len(), stored);
    for message in got {
        assert!(client.ack(message.offset, message.generation).unwrap());
    }

    let said = reload(&broker, &file, &budget("1GiB"));
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].ends_with(", daily_write_budget_bytes=1073741824"),
        "{said:?}"
    );
    client.produce(&message(b"small")).unwrap();
    let (code, said) = check(&health);
    assert_eq!(code, Some(0), "{said}");
}

/// Whoever reads that the broker listens can stop it at once, and that is an ordinary stop.
#[test]
fn a_broker_can_be_stopped_as_soon_as_it_listens() {
    let dir = tempfile::tempdir().unwrap();
    for _ in 0..10 {
        Broker::start(dir.path(), &[]).stop();
    }
}
