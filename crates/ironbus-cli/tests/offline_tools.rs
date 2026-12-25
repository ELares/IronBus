// SPDX-License-Identifier: MIT OR Apache-2.0
//! The offline commands on a data directory with several logs, some of them damaged (#1133, #1076).
#![cfg(unix)]

mod broker;

use broker::{message, Broker};
use ironbus_client::{Client, ClientConfig};
use ironbus_core::clock::ManualClock;
use ironbus_core::types::RecordFlags;
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::dlq::encode_dlq_headers;
use ironbus_storage::fs::StdFs;
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::offline::OfflineReader;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

/// Enough for two finished segments and an active one.
const RECORDS: u64 = 40;
/// How long the broker of a test waits before it takes a message for lost.
const VISIBILITY: Duration = Duration::from_millis(200);
/// Where the stream `orders` is.
const ORDERS: &str = "streams/6f7264657273";

fn open(dir: &Path) -> Log<StdFs, ManualClock> {
    std::fs::create_dir_all(dir).unwrap();
    let config = LogConfig::new(1500).unwrap();
    Log::open(StdFs::new(dir.to_path_buf()), ManualClock::new(), config).unwrap()
}

fn text(record: u64) -> String {
    format!("record {record:03}")
}

/// Writes a log to `dir`. Its records are dead letters too, for the commands that show those.
fn write_log(dir: &Path) {
    let mut log = open(dir);
    for record in 0..RECORDS {
        log.append(&Append {
            timestamp_ms: record,
            flags: RecordFlags::EMPTY,
            key: b"key",
            headers: &encode_dlq_headers("workers", record, 5, b"").unwrap(),
            payload: text(record).as_bytes(),
        })
        .unwrap();
    }
    log.sync().unwrap();
    assert_eq!(log.segment_count(), 3);
}

/// The segments of the log in `dir`, in order.
fn segments(dir: &Path) -> Vec<PathBuf> {
    let files = std::fs::read_dir(dir).unwrap();
    let mut files: Vec<_> = files.map(|file| file.unwrap().path()).collect();
    files.retain(|file| file.extension().is_some_and(|extension| extension == "log"));
    files.sort();
    files
}

/// Flips a bit in the payload of a record of the log in `dir`.
fn damage(dir: &Path, record: u64) {
    let text = text(record);
    for file in segments(dir) {
        let mut bytes = std::fs::read(&file).unwrap();
        let mut found = bytes.windows(text.len());
        if let Some(at) = found.position(|bytes| bytes == text.as_bytes()) {
            bytes[at] ^= 1;
            std::fs::write(file, bytes).unwrap();
            return;
        }
    }
    panic!("no record {record} in {}", dir.display());
}

/// Every file below `dir` and what is in it.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.file_name().is_some_and(|name| name != "LOCK") {
                files.insert(path.clone(), std::fs::read(path).unwrap());
            }
        }
    }
    files
}

/// Which records can be read from the log in `dir`.
fn readable(dir: &Path) -> Vec<u64> {
    let reader = OfflineReader::open(StdFs::new(dir.to_path_buf())).unwrap();
    let mut records = Vec::new();
    for id in reader.segment_ids() {
        for record in reader.read_segment(*id).unwrap() {
            assert_eq!(record.payload, text(record.offset.get()).as_bytes());
            records.push(record.offset.get());
        }
    }
    records
}

/// Every record except for `lost`.
fn all_but(lost: &[u64]) -> Vec<u64> {
    (0..RECORDS).filter(|n| !lost.contains(n)).collect()
}

/// Runs a command, and returns its exit code, what it prints and what it says about an error.
fn ironbus(command: &str, dir: &Path) -> (i32, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(command.split(' '))
        .arg("--data-dir")
        .arg(dir)
        .output()
        .unwrap();
    (
        output.status.code().unwrap(),
        String::from_utf8(output.stdout).unwrap(),
        String::from_utf8(output.stderr).unwrap(),
    )
}

#[track_caller]
fn assert_all_in(text: &str, parts: &[&str]) {
    for part in parts {
        assert!(text.contains(part), "no {part:?} in {text}");
    }
}

/// Consumes what `client` is subscribed to. Every tenth message is not settled, which makes it a dead letter.
fn consume(client: &mut Client) {
    let mut last = Instant::now();
    while last.elapsed() < 3 * VISIBILITY {
        for message in client.fetch(20).unwrap().messages {
            last = Instant::now();
            if message.offset % 10 != 9 {
                // On a busy machine this can be too late, which makes one more dead letter.
                client.ack(message.offset, message.generation).unwrap();
            }
        }
    }
}

/// A broker leaves many kinds of logs and positions behind, and none of them looks like damage.
#[test]
fn what_a_broker_leaves_behind_is_clean() {
    for killed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let visibility = VISIBILITY.as_millis().to_string();
        let options = [
            "--max-segment-bytes",
            "4096",
            "--max-deliver",
            "1",
            "--visibility-timeout-ms",
            &visibility,
        ];
        let broker = Broker::start(&data, &options);
        let config = ClientConfig {
            understands_streams: true,
            ..ClientConfig::default()
        };
        let mut client = broker.connect_with(config);
        client.declare_stream("orders").unwrap();
        client.declare_priority_stream("alarms", 2).unwrap();
        for n in 0..60 {
            let payload = [n; 90];
            let message = message(&payload);
            client.produce(&message).unwrap();
            client.publish_to("orders", &message).unwrap();
            let alarm = client.publish_to_with_priority("alarms", n % 2, &message);
            alarm.unwrap();
            let transaction = client.prepare("orders", &message).unwrap();
            if n % 2 == 0 {
                client.commit(&transaction).unwrap();
            } else {
                client.rollback(&transaction).unwrap();
            }
        }
        client.subscribe("workers").unwrap();
        consume(&mut client);
        for stream in ["orders", "alarms"] {
            client.subscribe_to(stream, "workers").unwrap();
            consume(&mut client);
        }
        if killed {
            drop(broker);
        } else {
            broker.stop();
        }

        let backup = format!("backup --out {}", dir.path().join("backup").display());
        let before = files(&data);
        for command in [
            "verify",
            "scrub",
            "repair",
            "repair --apply --force",
            "dump",
            "dump --dlq",
            "dlq ls",
            &backup,
        ] {
            let (code, human, error) = ironbus(command, &data);
            assert_eq!(code, 0, "{command}: {human}{error}");
            assert!(!human.contains("note:"), "{command}: {human}");
        }
        let (code, json, _) = ironbus("verify --json", &data);
        assert_eq!(code, 0, "{json}");
        assert_all_in(
            &json,
            &[
                "\"events\":[],\"unreadable\":[],\"given_up_records\":0,\"damaged_footers\":0,",
                "\"cursor_mismatches\":0,",
            ],
        );
        if !killed {
            // The broker writes them down when it stops: one per log, and the priority stream has two.
            assert_eq!(json.matches("\"in_range\":true").count(), 4, "{json}");
            assert_eq!(json.matches("\"stream\":\"alarms\"").count(), 2, "{json}");
        }
        assert_eq!(files(&data), before);
    }
}

#[test]
fn every_log_is_checked_and_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let lost = [
        ("", vec![5, 6]),
        (ORDERS, vec![7]),
        ("streams/6f7264657273/dlq", vec![]),
        ("txn", vec![3, 9]),
        ("replicas/4", vec![0]),
    ];
    for (log, lost) in &lost {
        write_log(&dir.join(log));
        for record in lost {
            damage(&dir.join(log), *record);
        }
    }

    let before = files(dir);
    for command in ["verify", "scrub", "repair"] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 3, "{human}");
        let what = "reason=corrupt_record_body data-loss offsets";
        assert_all_in(
            &human,
            &[
                "15 segment(s)",
                &format!("\n  segment 0 bytes [484, 652) {what} 5 to 6\n"),
                "\n  stream \"orders\" in streams/6f7264657273: segment 0 bytes [",
                &format!("{what} 7 to 7\n"),
                "\n  log in txn: segment 0 bytes [",
                &format!("{what} 3 to 3\n"),
                &format!("{what} 9 to 9\n"),
                "\n  log in replicas/4: segment 0 bytes [",
                &format!("{what} 0 to 0\n"),
                "the broker does not start while there are damaged records",
            ],
        );
        let (code, json, _) = ironbus(&format!("{command} --json"), dir);
        assert_eq!(code, 3, "{json}");
        assert_all_in(
            &json,
            &[
                "\"segments\":15,\"skipped_spans\":5,\"data_loss_spans\":5,",
                "\"events\":[{\"segment\":0,\"start\":484,\"end\":652,\"reason\":\"corrupt_record_body\",\
                 \"data_loss\":true,\"first_offset\":5,\"last_offset\":6},{\"log\":\"replicas/4\",\"segment\":0,",
                "{\"log\":\"streams/6f7264657273\",\"stream\":\"orders\",\"segment\":0,",
                "{\"log\":\"txn\",\"segment\":0,",
                "],\"unreadable\":[],\"given_up_records\":0,\"damaged_footers\":0,\"start_refused\":true,",
                "\"ok\":false,\"exit_code\":3}",
            ],
        );
    }
    assert_eq!(files(dir), before);

    let (code, human, _) = ironbus("repair --apply --force", dir);
    assert_eq!(code, 3, "{human}");
    assert_all_in(&human, &["offsets 5 to 6\n", "gave up the damaged records"]);
    assert!(!human.contains("does not start"), "{human}");

    // Now the broker starts, and everything is as a start leaves it.
    for (log, lost) in &lost {
        let log = dir.join(log);
        assert_eq!(open(&log).next_offset().get(), RECORDS);
        assert_eq!(readable(&log), all_but(lost));
    }
    let after = files(dir);
    for command in ["verify", "scrub", "repair", "repair --apply --force"] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 0, "{human}");
        assert_all_in(
            &human,
            &[
                "is clean",
                "note: 6 damaged record(s) were given up earlier",
            ],
        );
        let (code, json, _) = ironbus(&format!("{command} --json"), dir);
        assert_eq!(code, 0, "{json}");
        assert_all_in(
            &json,
            &[
                "\"events\":[],",
                "\"given_up_records\":6,",
                "\"start_refused\":false,",
            ],
        );
    }
    assert_eq!(files(dir), after);
}

#[test]
fn a_log_that_cannot_be_read_does_not_hide_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let broken = dir.join("streams/62");
    for log in [dir, &broken, &dir.join(ORDERS)] {
        write_log(log);
    }
    std::fs::remove_file(&segments(&broken)[1]).unwrap();
    damage(&dir.join(ORDERS), 7);
    let before = files(&broken);

    for command in ["verify --json", "scrub --json", "repair --json"] {
        let (code, json, _) = ironbus(command, dir);
        assert_eq!(code, 4, "{json}");
        assert_all_in(&json, &["\"first_offset\":7,", "\"exit_code\":4"]);
    }
    for command in ["verify", "scrub", "repair", "repair --apply --force"] {
        let (code, human, error) = ironbus(command, dir);
        assert_eq!(code, 4, "{human}");
        assert_all_in(
            &human,
            &["offsets 7 to 7", "cannot be read: corrupt data directory"],
        );
        assert_all_in(&error, &["corrupt data directory", "streams/62"]);
    }
    let (code, json, _) = ironbus("verify --json", dir);
    assert_eq!(code, 4);
    assert_all_in(
        &json,
        &[
            "\"events\":[],\"unreadable\":[{\"log\":\"streams/62\",\"stream\":\"b\",\"error\":\"corrupt",
            "\"given_up_records\":1,",
            "\"ok\":false,\"exit_code\":4}",
        ],
    );
    assert_eq!(readable(&dir.join(ORDERS)), all_but(&[7]));
    assert_eq!(files(&broken), before);

    // There is no backup of it either, and the error names it, also if it is a header that is damaged.
    for damage_header in [false, true] {
        if damage_header {
            std::fs::write(&segments(&broken)[0], [1; 100]).unwrap();
        }
        let backup = tempfile::tempdir().unwrap();
        let (code, _, error) = ironbus(&format!("backup --out {}", backup.path().display()), dir);
        assert_eq!(code, 4, "{error}");
        assert_all_in(&error, &["corrupt data directory", "streams/62"]);
    }
}

#[test]
fn a_log_that_needs_every_record_is_not_repaired() {
    for name in ["shared-wal", "metaraft"] {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        write_log(dir);
        write_log(&dir.join(name));
        damage(&dir.join(name), 7);
        let before = files(&dir.join(name));

        for command in ["verify", "scrub"] {
            let (code, human, _) = ironbus(command, dir);
            assert_eq!(code, 3, "{human}");
            assert_all_in(&human, &["needs every record", "offsets 7 to 7"]);
            assert!(!human.contains("accept"), "{human}");
            assert!(!human.contains("repair --apply"), "{human}");
        }
        let (code, human, _) = ironbus("repair --apply --force", dir);
        assert_eq!(code, 4, "{human}");
        assert_all_in(&human, &["cannot be read", name]);
        assert_eq!(files(&dir.join(name)), before);
    }
}

#[test]
fn a_damaged_footer_costs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let orders = dir.join(ORDERS);
    write_log(dir);
    write_log(&orders);
    let file = &segments(&orders)[1];
    let intact = std::fs::read(file).unwrap();
    let mut bytes = intact.clone();
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(file, bytes).unwrap();

    for command in ["verify", "scrub", "repair", "repair --apply --force"] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 0, "{human}");
        assert_all_in(
            &human,
            &["is clean", "note: 1 segment footer(s) are damaged"],
        );
    }
    let (code, json, _) = ironbus("verify --json", dir);
    assert_eq!(code, 0);
    assert_all_in(&json, &["\"damaged_footers\":0,"]);
    assert!(std::fs::read(file).unwrap() == intact);
}

#[test]
fn a_new_segment_that_a_crash_has_left_empty_is_no_damage() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    for log in [&data, &data.join(ORDERS)] {
        write_log(log);
        open(log).seal_active_segment().unwrap();
        std::fs::write(segments(log).pop().unwrap(), b"").unwrap();
    }
    let before = files(&data);
    let backup = format!("backup --out {}", dir.path().join("backup").display());
    for command in ["verify", "scrub", "repair", "dump", &backup] {
        let (code, human, error) = ironbus(command, &data);
        assert_eq!(code, 0, "{command}: {human}{error}");
        assert!(!human.contains("loss"), "{command}: {human}");
    }
    assert_eq!(files(&data), before);

    let (code, human, _) = ironbus("repair --apply --force", &data);
    assert_eq!(code, 0, "{human}");
    assert_all_in(&human, &["unfinished segment (no data loss)"]);
    assert_eq!(ironbus("verify", &data).0, 0);
    assert_eq!(readable(&data), all_but(&[]));
}

#[test]
fn a_compacted_log_is_left_out() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let orders = dir.join(ORDERS);
    write_log(dir);
    write_log(&orders);
    let compacted = open(&orders).maybe_compact(&CompactionConfig::enabled());
    assert!(compacted.unwrap().source_segments > 0);
    let before = files(&orders);

    for command in ["verify", "scrub", "repair", "repair --apply --force"] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 0, "{human}");
        assert_all_in(&human, &["compacted segments, which cannot be checked yet"]);
    }
    let backup = tempfile::tempdir().unwrap();
    let (code, _, error) = ironbus(&format!("backup --out {}", backup.path().display()), dir);
    assert_eq!(code, 0, "{error}");
    assert_eq!(files(&orders), before);
}

#[test]
fn what_is_missing_is_said() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let dead_letters = dir.join("dlq");
    for log in [dir, &dead_letters] {
        write_log(log);
        for record in [5, 6, 39] {
            damage(log, record);
        }
    }

    // It is missing before it is given up and after. The repair cuts the last one off.
    for repaired in [false, true] {
        for (command, name) in [("dump", "offset"), ("dump --dlq", "dlq_offset")] {
            let (code, human, _) = ironbus(command, dir);
            assert_eq!(code, 3, "{human}");
            let shown = human.lines().filter(|line| line.starts_with(name));
            assert_eq!(shown.count(), 37, "{human}");
            assert_all_in(
                &human,
                &["note: 2 record(s) are damaged and were not shown\n  offsets 5 to 6 segment 0 bytes [484, 652) "],
            );
            let (code, json, _) = ironbus(&format!("{command} --json"), dir);
            assert_eq!(code, 3, "{json}");
            assert_eq!(json.lines().count(), 38, "{json}");
            let (bytes, tail) = if repaired {
                (168, "]}}")
            } else {
                (249, ",{\"segment\":2,\"start\":316,\"end\":397,")
            };
            assert_all_in(
                json.lines().last().unwrap(),
                &[
                    &format!("{{\"loss\":{{\"bytes\":{bytes},\"events\":[{{\"segment\":0,\"start\":484,\"end\":652,"),
                    &format!("\"first_offset\":5,\"last_offset\":6}}{tail}"),
                ],
            );
        }
        let (code, human, _) = ironbus("dlq ls", dir);
        assert_eq!(code, 3, "{human}");
        assert_all_in(
            &human,
            &[
                "dlq: 37 dead-letter record(s)\n",
                "note: 2 dead-letter record(s) are damaged and not counted",
            ],
        );
        let (code, json, _) = ironbus("dlq ls --json", dir);
        assert_eq!(code, 3, "{json}");
        assert_all_in(
            &json,
            &[
                "\"records\":37,",
                "\"damaged_records\":2,\"ok\":false,\"exit_code\":3}",
            ],
        );
        let (code, json, _) = ironbus("stream ls --json", dir);
        assert_eq!(code, 0, "{json}");
        assert_all_in(&json, &["\"records\":37,\"has_loss\":true"]);
        if !repaired {
            assert_eq!(ironbus("repair --apply --force", dir).0, 3);
        }
    }
}

#[test]
fn a_loss_that_nobody_has_accepted_is_not_passed_on() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let data = dir.join("data");
    let dead_letters = data.join("dlq");
    let backup = dir.join("backup");
    for log in [&data, &data.join(ORDERS), &dead_letters] {
        write_log(log);
    }
    let make_backup = format!("backup --out {}", backup.display());

    for damaged in [&data.join(ORDERS), &dead_letters, &data] {
        damage(damaged, 5);
        damage(damaged, 39);
        let before = files(&data);
        let (code, _, error) = ironbus(&make_backup, &data);
        assert_eq!(code, 4, "{error}");
        assert_all_in(&error, &[&format!("{}: ", damaged.display()), "offset"]);
        assert!(files(&backup).is_empty());
        if damaged != &data.join(ORDERS) {
            let (code, _, error) = ironbus("admin dlq-redrive", &data);
            assert_eq!(code, 4, "{error}");
        }
        assert_eq!(files(&data), before);

        assert_eq!(ironbus("repair --apply --force", &data).0, 3);
        let (code, _, error) = ironbus(&make_backup, &data);
        assert_eq!(code, 0, "{error}");
        std::fs::remove_dir_all(&backup).unwrap();
    }

    let (code, human, _) = ironbus("admin dlq-redrive", &data);
    assert_eq!(code, 0, "{human}");
    assert_all_in(
        &human,
        &[
            "re-injected 38 of 38 DLQ record(s) onto the main log (0 already redriven)",
            "note: 1 more DLQ record(s) are damaged and cannot be redriven",
        ],
    );
    let (code, human, _) = ironbus("admin dlq-redrive", &data);
    assert_eq!(code, 0, "{human}");
    assert_all_in(&human, &["re-injected 0 of 38 DLQ record(s)"]);
}
