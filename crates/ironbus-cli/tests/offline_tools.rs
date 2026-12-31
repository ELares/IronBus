// SPDX-License-Identifier: MIT OR Apache-2.0
//! The offline commands on a data directory with several logs, some of them damaged (#1133, #1076).
#![cfg(unix)]

mod broker;

use broker::{message, refused, Broker};
use ironbus_client::proto::PubBody;
use ironbus_client::publish::Destination;
use ironbus_client::Client;
use ironbus_core::clock::ManualClock;
use ironbus_core::format::SEGMENT_HEADER_CRC_RANGE;
use ironbus_core::types::RecordFlags;
use ironbus_storage::compaction::CompactionConfig;
use ironbus_storage::dlq::encode_dlq_headers;
use ironbus_storage::fs::StdFs;
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::offline::OfflineReader;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

/// Enough for two finished segments and the newest one, which has the last four.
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
    write_records(dir, |_| b"key");
}

/// The same with other keys.
fn write_records(dir: &Path, key_of: impl Fn(u64) -> &'static [u8]) {
    let mut log = open(dir);
    for record in 0..RECORDS {
        log.append(&Append {
            timestamp_ms: record,
            flags: RecordFlags::EMPTY,
            key: key_of(record),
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

/// What a broker says on `/metrics`.
fn metrics(health: &str) -> String {
    let mut connection = TcpStream::connect(health).unwrap();
    let request = b"GET /metrics HTTP/1.1\r\n\r\n";
    connection.write_all(request).unwrap();
    let mut text = String::new();
    connection.read_to_string(&mut text).unwrap();
    text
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

/// Damages the header of the last record of the log in `dir` and takes away its end, so that nothing tells how
/// many records there were.
fn cut_off(dir: &Path) {
    let file = segments(dir).pop().unwrap();
    let mut bytes = std::fs::read(&file).unwrap();
    let text = text(RECORDS - 1);
    let mut found = bytes.windows(text.len());
    let payload = found.rposition(|bytes| bytes == text.as_bytes()).unwrap();
    bytes.truncate(payload);
    let record = bytes.windows(2).rposition(|bytes| bytes == [0x42, 0x49]);
    bytes[record.unwrap() + 3] ^= 1;
    std::fs::write(file, bytes).unwrap();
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

/// Checks that nothing has changed below `dir`. It only names the files, because some have thousands of zeros.
fn assert_unchanged(dir: &Path, before: &BTreeMap<PathBuf, Vec<u8>>) {
    let after = files(dir);
    let names: BTreeSet<_> = before.keys().chain(after.keys()).collect();
    let is_changed = |name: &&PathBuf| before.get(*name) != after.get(*name);
    let changed: Vec<_> = names.into_iter().filter(is_changed).collect();
    assert!(changed.is_empty(), "{changed:?}");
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
        let mut client = broker.connect();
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
        let mut before = files(&data);
        for command in [
            "verify",
            "scrub",
            "repair",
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
                "\"events\":[],\"unreadable\":[],\"given_up_records\":0,\"damaged_headers\":0,\"damaged_footers\":0,",
                "\"cursor_mismatches\":0,",
            ],
        );
        if !killed {
            // The broker writes them down when it stops: one per log, and the priority stream has two.
            assert_eq!(json.matches("\"in_range\":true").count(), 4, "{json}");
            assert_eq!(json.matches("\"stream\":\"alarms\"").count(), 2, "{json}");
        }
        assert_unchanged(&data, &before);

        // This gives back the space that the default stream has reserved for more messages, and nothing else.
        let (code, human, error) = ironbus("repair --apply --force", &data);
        assert_eq!(code, 0, "{human}{error}");
        let segment = data.join("seg-0000000000000000.log");
        let len = std::fs::read(&segment).unwrap().len();
        let given_back = before.get_mut(&segment).unwrap().split_off(len);
        assert!(!given_back.is_empty() && given_back.iter().all(|&byte| byte == 0));
        assert_unchanged(&data, &before);
    }
}

/// Leaves the data directory of a broker behind in which the group `workers` has acked three of the four
/// messages in the default stream, and as many in `orders`.
fn save_positions(data: &Path) {
    let broker = Broker::start(data, &["--checkpoint-interval", "1"]);
    let mut client = broker.connect();
    client.declare_stream("orders").unwrap();
    for n in 0..4 {
        client.produce(&message(&[n])).unwrap();
        client.publish_to("orders", &message(&[n])).unwrap();
    }
    for stream in ["", "orders"] {
        if stream.is_empty() {
            client.subscribe("workers").unwrap();
        } else {
            client.subscribe_to(stream, "workers").unwrap();
        }
        let messages = client.fetch(4).unwrap().messages;
        assert_eq!(messages.len(), 4);
        for message in &messages[..3] {
            client.ack(message.offset, message.generation).unwrap();
        }
    }
    broker.stop();
}

/// Without a consumer there is no position. Nothing is lost either if a crash has torn the very first write of
/// one.
#[test]
fn a_position_that_was_never_saved_is_not_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    save_positions(data);
    let unused = data.join("cursor.ckpt");
    // The broker has only reserved its space.
    assert_eq!(std::fs::read(&unused).unwrap(), [0; 156]);
    for (content, is_torn) in [(vec![0; 156], false), (vec![], false), (vec![1; 20], true)] {
        std::fs::write(&unused, content).unwrap();
        for (command, list, torn) in [
            (
                "verify --json",
                "unreadable_cursors",
                "{\"group\":\"\",\"damaged\":false}",
            ),
            (
                "group ls --json",
                "unreadable",
                "{\"stream\":\"\",\"partition\":null,\"group\":\"\",\"damaged\":false}",
            ),
        ] {
            let (code, json, _) = ironbus(command, data);
            assert_eq!(code, 0, "{json}");
            let listed = if is_torn { torn } else { "" };
            assert_all_in(&json, &[&format!("\"{list}\":[{listed}],")]);
        }
    }
}

/// A consumer whose position is damaged is not the same as no consumer (#1206).
#[test]
fn a_damaged_position_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path();
    save_positions(data);
    let position = "cursor-776f726b657273.ckpt";
    let positions = [data.join(position), data.join(ORDERS).join(position)];
    let flip = |slot: usize| {
        for file in &positions {
            let mut bytes = std::fs::read(file).unwrap();
            let at = bytes.len() / 2 * slot + 10;
            bytes[at] ^= 1;
            std::fs::write(file, bytes).unwrap();
        }
    };
    let (code, json, _) = ironbus("verify --json", data);
    assert_eq!(code, 0, "{json}");
    let intact = "\"group\":\"workers\",\"committed\":3,\"in_range\":true,\"past_end\":false}";
    assert_eq!(json.matches(intact).count(), 2, "{json}");

    // One slot is enough: a crash can tear the other one.
    flip(0);
    let (code, json, _) = ironbus("verify --json", data);
    assert_eq!(code, 0, "{json}");
    assert_eq!(json.matches("\"in_range\":true").count(), 2, "{json}");
    assert_all_in(
        &json,
        &["\"cursor_mismatches\":0,\"unreadable_cursors\":[],"],
    );

    flip(1);
    let before = files(data);
    let lost = "is damaged: its position is lost, and it gets all messages again unless \
                `ironbus admin consumer-reset` sets one\n";
    let (code, human, error) = ironbus("verify", data);
    assert_eq!(code, 3, "{human}");
    assert_all_in(
        &human,
        &[
            "0 cursor mismatch(es), 2 damaged cursor(s)\n",
            &format!("\n  cursor group=workers {lost}"),
            &format!("\n  stream \"orders\" in {ORDERS}: cursor group=workers {lost}"),
        ],
    );
    assert!(!human.contains("ironbus repair"), "{human}");
    assert_all_in(&error, &["2 damaged cursor(s)"]);
    let (code, json, _) = ironbus("verify --json", data);
    assert_eq!(code, 3, "{json}");
    assert_all_in(
        &json,
        &[
            "\"cursors\":[],\"cursor_mismatches\":0,\"unreadable_cursors\":[\
             {\"group\":\"workers\",\"damaged\":true},{\"log\":\"streams/6f7264657273\",\
             \"stream\":\"orders\",\"group\":\"workers\",\"damaged\":true}],",
            "\"ok\":false,\"exit_code\":3}",
        ],
    );
    let (code, human, _) = ironbus("group ls", data);
    assert_eq!(code, 3, "{human}");
    let expected = format!("group \"workers\" {lost}stream=\"orders\" group \"workers\" {lost}");
    assert_eq!(human, expected);
    let (code, json, _) = ironbus("group ls --json", data);
    assert_eq!(code, 3, "{json}");
    assert_all_in(
        &json,
        &["\"groups\":[],\"unreadable\":[\
             {\"stream\":\"\",\"partition\":null,\"group\":\"workers\",\"damaged\":true},\
             {\"stream\":\"orders\",\"partition\":null,\"group\":\"workers\",\"damaged\":true}],\
             \"unreadable_logs\":[],\"ok\":false,\"exit_code\":3}"],
    );
    let (code, human, error) = ironbus("group info workers", data);
    assert_eq!(code, 3, "{error}");
    assert_eq!(human, format!("group \"workers\" {lost}"));
    let expected = "the saved position of 1 work-group(s) is damaged";
    assert_all_in(&error, &[expected]);
    let (code, _, error) = ironbus("group info others", data);
    assert_eq!(code, 2, "{error}");
    assert_unchanged(data, &before);

    // The broker does what these commands say.
    let broker = Broker::start(data, &[]);
    let mut client = broker.connect();
    client.subscribe("workers").unwrap();
    assert_eq!(client.fetch(4).unwrap().messages.len(), 4);
}

#[test]
fn every_log_is_checked_and_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let damaged = [
        ("", vec![5, 6]),
        (ORDERS, vec![7]),
        ("streams/6f7264657273/dlq", vec![]),
        ("txn", vec![3, 9, 37]),
        ("shared-wal", vec![37]),
    ];
    for (log, damaged) in &damaged {
        write_log(&dir.join(log));
        for record in damaged {
            damage(&dir.join(log), *record);
        }
    }

    let before = files(dir);
    for command in ["verify", "scrub", "repair"] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 3, "{human}");
        let what = "reason=corrupt_record_body data-loss";
        let finished = "(in a finished segment)\n";
        assert_all_in(
            &human,
            &[
                "15 segment(s)",
                &format!("\n  segment 0 bytes [484, 652) {what} offsets 5 to 6 {finished}"),
                "\n  stream \"orders\" in streams/6f7264657273: segment 0 bytes [",
                &format!("{what} offsets 7 to 7 {finished}"),
                "\n  log in txn: segment 0 bytes [",
                &format!("{what} offsets 3 to 3 {finished}"),
                &format!("{what} offsets 9 to 9 {finished}"),
                &format!("\n  log in txn: segment 2 bytes [148, 232) {what} offsets 37 to 37\n"),
                // The shared log ends there, because nothing tells which stream has lost a message.
                &format!("\n  log in shared-wal: segment 2 bytes [148, 397) {what}\n"),
                "\n  the broker does not start while there are damaged records in a finished segment\n",
                "\n  the stream \"orders\" is not available while its files are damaged\n",
            ],
        );
        let (code, json, _) = ironbus(&format!("{command} --json"), dir);
        assert_eq!(code, 3, "{json}");
        assert_all_in(
            &json,
            &[
                "\"segments\":15,\"skipped_spans\":6,\"data_loss_spans\":6,",
                "\"events\":[{\"segment\":0,\"start\":484,\"end\":652,\"reason\":\"corrupt_record_body\",\
                 \"data_loss\":true,\"first_offset\":5,\"last_offset\":6},{\"log\":\"shared-wal\",\"segment\":2,",
                "{\"log\":\"streams/6f7264657273\",\"stream\":\"orders\",\"segment\":0,",
                "{\"log\":\"txn\",\"segment\":0,",
                "],\"unreadable\":[],\"given_up_records\":0,\"damaged_headers\":0,\"damaged_footers\":0,\"start_refused\":true,\
                 \"unavailable_streams\":[\"orders\"],",
                "\"ok\":false,\"exit_code\":3}",
            ],
        );
    }
    assert_unchanged(dir, &before);

    let (code, human, _) = ironbus("repair --apply --force", dir);
    assert_eq!(code, 3, "{human}");
    assert_all_in(&human, &["offsets 5 to 6 ", "gave up the damaged records"]);
    assert!(!human.contains("does not start"), "{human}");

    // Now the broker starts, and everything is as a start leaves it.
    for (log, damaged) in &damaged {
        let is_shared = *log == "shared-wal";
        let log = dir.join(log);
        let mut lost = damaged.clone();
        if is_shared {
            lost.extend([38, 39]);
        }
        let end = if is_shared { 37 } else { RECORDS };
        assert_eq!(open(&log).next_offset().get(), end);
        assert_eq!(readable(&log), all_but(&lost));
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
                "\"start_refused\":false,\"unavailable_streams\":[],",
            ],
        );
    }
    assert_unchanged(dir, &after);
}

/// Runs `ironbus server`, and returns its exit code and what it prints.
fn server(command: &str, health_addr: &str) -> (i32, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_ironbus"))
        .args(["server", command, "--health-addr", health_addr])
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    (output.status.code().unwrap(), text)
}

/// Damage in the files of one stream only concerns that stream, and everybody says so: the offline commands, the
/// broker, its log, and what a monitoring system gets.
#[test]
fn the_broker_starts_without_a_damaged_stream() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    for log in [dir, &dir.join(ORDERS), &dir.join("streams/62")] {
        write_log(log);
    }
    damage(&dir.join(ORDERS), 7);
    for command in ["verify", "scrub", "repair"] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 3, "{human}");
        let what = "  the stream \"orders\" is not available while its files are damaged\n  restore the segment";
        assert_all_in(&human, &[what]);
        assert!(!human.contains("does not start"), "{human}");
        let (code, json, _) = ironbus(&format!("{command} --json"), dir);
        assert_eq!(code, 3, "{json}");
        let what = "\"start_refused\":false,\"unavailable_streams\":[\"orders\"],";
        assert_all_in(&json, &[what]);
    }
    let (broker, health) = Broker::start_with_health(dir, &[]);
    let mut client = broker.connect();
    for error in [
        client.publish_to("orders", &message(b"new")).err(),
        client.subscribe_to("orders", "workers").err(),
        client.stream_info("orders").err(),
        client.declare_stream("orders").err(),
    ] {
        let what = "stream \"orders\" is not available, because its files are damaged: \
                    damaged records at offsets 7 to 7 (segment 0, ";
        assert_all_in(&error.unwrap().to_string(), &[what]);
    }
    for stream in ["b", ""] {
        let offset = client.publish_to(stream, &message(b"new"));
        assert_eq!(offset.unwrap(), RECORDS, "{stream}");
    }
    let what = "ready, but 1 stream(s) are not available; the broker's log says why";
    let critical = format!("IRONBUS CRITICAL - {what}\n");
    assert_eq!(server("check", &health), (3, critical));
    assert_eq!(
        server("ready", &health),
        (0, format!("ready: up ({what})\n"))
    );
    assert_all_in(&metrics(&health), &["\nironbus_streams_unavailable 1\n"]);
    drop(client);
    let log = broker.stop();
    let is_named = |line: &&String| line.contains("a stream is not available");
    let lines: Vec<&String> = log.iter().filter(is_named).collect();
    assert_eq!(lines.len(), 1, "{log:?}");
    assert_all_in(
        lines[0],
        &["orders", "offsets 7 to 7", "run `ironbus verify`"],
    );

    let (code, human, _) = ironbus("repair --apply --force", dir);
    assert_eq!(code, 3, "{human}");
    // A stream that is closed, because the broker may only keep one open, can also be damaged meanwhile.
    let (broker, health) = Broker::start_with_health(dir, &["--max-open-streams", "1"]);
    let mut client = broker.connect();
    for stream in ["b", "orders"] {
        client.publish_to(stream, &message(b"new")).unwrap();
    }
    let is_fine = (0, "IRONBUS OK - live and ready\n".to_string());
    assert_eq!(server("check", &health), is_fine);
    damage(&dir.join("streams/62"), 9);
    let error = client.stream_info("b").unwrap_err();
    assert_all_in(&error.to_string(), &["not available", "offsets 9 to 9"]);
    client.stream_info("orders").unwrap();
    assert_eq!(server("check", &health).0, 3);
}

/// The broker gives up damaged records in the newest segment by itself, so nobody has to decide anything.
#[test]
fn damage_in_the_newest_segment_does_not_keep_the_broker_from_starting() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let logs = [dir, &dir.join(ORDERS)];
    for log in logs {
        write_log(log);
        damage(log, 37);
    }
    for command in ["verify", "scrub", "repair"] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 3, "{human}");
        assert_all_in(&human, &["data-loss offsets 37 to 37\n"]);
        assert!(!human.contains("does not start"), "{human}");
        assert!(!human.contains("not available"), "{human}");
        let (code, json, _) = ironbus(&format!("{command} --json"), dir);
        assert_eq!(code, 3, "{json}");
        assert_all_in(
            &json,
            &[
                "\"first_offset\":37,\"last_offset\":37}",
                "\"start_refused\":false,\"unavailable_streams\":[],",
            ],
        );
    }
    for log in logs {
        assert_eq!(open(log).next_offset().get(), RECORDS);
        assert_eq!(readable(log), all_but(&[37]));
    }
    assert_eq!(ironbus("verify", dir).0, 0);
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
        assert_all_in(
            &json,
            &[
                "\"first_offset\":7,",
                "\"start_refused\":false,\"unavailable_streams\":[\"b\",\"orders\"],",
                "\"exit_code\":4",
            ],
        );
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
            "\"unavailable_streams\":[\"b\"],",
            "\"ok\":false,\"exit_code\":4}",
        ],
    );
    assert_eq!(readable(&dir.join(ORDERS)), all_but(&[7]));
    // Now there is nothing left that a repair can do.
    for (command, is_applied) in [("repair", false), ("repair --apply --force", true)] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 4, "{human}");
        assert_eq!(human.contains("not repaired: "), is_applied, "{human}");
        for text in ["applied", "would quarantine"] {
            assert!(!human.contains(text), "{human}");
        }
    }
    assert_unchanged(&broken, &before);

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

    // Files of a newer version are not damaged. The broker does not go on without them, but it does not start.
    let newer = dir.join("streams/63");
    write_log(&newer);
    let first = &segments(&newer)[0];
    let mut bytes = std::fs::read(first).unwrap();
    bytes[8] = 9;
    let checksum = crc32c::crc32c(&bytes[SEGMENT_HEADER_CRC_RANGE]);
    bytes[SEGMENT_HEADER_CRC_RANGE.end..][..4].copy_from_slice(&checksum.to_le_bytes());
    std::fs::write(first, bytes).unwrap();
    let (code, json, _) = ironbus("verify --json", dir);
    assert_eq!(code, 4);
    let version = "unsupported segment format version 9";
    assert_all_in(&json, &[version, "\"unavailable_streams\":[\"b\"],"]);
    assert_all_in(&refused(dir, &[]), &["cannot open a log", version]);
}

/// A broker that is killed while it creates a stream must be able to start again.
#[test]
fn a_stream_starts_anew_if_its_creation_was_interrupted() {
    for len in [0, 40, 100_000] {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        std::fs::create_dir_all(dir.join(ORDERS)).unwrap();
        let first = dir.join(ORDERS).join("seg-0000000000000000.log");
        std::fs::write(&first, vec![0; len]).unwrap();
        if len > 64 {
            // This could also be a file that was wiped, so somebody has to decide.
            let broker = Broker::start(dir, &[]);
            let error = broker.connect().publish_to("orders", &message(b"first"));
            let error = error.unwrap_err().to_string();
            assert_all_in(&error, &["not available", "nothing but zeros behind it"]);
            broker.stop();
            for command in ["verify", "repair"] {
                let (code, human, _) = ironbus(command, dir);
                assert_eq!(code, 4, "{human}");
                let advice =
                    "nothing but zeros behind it; if this log was never used, begin it anew with";
                assert_all_in(&human, &["cannot be read", ORDERS, advice]);
            }
            assert_eq!(std::fs::read(&first).unwrap(), vec![0; len]);
            let (code, human, error) = ironbus("repair --apply --force", dir);
            assert_eq!(code, 0, "{human}{error}");
        }
        let (code, human, _) = ironbus("verify", dir);
        assert_eq!(code, 0, "{human}");
        let broker = Broker::start(dir, &[]);
        let offset = broker.connect().publish_to("orders", &message(b"first"));
        assert_eq!(offset.unwrap(), 0);
    }
}

#[test]
fn a_shared_log_is_not_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let shared = dir.join("shared-wal");
    write_log(dir);
    write_log(&shared);
    damage(&shared, 7);
    let before = files(&shared);

    for command in ["verify", "scrub"] {
        let (code, human, _) = ironbus(command, dir);
        assert_eq!(code, 3, "{human}");
        assert_all_in(&human, &["needs every record", "offsets 7 to 7"]);
        assert!(!human.contains("accept"), "{human}");
        assert!(!human.contains("repair --apply"), "{human}");
    }
    let (code, human, _) = ironbus("repair --apply --force", dir);
    assert_eq!(code, 4, "{human}");
    assert_all_in(&human, &["cannot be read", "shared-wal"]);
    assert_unchanged(&shared, &before);
}

#[test]
fn a_damaged_header_or_footer_costs_nothing() {
    for (what, other) in [("header", "footer"), ("footer", "header")] {
        let dir = tempfile::tempdir().unwrap();
        let dir = dir.path();
        let orders = dir.join(ORDERS);
        write_log(dir);
        write_log(&orders);
        let file = &segments(&orders)[1];
        let intact = std::fs::read(file).unwrap();
        let mut bytes = intact.clone();
        let at = if what == "header" { 0 } else { bytes.len() - 1 };
        bytes[at] ^= 1;
        std::fs::write(file, bytes).unwrap();

        let counts = || {
            let (code, json, _) = ironbus("verify --json", dir);
            assert_eq!(code, 0, "{json}");
            let count = |of: &str| -> usize {
                let (_, rest) = json.split_once(&format!("\"damaged_{of}s\":")).unwrap();
                rest.split_once(',').unwrap().0.parse().unwrap()
            };
            (count(what), count(other))
        };
        assert_eq!(counts(), (1, 0));
        for command in ["verify", "scrub", "repair", "repair --apply --force"] {
            let (code, human, _) = ironbus(command, dir);
            assert_eq!(code, 0, "{human}");
            let note = format!("note: 1 segment {what}(s) are damaged");
            assert_all_in(&human, &["is clean", &note]);
            assert!(!human.contains(other), "{human}");
        }
        assert_eq!(counts(), (0, 0));
        // Only the time at which the segment was created is lost with its header.
        assert!(std::fs::read(file).unwrap()[64..] == intact[64..]);
        assert_eq!(readable(&orders), all_but(&[]));
    }
}

/// The broker also starts if it is its newest segment that has lost its header.
#[test]
fn the_broker_starts_with_damaged_headers() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    write_log(dir);
    for file in segments(dir) {
        let mut bytes = std::fs::read(&file).unwrap();
        bytes[..64].fill(0);
        std::fs::write(&file, bytes).unwrap();
    }
    let broker = Broker::start(dir, &[]);
    let offset = broker.connect().publish_to("", &message(b"next"));
    assert_eq!(offset.unwrap(), RECORDS);
    broker.stop();
    assert_eq!(ironbus("verify", dir).0, 0);
    assert_eq!(open(dir).next_offset().get(), RECORDS + 1);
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
    assert_unchanged(&data, &before);

    let (code, human, _) = ironbus("repair --apply --force", &data);
    assert_eq!(code, 0, "{human}");
    assert_all_in(&human, &["unfinished segment (no data loss)"]);
    assert_eq!(ironbus("verify", &data).0, 0);
    assert_eq!(readable(&data), all_but(&[]));
}

/// Writes a log to `dir` whose finished segments are compacted, and returns which records it still has.
fn write_compacted_log(dir: &Path) -> Vec<u64> {
    let has_key = |record: u64| record % 4 != 3;
    write_records(dir, |record| if has_key(record) { b"key" } else { b"" });
    let compacted = open(dir).maybe_compact(&CompactionConfig::enabled());
    assert_eq!(compacted.unwrap().source_segments, 2);
    // Of those with the same key, only the last one is left. The newest segment is not compacted.
    let is_left = |record: &u64| !has_key(*record) || *record == 34 || *record >= 36;
    (0..RECORDS).filter(is_left).collect()
}

/// A compacted log has gaps, and its files are not in the order of their numbers. That is no damage, and does not hide any.
#[test]
fn compacted_logs_are_checked_and_repaired() {
    let dir = tempfile::tempdir().unwrap();
    let (data, backup) = (dir.path().join("data"), dir.path().join("backup"));
    let logs = [data.clone(), data.join(ORDERS)];
    let left = write_compacted_log(&logs[0]);
    assert_eq!(write_compacted_log(&logs[1]), left);
    assert_eq!(ironbus("group reset workers --to 6", &data).0, 0);
    let before = files(&data);
    let make_backup = format!("backup --out {}", backup.display());
    for (command, expected) in [
        ("verify", "is clean"),
        ("scrub", "is clean"),
        ("repair", "is clean"),
        ("repair --apply --force", "is clean"),
        ("dump", "offset=11 ts_ms=11 "),
        ("peek --from-offset 10 --limit 1", "offset=11 ts_ms=11 "),
        ("group ls", "workers"),
        (
            "stream ls",
            &format!("stream \"orders\" records={} range=[0, 40)\n", left.len()),
        ),
        (&make_backup, ""),
    ] {
        let (code, human, error) = ironbus(command, &data);
        assert_eq!(code, 0, "{command}: {human}{error}");
        assert_all_in(&human, &[expected]);
        assert!(!human.contains("note"), "{human}");
    }
    assert_unchanged(&data, &before);
    let restored = dir.path().join("restored");
    let restore = format!("restore --from {}", backup.display());
    let (code, _, error) = ironbus(&restore, &restored);
    assert_eq!(code, 0, "{error}");
    for log in ["", ORDERS] {
        assert_eq!(readable(&restored.join(log)), left);
    }

    for log in &logs {
        damage(log, 11);
    }
    let before = files(&data);
    for command in ["verify", "scrub", "repair"] {
        let (code, human, _) = ironbus(command, &data);
        assert_eq!(code, 3, "{human}");
        let what =
            "reason=corrupt_record_body data-loss offsets 11 to 11 (in a finished segment)\n";
        assert_eq!(human.matches(what).count(), 2, "{human}");
        assert_all_in(
            &human,
            &[
                "the broker does not start while there are damaged records",
                "the stream \"orders\" is not available while its files are damaged",
            ],
        );
    }
    let another = dir.path().join("another");
    let make_backup = format!("backup --out {}", another.display());
    assert_eq!(ironbus(&make_backup, &data).0, 4);
    refused(&data, &[]);
    assert_unchanged(&data, &before);

    assert_eq!(ironbus("repair --apply --force", &data).0, 3);
    let left: Vec<_> = left.into_iter().filter(|&record| record != 11).collect();
    for log in &logs {
        assert_eq!(readable(log), left);
    }
    let (code, human, _) = ironbus("verify", &data);
    assert_eq!(code, 0, "{human}");
    assert_all_in(&human, &["note: 2 damaged record(s) were given up earlier"]);

    let broker = Broker::start(&data, &["--compact"]);
    let mut client = broker.connect();
    for stream in ["", "orders"] {
        client.subscribe_to(stream, "others").unwrap();
        let messages = client.fetch(100).unwrap().messages;
        let offsets: Vec<_> = messages.iter().map(|message| message.offset).collect();
        assert_eq!(offsets, left);
    }
}

/// The first words of each line that a command prints, up to the time of the message.
fn first_words(command: &str, dir: &Path) -> Vec<String> {
    let (code, human, error) = ironbus(command, dir);
    assert_eq!((code, &*error), (0, ""), "{command}");
    let words = human.lines().map(|line| line.split(" ts_ms=").next());
    words.map(|words| words.unwrap().to_string()).collect()
}

/// `peek` and `dump` show the messages of every stream, and what a broker knows about them.
#[test]
fn the_messages_of_every_stream_are_shown() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let broker = Broker::start(dir, &[]);
    let mut client = broker.connect();
    client.produce(&message(b"first")).unwrap();
    client.bind_subject("orders", "orders.>").unwrap();
    client.declare_partitioned_stream("jobs", 2).unwrap();
    client.declare_priority_stream("alarms", 3).unwrap();
    let with_headers = PubBody {
        headers: b"abc",
        ..message(b"second")
    };
    client.publish_to("orders", &with_headers).unwrap();
    let mut publish = |to, payload| client.publish(to, &message(payload)).unwrap();
    publish(Destination::Subject("orders.new"), &b"third"[..]);
    publish(Destination::Subject("orders.a b\"c"), &[b'x'; 5000]);
    for _ in 0..4 {
        // They have no keys, so the partitions get them in turn.
        publish(Destination::Stream("jobs"), b"job");
    }
    publish(Destination::Priority("alarms", 2), b"fire");
    drop(client);
    broker.stop();

    assert_eq!(first_words("dump", dir), ["offset=0"]);
    let jobs = |parts: &[u32]| {
        let offsets =
            |part| (0..2).map(move |n| format!("stream=\"jobs\" partition={part} offset={n}"));
        parts.iter().copied().flat_map(offsets).collect::<Vec<_>>()
    };
    assert_eq!(first_words("dump --stream jobs", dir), jobs(&[0, 1]));
    assert_eq!(
        first_words("peek --stream jobs --partition 1", dir),
        jobs(&[1])
    );
    assert_eq!(
        first_words("peek --stream jobs --limit 3", dir),
        jobs(&[0, 1])[..3]
    );
    let later = first_words("dump --stream jobs --offset 1", dir);
    assert_eq!(later, [&*jobs(&[0])[1], &jobs(&[1])[1]]);
    let alarms = "stream=\"alarms\" partition=2 offset=0";
    assert_eq!(first_words("peek --stream alarms", dir), [alarms]);

    let (_, human, _) = ironbus("peek --stream orders", dir);
    let ends = [
        " bytes=6 key_bytes=0 crc=ok codec=none header_bytes=3",
        " bytes=5 key_bytes=0 crc=ok codec=none subject=\"orders.new\"",
        " bytes=5000 key_bytes=0 crc=ok codec=lz4 decoded=true subject=\"orders.a b\\\"c\"",
    ];
    assert_eq!(human.lines().count(), ends.len());
    for (line, end) in human.lines().zip(ends) {
        assert!(line.ends_with(end), "{line}");
    }
    let (_, json, _) = ironbus("dump --stream orders --json", dir);
    let ends = [
        ",\"codec\":\"none\",\"header_bytes\":3}",
        ",\"codec\":\"none\",\"subject\":\"orders.new\"}",
        ",\"decoded\":true,\"subject\":\"orders.a b\\\"c\"}",
    ];
    for (n, (line, end)) in json.lines().zip(ends).enumerate() {
        let start = format!("{{\"stream\":\"orders\",\"offset\":{n},\"ts_ms\":");
        assert!(line.starts_with(&start) && line.ends_with(end), "{line}");
    }
    let (_, json, _) = ironbus("dump --stream alarms --json", dir);
    let start = "{\"stream\":\"alarms\",\"partition\":2,\"offset\":0,";
    assert!(
        json.starts_with(start) && json.lines().count() == 1,
        "{json}"
    );

    for (command, code, expected) in [
        ("peek --stream bills", 2, "there is no stream \"bills\" in"),
        (
            "dump --stream orders --partition 1",
            2,
            "there is no stream \"orders\", partition 1",
        ),
        ("dump --exchange audit", 1, "only valid with `--dlq`"),
        ("dump --dlq --offset 1", 1, "not valid with `--dlq`"),
        ("peek --offset one", 1, "`--from-offset` needs a number"),
    ] {
        let (ended, _, error) = ironbus(command, dir);
        assert_eq!(ended, code, "{command}: {error}");
        assert_all_in(&error, &[expected]);
    }
}

/// If all named streams share one log, each message still has the offset that consumers know.
#[test]
fn the_messages_in_a_shared_log_are_shown() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let broker = Broker::start(dir, &["--storage-mode", "shared-wal"]);
    let mut client = broker.connect();
    for stream in ["orders", "jobs", "orders", "", "orders", "jobs"] {
        client
            .publish_to(stream, &message(stream.as_bytes()))
            .unwrap();
    }
    drop(client);
    broker.stop();
    let offsets = |stream: &str, count: u64| {
        let offsets = (0..count).map(|n| format!("stream={stream:?} offset={n}"));
        offsets.collect::<Vec<_>>()
    };
    assert_eq!(
        first_words("dump --stream orders", dir),
        offsets("orders", 3)
    );
    assert_eq!(first_words("peek --stream jobs", dir), offsets("jobs", 2));
    assert_eq!(first_words("dump", dir), ["offset=0"]);

    // The messages also show that there is such a stream. Its directory is gone if a backup without it was restored.
    std::fs::remove_dir_all(dir.join("streams")).unwrap();
    assert_eq!(first_words("peek --stream jobs", dir), offsets("jobs", 2));
    let (code, _, error) = ironbus("peek --stream bills", dir);
    assert_eq!(code, 2, "{error}");
    assert_all_in(&error, &["there is no stream \"bills\""]);

    // The first segment of the shared log is damaged, so nobody knows which offsets the later messages have.
    let shared = dir.join("shared-wal");
    std::fs::remove_dir_all(&shared).unwrap();
    write_log(&shared);
    damage(&shared, 7);
    std::fs::create_dir_all(dir.join(ORDERS)).unwrap();
    let (code, human, error) = ironbus("dump --stream orders", dir);
    assert_eq!((code, &*human), (4, ""), "{error}");
    assert_all_in(&error, &["shared-wal"]);
}

/// Damage in one partition is shown, and does not hide the messages of the others.
#[test]
fn all_partitions_are_shown_although_one_is_damaged() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let parts = [0, 1, 2].map(|part| dir.join(format!("pstreams/6f7264657273/p-{part:08x}")));
    write_log(dir);
    for part in &parts {
        write_log(part);
    }
    damage(&parts[0], 5);
    for is_broken in [false, true] {
        if is_broken {
            std::fs::remove_file(&segments(&parts[1])[1]).unwrap();
        }
        let (code, human, error) = ironbus("dump --stream orders", dir);
        assert_eq!(code, 3, "{error}");
        let count = |part: u32| {
            let start = format!("stream=\"orders\" partition={part} offset=");
            human
                .lines()
                .filter(|line| line.starts_with(&start))
                .count()
        };
        let second = if is_broken { 0 } else { 40 };
        assert_eq!([0, 1, 2].map(count), [39, second, 40]);
        let note =
            "partition=0 note: 1 record(s) are damaged and were not shown\n  offsets 5 to 5 ";
        assert_all_in(&human, &[note]);
        let (_, json, _) = ironbus("dump --stream orders --json", dir);
        let loss = "\n{\"stream\":\"orders\",\"partition\":0,\"loss\":{\"bytes\":84,";
        assert_all_in(&json, &[loss]);
    }
    let (code, _, error) = ironbus("dump --stream orders --partition 1", dir);
    assert_eq!(code, 4, "{error}");
    assert_all_in(&error, &["pstreams/6f7264657273/p-00000001"]);

    // Nobody has to know about a partition whose messages are not wanted.
    let (code, human, _) = ironbus("peek --stream orders --limit 5", dir);
    assert_eq!((code, human.lines().count()), (3, 5 + 2), "{human}");
    assert_eq!(ironbus("dump", dir).0, 0);
    let (code, _, error) = ironbus("dump --stream orders --json --digests", dir);
    assert_eq!(code, 3);
    assert_all_in(&error, &["discard partial output"]);
}

#[test]
fn what_is_missing_is_said() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let dead_letters = dir.join("dlq");
    for log in [dir, &dead_letters] {
        write_log(log);
        for record in [5, 6, 37] {
            damage(log, record);
        }
        cut_off(log);
    }

    // It is missing before it is given up and after. The repair cuts the last one off.
    for repaired in [false, true] {
        for (command, name) in [("dump", "offset"), ("dump --dlq", "dlq_offset")] {
            let (code, human, _) = ironbus(command, dir);
            assert_eq!(code, 3, "{human}");
            let shown = human.lines().filter(|line| line.starts_with(name));
            assert_eq!(shown.count(), 36, "{human}");
            assert_all_in(
                &human,
                &[
                    "note: 3 record(s) are damaged and were not shown\n  offsets 5 to 6 segment 0 bytes [484, 652) ",
                    "\n  offsets 37 to 37 segment 2 bytes [148, 232) ",
                ],
            );
            let (code, json, _) = ironbus(&format!("{command} --json"), dir);
            assert_eq!(code, 3, "{json}");
            assert_eq!(json.lines().count(), 37, "{json}");
            let (bytes, tail) = if repaired {
                (252, "]}}")
            } else {
                (318, ",{\"segment\":2,\"start\":316,\"end\":382,")
            };
            assert_all_in(
                json.lines().last().unwrap(),
                &[
                    &format!("{{\"loss\":{{\"bytes\":{bytes},\"events\":[{{\"segment\":0,\"start\":484,\"end\":652,"),
                    "\"first_offset\":5,\"last_offset\":6},",
                    &format!("\"first_offset\":37,\"last_offset\":37}}{tail}"),
                ],
            );
        }
        let (code, human, _) = ironbus("dlq ls", dir);
        assert_eq!(code, 3, "{human}");
        assert_all_in(
            &human,
            &[
                "dlq: 36 dead-letter record(s)\n  default stream: 36 record(s), 36 not redriven\n",
                "note: 3 dead-letter record(s) are damaged and not counted",
            ],
        );
        let (code, json, _) = ironbus("dlq ls --json", dir);
        assert_eq!(code, 3, "{json}");
        assert_all_in(
            &json,
            &[
                "\"records\":36,\"damaged_records\":3,\"logs\":[{\"stream\":\"\",",
                "\"damaged_records\":3}],\"ok\":false,\"exit_code\":3}",
            ],
        );
        let (code, _, error) = ironbus("dlq purge", dir);
        assert_eq!(code, 1, "{error}");
        let expected = "would DELETE 36 dead-letter record(s) and others that cannot be read of";
        assert_all_in(&error, &[expected]);
        let (code, json, _) = ironbus("stream ls --json", dir);
        assert_eq!(code, 0, "{json}");
        assert_all_in(&json, &["\"records\":36,\"has_loss\":true"]);
        let (code, human, _) = ironbus("stream ls", dir);
        assert_eq!(code, 0, "{human}");
        assert_all_in(
            &human,
            &["stream (default) records=36 range=[0, ", ") LOSS\n"],
        );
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
        assert_unchanged(&data, &before);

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
            "re-injected 38 of 38 dead-letter record(s) as 38 message(s) (0 already redriven)",
            "note: 2 more dead-letter record(s) are damaged and cannot be redriven",
        ],
    );
    let (code, human, _) = ironbus("admin dlq-redrive", &data);
    assert_eq!(code, 0, "{human}");
    assert_all_in(&human, &["re-injected 0 of 38 dead-letter record(s)"]);
}

/// What is lost in a named stream counts like what is lost in the default one, and each start adds what it finds.
#[test]
fn losses_of_all_streams_are_reported() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let logs = [dir.to_path_buf(), dir.join(ORDERS)];
    for log in &logs {
        write_log(log);
    }
    for (record, damaged, lost) in [(7, &logs[1..], 1), (20, &logs[..], 3)] {
        for log in damaged {
            damage(log, record);
        }
        let settings = ["--damaged-segments", "accept"];
        let (broker, health) = Broker::start_with_health(dir, &settings);
        // Each record has 84 bytes.
        let bytes = 84 * damaged.len();
        assert_all_in(
            &metrics(&health),
            &[
                &format!("\nironbus_recovery_data_loss_bytes {bytes}\n"),
                &format!("\nironbus_records_skipped {lost}\n"),
            ],
        );
        let report = Command::new(env!("CARGO_BIN_EXE_ironbus"))
            .args(["report", "recovery", "--addr", &health])
            .output()
            .unwrap();
        let runs = if lost == 1 { 1 } else { 2 };
        assert_all_in(
            &String::from_utf8(report.stdout).unwrap(),
            &[
                &format!("  recovery runs:         {runs}\n"),
                &format!("  recovery truncated B:  {bytes}\n"),
                &format!("  records skipped:       {lost}\n"),
                &format!("    corrupt_record_body    {bytes}\n"),
            ],
        );
        broker.stop();
    }
}
