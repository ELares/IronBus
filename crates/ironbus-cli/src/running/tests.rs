// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use crate::tests::test_serve_config;
use ironbus_core::types::RecordFlags;
use ironbus_storage::log::Append;
use std::os::unix::fs::FileExt;
use std::time::Instant;

/// The broker looks at the files of its own data directory, while it writes there.
#[test]
fn a_broker_looks_for_damage_in_its_data_directory() {
    let dir = tempfile::tempdir().unwrap();
    let config = ServeConfig {
        max_segment_bytes: 1000,
        ..test_serve_config(1024, 1024)
    };
    let mut engine = crate::open_disk_engine(dir.path(), &config, &[], &[]).unwrap();
    let mut publish = |count: u8| {
        for number in 0..count {
            let message = Append {
                timestamp_ms: 1,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &[number; 100],
            };
            engine.produce(&message).unwrap();
        }
    };
    publish(30);

    let often = Duration::from_millis(10);
    let start = |data_dir: Option<&Path>, config: &ServeConfig| {
        check_disk(data_dir, config, often).unwrap()
    };
    let check = start(Some(dir.path()), &config).unwrap();
    let metrics = check.metrics();
    let wait_until = |what: &str, is_so: &dyn Fn() -> bool| {
        let start = Instant::now();
        while !is_so() {
            assert!(start.elapsed() < Duration::from_secs(60), "{what}");
            std::thread::sleep(Duration::from_millis(1));
        }
    };
    wait_until("no check has ended", &|| metrics.ended() != 0);
    assert_eq!(metrics.damaged(), 0);
    let segment = dir.path().join("seg-0000000000000001.log");
    let segment = std::fs::File::options().write(true).open(segment).unwrap();
    segment.write_all_at(b"damage", 150).unwrap();
    publish(30);
    wait_until("the damage was not found", &|| metrics.damaged() == 1);

    // A broker in memory has no files, and with a compaction, not everything that looks like damage is one.
    assert!(start(None, &config).is_none());
    let compacts = ServeConfig {
        compact: true,
        ..config.clone()
    };
    assert!(start(Some(dir.path()), &compacts).is_none());
}
