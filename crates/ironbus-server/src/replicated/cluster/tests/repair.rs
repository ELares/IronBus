// SPDX-License-Identifier: MIT OR Apache-2.0
//! Nodes whose disks have damaged something.

use super::*;
use crate::replicated::link::Needs;
use ironbus_core::types::RecordFlags;
use ironbus_storage::check::{Extent, LogCheck};
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::naming::segment_file_name;

/// The nodes begin a check so often.
const OFTEN: Duration = Duration::from_millis(500);

/// Where the first message of a segment begins, and where it ends.
const FIRST: (u64, u64) = (64, 208);

/// A cluster of three with a log in `orders`, which has four segments with three messages each, and one more in the last one. Returns the
/// files of the broker, too.
fn with_log() -> (Machines, ReplicatedFs<Disk>) {
    with_checks(OFTEN)
}

fn with_checks(check_time: Duration) -> (Machines, ReplicatedFs<Disk>) {
    let mut machines = Machines::new(3);
    machines.settings.check_time = check_time;
    (1..=3).for_each(|node| machines.start(node, |_| {}));
    let (_, _, files) = machines.wait_for_leader();
    write_log(&files, 13);
    let expected = segments(&files);
    assert_eq!(expected.len(), 5, "{:?}", expected.keys());
    for node in 1..=3 {
        machines.wait_until("a node does not have the log", || {
            segments(&machines.files(node)) == expected
        });
    }
    (machines, files)
}

/// Writes a log with so many messages.
fn write_log<F: Filesystem + Clone>(files: &F, count: u8) {
    let config = LogConfig::new(64 + 3 * 144).unwrap();
    let dir = files.subdir("orders").unwrap();
    let mut log = Log::open(dir, ManualClock::new(), config).unwrap();
    for number in 1..=count {
        let message = Append {
            timestamp_ms: 1,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: &[number; 100],
        };
        log.append(&message).unwrap();
    }
    log.sync().unwrap();
}

/// What the files of the log have in them.
fn segments<F: Filesystem>(files: &F) -> BTreeMap<String, Vec<u8>> {
    let mut all = content(&files.subdir("orders").unwrap());
    all.retain(|name, _| ironbus_storage::naming::parse_segment_file_name(name).is_some());
    all
}

/// The disk of this node changes the first message of a segment.
fn damage(machines: &Machines, node: u64, segment_id: u64) {
    let dir = machines.files(node).subdir("orders").unwrap();
    let file = dir.open(&segment_file_name(segment_id)).unwrap();
    let mut bytes = [0; 30];
    file.read_exact_at(&mut bytes, FIRST.0 + 70).unwrap();
    let other = bytes.map(|byte| byte ^ 0x55);
    file.write_all_at(&other, FIRST.0 + 70).unwrap();
    file.sync_data().unwrap();
}

fn checks(machines: &Machines, node: u64) -> Checks {
    machines.cluster(node).status().checks
}

/// Each node has other damage, also the one that leads. Each gets the good bytes from another one, and keeps the rest of its files.
#[test]
fn damaged_bytes_come_from_another_node() {
    let (machines, files) = with_log();
    let expected = segments(&files);
    let versions = [1, 2, 3].map(|node| machines.version(node));
    // The last one is not finished.
    for (node, segment_id) in [(1, 0), (2, 4), (3, 2), (1, 3)] {
        damage(&machines, node, segment_id);
    }
    for (node, count) in [(1, 2), (2, 1), (3, 1)] {
        machines.wait_until("the damage is still there", || {
            segments(&machines.files(node)) == expected
        });
        machines.wait_until("the node does not say it", || {
            let checks = checks(&machines, node);
            (checks.repaired, checks.damaged) == (count, 0) && checks.ended.is_some()
        });
    }
    assert_eq!(versions, [1, 2, 3].map(|node| machines.version(node)));
}

/// All nodes have the same damage. They say so, and try it again and again. As soon as one of them has good bytes, all others get them.
#[test]
fn damage_stays_until_somebody_has_good_bytes() {
    let (machines, files) = with_log();
    let expected = segments(&files);
    for node in 1..=3 {
        damage(&machines, node, 1);
    }
    for node in 1..=3 {
        machines.wait_until("the node does not say that it has damage", || {
            checks(&machines, node).damaged == 1
        });
    }
    let name = segment_file_name(1);
    let file = machines.files(2).subdir("orders").unwrap().open(&name);
    file.unwrap().write_all_at(&expected[&name], 0).unwrap();
    for node in 1..=3 {
        machines.wait_until("the damage is still there", || {
            segments(&machines.files(node)) == expected && checks(&machines, node).damaged == 0
        });
    }
    let repaired = [1, 2, 3].map(|node| checks(&machines, node).repaired);
    assert_eq!(repaired, [1, 0, 1]);
}

/// The leader has written this much of the next message, and all nodes have it.
fn write_next_message(machines: &Machines, files: &ReplicatedFs<Disk>, len: usize) {
    let longer = InMemoryFs::new();
    write_log(&longer, 14);
    let name = segment_file_name(4);
    let message = &segments(&longer)[&name][208..208 + len];
    let file = files.subdir("orders").unwrap().open(&name).unwrap();
    file.write_all_at(message, 208).unwrap();
    file.sync_data().unwrap();
    for node in 1..=3 {
        machines.wait_until("the bytes do not arrive", || {
            segments(&machines.files(node))[&name][208..208 + len] == *message
        });
    }
}

/// For so many ticks, none of these nodes says that there is damage.
fn stay_good(machines: &Machines, nodes: &[u64], ticks: u32) {
    let start = Instant::now();
    while start.elapsed() < ticks * machines.settings.tick {
        for node in nodes {
            let checks = checks(machines, *node);
            assert_eq!((checks.repaired, checks.damaged), (0, 0));
        }
        std::thread::sleep(FULL_TIME);
    }
}

/// A long message comes in several pieces. Nobody takes the first ones for damage while the others are still on their way.
#[test]
fn a_message_that_is_only_half_there_is_no_damage() {
    let (machines, files) = with_log();
    for len in (9..=144).step_by(9) {
        write_next_message(&machines, &files, len);
        stay_good(&machines, &[1, 2, 3], 8);
    }
}

/// If the leader fails while it writes a long message, the other nodes keep a part of it until there is a next one, which removes it. That
/// is no damage either, however long it takes.
#[test]
fn nobody_calls_it_damage_while_no_node_leads() {
    let (mut machines, files) = with_log();
    write_next_message(&machines, &files, 100);
    let leader = machines.cluster(1).status().leader.unwrap();
    let [left, other] = [leader % 3 + 1, (leader + 1) % 3 + 1];
    machines.stop(leader);
    machines.stop(other);
    stay_good(&machines, &[left], 150);
    // Here, the next one does not remove it.
    machines.start(other, |_| {});
    machines.wait_until("the node has not looked at it", || {
        checks(&machines, left).damaged == 1
    });
}

/// A whole file is gone, so nobody can say which bytes are wrong. The node says that, and notices it when the file is there again.
#[test]
fn a_node_says_that_a_file_is_missing() {
    let (machines, _) = with_log();
    let dir = machines.files(1).subdir("orders").unwrap();
    let name = segment_file_name(2);
    let bytes = read(&dir, &name).unwrap();
    dir.remove(&name).unwrap();
    machines.wait_until("the node does not say it", || {
        checks(&machines, 1).damaged == 1
    });
    write(&dir, &name, &bytes);
    machines.wait_until("the node still says it", || {
        checks(&machines, 1).damaged == 0
    });
}

/// They are not only in the memory of the system when the node stops.
#[test]
fn good_bytes_get_to_the_disk() {
    let (mut machines, files) = with_log();
    let expected = segments(&files);
    // After that, there is nothing else that has to be saved.
    (1..=3).for_each(|node| machines.stop(node));
    (1..=3).for_each(|node| machines.start(node, |_| {}));
    machines.wait_for_leader();
    damage(&machines, 1, 1);
    machines.wait_until("the damage is still there", || {
        segments(&machines.files(1)) == expected
    });
    machines.stop(1);
    let disk = machines.disk(1).0.inner().clone();
    let name = segment_file_name(1);
    let dir = disk.subdir(FILES_DIR).unwrap().subdir("orders").unwrap();
    let saved = dir.open(&name).unwrap().durable_snapshot();
    assert_eq!(saved, expected[&name]);
}

/// The bytes are for the files that the node had at that time, and not for those that it may have got since.
#[test]
fn good_bytes_are_for_certain_files() {
    let (machines, files) = with_checks(PATIENCE * 10);
    for node in 1..=3 {
        machines.wait_until("the node does not look at its files", || {
            checks(&machines, node).ended.is_some()
        });
    }
    let name = segment_file_name(1);
    let expected = &segments(&files)[&name];
    damage(&machines, 1, 1);
    let dir = machines.files(1).subdir("orders").unwrap();
    let mut log = LogCheck::new(dir, Arc::new(|_| Ok(()))).unwrap();
    let found = log.next_damage().unwrap();
    let version = machines.version(1);
    for (version, is_right) in [(version + 1, false), (version, true)] {
        let (answer, all_answers) = channel();
        let repair = Repair {
            version,
            path: format!("orders/{name}"),
            part: found[0].part(0).unwrap(),
            good: expected[64..208].to_vec(),
            answer,
        };
        let inputs = &machines.cluster(1).shared.inputs;
        inputs.send(Input::Repair(repair)).unwrap();
        assert_eq!(all_answers.recv().unwrap().unwrap(), is_right);
        assert_eq!(segments(&machines.files(1))[&name] == *expected, is_right);
    }
}

/// Another node can also send something else than what is needed.
#[test]
fn a_node_does_not_believe_everything() {
    let (mut machines, files) = with_log();
    let expected = segments(&files);
    let (name, other) = (segment_file_name(1), segment_file_name(2));
    let greeting = machines.cluster(2).shared.greeting();
    machines.stop(2);
    machines.stop(3);
    let listener = TcpListener::bind(machines.settings.nodes[&2].as_str()).unwrap();
    listener.set_nonblocking(true).unwrap();
    damage(&machines, 1, 1);
    let (answer, all_answers) = channel();
    let inputs = &machines.cluster(1).shared.inputs;
    inputs.send(Input::FilesWereRead(answer)).unwrap();
    let (_, last_change) = all_answers.recv().unwrap();

    // Someone who says to be node 2, and knows the secret.
    let mut count = 0;
    machines.wait_until("the damage is still there", || {
        let Ok((caller, _)) = listener.accept() else {
            return segments(&machines.files(1)) == expected;
        };
        caller.set_nonblocking(false).unwrap();
        let secret = machines.settings.secret.as_deref();
        let Ok((mut link, ..)) = Link::answer(caller, &greeting, secret, &Arc::default()) else {
            return false;
        };
        let Ok(Request::Bytes(needs)) = link.next_request() else {
            return false;
        };
        let right = Needs {
            log: "orders".to_owned(),
            segment_id: 1,
            extent: Extent {
                start: FIRST.0,
                end: Some(FIRST.1),
            },
            last_change: needs.last_change,
        };
        assert_eq!(needs, right);
        assert!(needs.last_change >= last_change.index);
        assert_ne!(segments(&machines.files(1)), expected);
        let garbage = vec![b'x'; 144];
        let parts = match count {
            0 => vec![&expected[&other][..64], &expected[&name][64..208]],
            1 => vec![&expected[&name][..64], &garbage],
            2 => vec![&expected[&name][..64], &expected[&name][64..208], &garbage],
            _ => vec![&expected[&name][..64]],
        };
        count += 1;
        for part in parts {
            if link.wait_until_ready().is_err() || link.send_files(part, false).is_err() {
                return false;
            }
        }
        let _ = link.wait_until_ready();
        let _ = link.send_files(&[], true);
        false
    });
    assert_eq!(count, 3);
}

/// What node `to` gives node `from`: the header of the segment, and the bytes. Otherwise, why it does not.
fn ask(machines: &Machines, (from, to): (u64, u64), needs: &Needs) -> Result<Vec<u8>, String> {
    let ask = || {
        let (mut link, ..) = machines.cluster(from).shared.call(to)?;
        link.ask_for(needs)?;
        let mut all = Vec::new();
        for _ in 0..10 {
            let files = link.next_files()?;
            all.extend(files.part());
            if files.is_last {
                return Ok(all);
            }
        }
        panic!("it sends more and more");
    };
    ask().map_err(|error: LinkError| error.to_string())
}

/// A node only gives what is certainly good.
#[test]
fn a_node_says_why_it_has_no_good_bytes() {
    let (mut machines, files) = with_log();
    let needs = Needs {
        log: "orders".to_owned(),
        segment_id: 1,
        extent: Extent {
            start: FIRST.0,
            end: Some(FIRST.1),
        },
        last_change: 1,
    };
    let bytes = &segments(&files)[&segment_file_name(1)];
    assert_eq!(ask(&machines, (1, 2), &needs).unwrap(), bytes[..208]);

    let other = |change: &dyn Fn(&mut Needs)| {
        let mut needs = needs.clone();
        change(&mut needs);
        needs
    };
    let log = |name: &'static str| other(&|needs| needs.log = name.to_owned());
    for (needs, why) in [
        (log("other"), "it does not have this log"),
        (log("orders/other"), "it does not have this log"),
        (log("../raft"), "single path component"),
        (log("orders/"), "single path component"),
        (
            other(&|needs| needs.segment_id = 9),
            "it does not have this segment",
        ),
        (
            other(&|needs| needs.extent.end = Some(10_000)),
            "it does not have all of these bytes",
        ),
        (
            other(&|needs| needs.last_change = 1000),
            "it does not have all changes itself yet",
        ),
    ] {
        let answer = ask(&machines, (1, 2), &needs).unwrap_err();
        assert!(answer.contains(why), "{answer}, not {why}");
    }

    // After its start, a node does not know what it had before. Only another one can tell.
    (1..=3).for_each(|node| machines.stop(node));
    machines.start(2, |_| {});
    let files = |machines: &Machines, node| machines.cluster(node).status().figures.files;
    std::thread::sleep(20 * machines.settings.tick);
    assert_eq!(files(&machines, 2), None);
    machines.start(3, |_| {});
    machines.wait_until("the nodes do not find each other", || {
        [2, 3].iter().all(|node| files(&machines, *node).is_some())
    });
}
