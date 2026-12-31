// SPDX-License-Identifier: MIT OR Apache-2.0
//! Nodes whose disks have damaged something.

use super::*;
use crate::replicated::identity::read_card;
use crate::replicated::link::Needs;
use crate::replicated::node::Files;
use ironbus_core::types::RecordFlags;
use ironbus_storage::check::{Extent, LogCheck};
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::naming::segment_file_name;

/// The nodes begin a check so often.
const OFTEN: Duration = Duration::from_millis(500);

/// They do not begin another one after the first one.
const ONCE: Duration = Duration::from_secs(10 * 60);

/// Where the first message of a segment begins, and where it ends.
const FIRST: (u64, u64) = (64, 208);

/// A cluster of three with a log in `orders`, which has four segments with three messages each, and one more in the last one. Returns the
/// files of the broker, too.
fn with_log() -> (Machines, ReplicatedFs<Disk>) {
    with_checks(OFTEN)
}

fn with_checks(check_time: Duration) -> (Machines, ReplicatedFs<Disk>) {
    start(Machines::new(3), check_time)
}

/// The same for a test in which no node may get all files, and the same one has to lead all the time. A node that is silent for ten ticks can
/// get all files, and that happens on a busy machine. So they are longer here.
fn with_long_ticks(check_time: Duration) -> (Machines, ReplicatedFs<Disk>) {
    let mut machines = Machines::new(3);
    machines.settings.tick = TICK;
    start(machines, check_time)
}

fn start(mut machines: Machines, check_time: Duration) -> (Machines, ReplicatedFs<Disk>) {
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
    write_messages(files.subdir("orders").unwrap(), 3, count);
}

/// Writes `count` messages into the log in `dir`, and `most` of them into each segment.
fn write_messages<F: Filesystem + Clone>(dir: F, most: u64, count: u8) {
    let config = LogConfig::new(64 + most * 144).unwrap();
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
    damage_at(&dir, segment_id, FIRST.0 + 70);
}

/// The disk changes something in a segment of the log in `dir`.
fn damage_at<F: Filesystem>(dir: &F, segment_id: u64, place: u64) {
    let file = dir.open(&segment_file_name(segment_id)).unwrap();
    let mut bytes = [0; 30];
    file.read_exact_at(&mut bytes, place).unwrap();
    let other = bytes.map(|byte| byte ^ 0x55);
    file.write_all_at(&other, place).unwrap();
    file.sync_data().unwrap();
}

/// Waits until each node has looked at all its files once.
fn wait_for_checks(machines: &Machines) {
    for node in 1..=3 {
        machines.wait_until("a check does not end", || {
            checks(machines, node).ended.is_some()
        });
    }
}

fn checks(machines: &Machines, node: u64) -> Checks {
    machines.cluster(node).status().checks
}

/// Each node has other damage, also the one that leads. Each gets the good bytes from another one, and keeps the rest of its files.
#[test]
fn damaged_bytes_come_from_another_node() {
    let (machines, files) = with_long_ticks(OFTEN);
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

/// The broker has found some damage, and ends because of that. So its node looks at everything at once, and repairs all that is damaged in
/// the same file. Nobody has to give it all files, and the others do not even notice it.
#[test]
fn known_damage_is_repaired_at_once() {
    let (machines, files) = with_long_ticks(ONCE);
    write_messages(files.subdir("many").unwrap(), 9, 10);
    let all = |node| content(&machines.files(node).subdir("many").unwrap());
    let expected = content(&files.subdir("many").unwrap());
    for node in 1..=3 {
        machines.wait_until("a node does not have the log", || all(node) == expected);
    }
    wait_for_checks(&machines);
    let status = machines.cluster(1).status();
    let (bad, term) = (status.leader.unwrap(), status.figures.term);
    let versions = [1, 2, 3].map(|node| machines.version(node));
    let dir = machines.files(bad).subdir("many").unwrap();
    let messages = (0..7).step_by(2).map(|number| 64 + number * 144 + 70);
    // The last one is the end of the file. Nobody looks at it as long as there are damaged messages.
    for place in messages.chain([64 + 9 * 144 + 1]) {
        damage_at(&dir, 0, place);
    }
    files.close();
    machines.cluster(bad).files_are_damaged(term);
    machines.wait_until("the damage is still there", || all(bad) == expected);
    wait_for_good_files(&machines, bad);
    let checks = checks(&machines, bad);
    assert_eq!((checks.repaired, checks.damaged), (5, 0));
    let mut expected = versions;
    expected[usize::try_from(bad - 1).unwrap()] += 1;
    assert_eq!([1, 2, 3].map(|node| machines.version(node)), expected);
}

/// Waits until the node says that its files are good again.
fn wait_for_good_files(machines: &Machines, node: u64) {
    let start = Instant::now();
    loop {
        assert!(start.elapsed() < PATIENCE);
        let event = machines.cluster(node).next_event(FULL_TIME);
        if matches!(event, Some(Event::GoodFiles)) {
            return;
        }
    }
}

/// One of two damaged files is damaged everywhere. So the node does not take its files for good ones because of the other. When another
/// node has good bytes, it gets them without a new check.
#[test]
fn a_node_is_only_good_again_if_everything_is_repaired() {
    let (machines, files) = with_checks(ONCE);
    let expected = segments(&files);
    wait_for_checks(&machines);
    let status = machines.cluster(1).status();
    let (bad, term) = (status.leader.unwrap(), status.figures.term);
    (1..=3).for_each(|node| damage(&machines, node, 1));
    damage(&machines, bad, 2);
    files.close();
    machines.cluster(bad).files_are_damaged(term);
    machines.wait_until("nobody has looked at the files", || {
        let checks = checks(&machines, bad);
        (checks.repaired, checks.damaged) == (1, 1)
    });
    let start = Instant::now();
    while start.elapsed() < 20 * machines.settings.tick {
        let event = machines.cluster(bad).next_event(FULL_TIME);
        assert!(!matches!(event, Some(Event::GoodFiles)));
        // It goes on trying for 100 ticks, and says so. The others wait for that.
        let files = machines.cluster(bad).shared.good_files().unwrap();
        assert!(files.is_in_repair || start.elapsed() > 80 * machines.settings.tick);
    }
    heal(&machines, bad % 3 + 1, &expected);
    wait_for_good_files(&machines, bad);
    assert_eq!(segments(&machines.files(bad)), expected);
}

/// The second segment of this node gets what is expected there.
fn heal(machines: &Machines, node: u64, expected: &BTreeMap<String, Vec<u8>>) {
    let name = segment_file_name(1);
    let dir = machines.files(node).subdir("orders").unwrap();
    let file = dir.open(&name).unwrap();
    file.write_all_at(&expected[&name], 0).unwrap();
}

/// A node could not read one of its logs, so nobody knows whether that has other damage. It does not take its files for good ones then,
/// although it has repaired all that it knows of.
#[test]
fn a_node_is_only_good_again_if_it_has_read_everything() {
    for could_read_all in [true, false] {
        let (machines, files) = with_checks(ONCE);
        let expected = segments(&files);
        // It is the first one that the node reads.
        write_messages(files.subdir("first").unwrap(), 9, 10);
        let all = |node| content(&machines.files(node).subdir("first").unwrap());
        for node in 1..=3 {
            let first = content(&files.subdir("first").unwrap());
            machines.wait_until("a node does not have the log", || all(node) == first);
        }
        wait_for_checks(&machines);
        let status = machines.cluster(1).status();
        let (bad, term) = (status.leader.unwrap(), status.figures.term);
        (1..=3).for_each(|node| damage(&machines, node, 1));
        files.close();
        let control = &machines.disk(bad).1;
        control.fail_open_on(u64::from(!could_read_all));
        machines.cluster(bad).files_are_damaged(term);
        machines.wait_until("nobody has looked at the files", || {
            checks(&machines, bad).damaged == 1
        });
        assert!(!control.is_failure_pending());
        heal(&machines, bad % 3 + 1, &expected);
        machines.wait_until("the damage is still there", || {
            segments(&machines.files(bad)) == expected
        });
        let mut is_good = false;
        let start = Instant::now();
        while !is_good && start.elapsed() < 20 * machines.settings.tick {
            let event = machines.cluster(bad).next_event(FULL_TIME);
            is_good = matches!(event, Some(Event::GoodFiles));
        }
        assert_eq!(is_good, could_read_all);
    }
}

/// Nobody needs a check that is done in the background to be over soon. But a node with damaged files cannot help the others.
#[test]
fn a_check_rests_unless_the_node_waits_for_it() {
    let (machines, _) = with_checks(ONCE);
    // Nobody looks at the files before the node has all changes.
    wait_for_checks(&machines);
    let shared = &machines.cluster(1).shared;
    let files = shared.good_files().unwrap();
    for is_in_repair in [false, true] {
        let step = shared.step(Files {
            is_in_repair,
            ..files
        });
        let (work, start) = (Duration::from_millis(100), Instant::now());
        std::thread::sleep(work);
        step(1 << 20).unwrap();
        assert_eq!(start.elapsed() < 8 * work, is_in_repair);
    }
}

/// A whole file is gone, so nobody can say which bytes are wrong. The broker of a node that leads goes on, and the node only says that. It
/// notices it when the file is there again.
#[test]
fn a_leader_says_that_a_file_is_missing() {
    let (machines, _) = with_long_ticks(OFTEN);
    let leader = machines.cluster(1).status().leader.unwrap();
    let version = machines.version(leader);
    let dir = machines.files(leader).subdir("orders").unwrap();
    let name = segment_file_name(2);
    let bytes = read(&dir, &name).unwrap();
    dir.remove(&name).unwrap();
    machines.wait_until("the node does not say it", || {
        checks(&machines, leader).damaged == 1
    });
    write(&dir, &name, &bytes);
    machines.wait_until("the node still says it", || {
        checks(&machines, leader).damaged == 0
    });
    let status = machines.cluster(leader).status();
    assert_eq!(
        (status.leader, machines.version(leader)),
        (Some(leader), version)
    );
}

/// Any other node gets all files. If the file is also missing there, it does not get them again and again.
#[test]
fn a_node_that_lacks_a_file_gets_all_files() {
    for is_everywhere in [false, true] {
        let (mut machines, files) = with_checks(ONCE);
        let expected = segments(&files);
        wait_for_checks(&machines);
        let leader = machines.cluster(1).status().leader.unwrap();
        let bad = leader % 3 + 1;
        let name = segment_file_name(2);
        machines.stop(bad);
        for node in if is_everywhere { 1..=3 } else { bad..=bad } {
            let dir = machines.files(node).subdir("orders").unwrap();
            dir.remove(&name).unwrap();
        }
        machines.start(bad, |_| {});
        let damaged = u64::from(is_everywhere);
        machines.wait_until("the node does not get new files", || {
            let has_file = segments(&machines.files(bad)) == expected;
            let checks = checks(&machines, bad);
            let is_checked = checks.ended.is_some() && checks.damaged == damaged;
            machines.version(bad) > 1 && is_checked && has_file != is_everywhere
        });
        let version = machines.version(bad);
        std::thread::sleep(40 * machines.settings.tick);
        assert_eq!(machines.version(bad), version);
        // It has looked at it again since.
        let checks = checks(&machines, bad);
        assert_eq!((checks.repaired, checks.damaged), (0, damaged));
    }
}

/// Only its next start reads who a node is, and is refused without that. So each check writes it again.
#[test]
fn a_node_does_not_forget_who_it_is() {
    let (mut machines, _) = with_checks(OFTEN);
    let disk = machines.disks[0].0.clone();
    let card = read_card(&disk);
    assert!(card.is_some());
    let file = disk.open("node.ckpt").unwrap();
    let bytes = usize::try_from(file.len().unwrap()).unwrap();
    file.write_all_at(&vec![0xff; bytes], 0).unwrap();
    machines.wait_until("the disk does not have it again", || {
        read_card(&disk) == card
    });
    machines.stop(1);
    machines.start(1, |_| {});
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
