// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use crate::obs::tests::logged;
use ironbus_core::clock::ManualClock;
use ironbus_core::types::RecordFlags;
use ironbus_storage::fault::{FaultControl, FaultFs};
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::log::{Append, Log, LogConfig};
use ironbus_storage::naming::parse_segment_file_name;

type Disk = FaultFs<InMemoryFs>;

/// How long a test waits for something at most.
const PATIENCE: Duration = Duration::from_secs(60);

const OFTEN: Duration = Duration::from_millis(20);

/// The logs of the tests.
const LOGS: [&str; 3] = ["", "orders", "orders/part-1"];

/// Each segment has three messages of 144 bytes behind its header.
const HEADER: u64 = 64;
const LEN: u64 = 144;

/// A disk with [`LOGS`] of 13 messages. So each has four finished segments, and one with a single message.
fn disk() -> (Disk, FaultControl) {
    let (disk, control) = FaultFs::new(InMemoryFs::new());
    for path in LOGS {
        let config = LogConfig::new(HEADER + 3 * LEN).unwrap();
        let mut log = Log::open(dir_of(&disk, path), ManualClock::new(), config).unwrap();
        (1..=13).for_each(|number| append(&mut log, number));
        log.sync().unwrap();
    }
    (disk, control)
}

fn append<F: Filesystem, C: Clock>(log: &mut Log<F, C>, number: u8) {
    let message = Append {
        timestamp_ms: 1,
        flags: RecordFlags::EMPTY,
        key: b"",
        headers: b"",
        payload: &[number; 100],
    };
    log.append(&message).unwrap();
}

fn dir_of(disk: &Disk, path: &str) -> Disk {
    let names = path.split('/').filter(|name| !name.is_empty());
    names.fold(disk.clone(), |dir, name| dir.subdir(name).unwrap())
}

/// The disk changes something in the message `index` of a segment.
fn damage(disk: &Disk, path: &str, segment_id: u64, index: u64) {
    let file = dir_of(disk, path).open(&segment_file_name(segment_id));
    let (file, place) = (file.unwrap(), HEADER + index * LEN + 70);
    let mut bytes = [0; 30];
    file.read_exact_at(&mut bytes, place).unwrap();
    file.write_all_at(&bytes.map(|byte| byte ^ 0x55), place)
        .unwrap();
}

fn wait_until(what: &str, is_so: impl Fn() -> bool) {
    let start = Instant::now();
    while !is_so() {
        assert!(start.elapsed() < PATIENCE, "{what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// What a check looks at once, on this thread.
struct Once {
    shared: Shared,
    damaged: BTreeSet<String>,
}

impl Once {
    fn new() -> Once {
        Once {
            shared: Shared::new(Duration::ZERO),
            damaged: BTreeSet::new(),
        }
    }

    /// Returns what it has logged, and how many files are damaged now.
    fn check(&mut self, disk: &Disk) -> (Vec<String>, u64) {
        let lines = logged(|| {
            let step: Step = Arc::new(|_| Ok(()));
            self.shared
                .check_all(disk, &step, &mut self.damaged)
                .unwrap();
        });
        (lines, self.shared.metrics.damaged())
    }
}

#[test]
fn a_check_says_once_which_files_are_damaged() {
    let (disk, _) = disk();
    let mut once = Once::new();
    assert_eq!(once.check(&disk), (vec![], 0));

    // In finished segments, and in the last message of all.
    damage(&disk, "", 1, 0);
    damage(&disk, "orders/part-1", 2, 1);
    damage(&disk, "orders/part-1", 2, 2);
    damage(&disk, "orders", 4, 0);
    let (lines, count) = once.check(&disk);
    let files = [
        ("seg-0000000000000001.log", "offsets 3 to 3"),
        ("orders/seg-0000000000000004.log", "segment 4"),
        ("orders/part-1/seg-0000000000000002.log", "offsets 7 to 8"),
    ];
    assert_eq!((lines.len(), count), (3, 3), "{lines:#?}");
    for (file, what) in files {
        let is_about_it = |line: &&String| line.contains(&format!("\"file\":\"{file}\""));
        let line = lines
            .iter()
            .find(is_about_it)
            .unwrap_or_else(|| panic!("{file}: {lines:#?}"));
        assert!(line.contains(what), "{what}: {line}");
        assert!(line.contains("\"level\":\"ERROR\""), "{line}");
        assert!(line.contains("a file of this broker is damaged"), "{line}");
    }
    assert_eq!(once.check(&disk), (vec![], 3));

    // More of the same file is no news, but that of another one is.
    damage(&disk, "", 1, 2);
    damage(&disk, "", 3, 1);
    let (lines, count) = once.check(&disk);
    assert_eq!((lines.len(), count), (1, 4), "{lines:#?}");
    assert!(lines[0].contains("seg-0000000000000003.log"), "{lines:#?}");
}

/// Old segments are deleted at some time, also damaged ones.
#[test]
fn files_that_are_gone_are_not_damaged_any_more() {
    let (disk, _) = disk();
    let mut once = Once::new();
    for segment_id in [0, 2] {
        damage(&disk, "", segment_id, 1);
    }
    assert_eq!(once.check(&disk).1, 2);
    for (segment_id, left) in [(0, 1), (1, 1), (2, 0)] {
        disk.remove(&segment_file_name(segment_id)).unwrap();
        assert_eq!(once.check(&disk), (vec![], left), "{segment_id}");
    }
}

/// If one of the logs cannot be read, the check still looks at the others.
#[test]
fn an_error_in_one_log_does_not_keep_a_check_from_the_others() {
    let (disk, control) = disk();
    let mut once = Once::new();
    damage(&disk, "", 1, 1);
    damage(&disk, "orders/part-1", 1, 1);
    assert_eq!(once.check(&disk).1, 2);
    damage(&disk, "orders/part-1", 2, 1);
    // The first one that it opens now.
    control.fail_open_on(1);
    let step: Step = Arc::new(|_| Ok(()));
    let lines = logged(|| {
        let result = once.shared.check_all(&disk, &step, &mut once.damaged);
        assert!(result.is_err());
    });
    assert!(!control.is_failure_pending());
    assert_eq!(lines.len(), 1, "{lines:#?}");
    // This says nothing about what is damaged in the one that it could not read.
    assert_eq!(once.shared.metrics.damaged(), 3);
    assert_eq!(once.check(&disk), (vec![], 3));
}

/// The last message is not complete while the broker writes it.
#[test]
fn a_message_that_is_not_complete_yet_is_no_damage() {
    let (disk, _) = disk();
    let whole = disk.open(&segment_file_name(4)).unwrap();
    let mut end = [0; 50];
    whole.read_exact_at(&mut end, HEADER + LEN - 50).unwrap();
    for is_completed in [true, false] {
        // This stands for the space that is reserved for more.
        whole.write_all_at(&[0; 50], HEADER + LEN - 50).unwrap();
        let mut log = LogCheck::new(disk.clone(), Arc::new(|_| Ok(()))).unwrap();
        let damage = log.next_damage().unwrap();
        assert!(damage[0].can_be_unfinished(), "{damage:?}");
        let mut has_waited = false;
        let wait = || {
            has_waited = true;
            if is_completed {
                whole.write_all_at(&end, HEADER + LEN - 50)?;
            }
            Ok(())
        };
        let left = certain_damage(&mut log, damage.clone(), wait).unwrap();
        assert!(has_waited);
        let expected = if is_completed { vec![] } else { damage };
        assert_eq!(left, expected);
    }
}

/// Nothing else can be a message that is not complete yet, so nobody has to wait.
#[test]
fn damage_in_front_of_other_messages_is_certain_at_once() {
    let (disk, _) = disk();
    damage(&disk, "", 1, 1);
    let mut log = LogCheck::new(disk, Arc::new(|_| Ok(()))).unwrap();
    let damage = log.next_damage().unwrap();
    let wait = || panic!("there is nothing to wait for");
    assert_eq!(
        certain_damage(&mut log, damage.clone(), wait).unwrap(),
        damage
    );
}

#[test]
fn a_thread_looks_again_and_again() {
    let (disk, control) = disk();
    let clock = ManualClock::new();
    clock.set_unix_millis(1_700_000_123_456);
    let check = DiskCheck::start(disk.clone(), clock, OFTEN).unwrap();
    let metrics = check.metrics();
    wait_until("the first check does not end", || metrics.ended() != 0);
    assert_eq!((metrics.ended(), metrics.damaged()), (1_700_000_123, 0));
    // It goes on after an error.
    control.set_fail_read(true);
    std::thread::sleep(OFTEN * 5);
    control.set_fail_read(false);
    damage(&disk, "orders", 2, 0);
    wait_until("it does not find the damage", || metrics.damaged() == 1);
}

/// The broker reads everything when it starts, so the first check has time.
#[test]
fn the_first_check_comes_later() {
    let (disk, control) = disk();
    let before = control.open_count();
    let check = DiskCheck::start(disk, ManualClock::new(), PATIENCE).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(control.open_count(), before);
    assert_eq!(check.metrics().ended(), 0);
}

/// A thread ends at once when nobody needs it any more, whether it waits for the next check or is in the middle of one. Only if the disk
/// hangs, it cannot. But then nobody waits for it either.
#[test]
fn a_check_ends_when_it_has_to() {
    let is_gone = |thread: &std::sync::Weak<Shared>| thread.strong_count() == 0;
    let (disk, control) = disk();
    let check = DiskCheck::start(disk.clone(), ManualClock::new(), PATIENCE * 60).unwrap();
    let thread = Arc::downgrade(&check.0);
    drop(check);
    wait_until("it waits for the next check", || is_gone(&thread));

    control.close_read_gate();
    let check = DiskCheck::start(disk, ManualClock::new(), Duration::from_millis(1)).unwrap();
    let thread = Arc::downgrade(&check.0);
    control.wait_for_read_gate_entered(1);
    let metrics = check.metrics();
    drop(check);
    assert!(!is_gone(&thread));
    control.open_read_gate();
    wait_until("it goes on with the check", || is_gone(&thread));
    assert_eq!(metrics.ended(), 0);
}

/// A check rests for seven times as long as it has worked, but for seven seconds at most.
#[test]
fn a_check_takes_its_time() {
    let rests = Arc::new(Mutex::new(Vec::new()));
    let step = {
        let rests = Arc::clone(&rests);
        slowly(REST, move |time| {
            rests.lock().unwrap().push(time);
            Ok(())
        })
    };
    let work = Duration::from_millis(30);
    std::thread::sleep(work);
    step(WORK_BYTES - 1).unwrap();
    step(1).unwrap();
    // The rest does not count as work.
    step(WORK_BYTES).unwrap();
    std::thread::sleep(MOST_WORK + work);
    step(WORK_BYTES).unwrap();
    let rests = rests.lock().unwrap();
    assert_eq!(rests.len(), 4);
    assert_eq!(rests[0], Duration::ZERO);
    assert!(rests[1] >= work * REST, "{rests:?}");
    assert!(rests[2] < rests[1], "{rests:?}");
    assert_eq!(rests[3], MOST_WORK * REST);

    let fails = slowly(REST, |_| Err(io::ErrorKind::Interrupted.into()));
    assert!(fails(1).is_err());
    assert!(fails(WORK_BYTES).is_err());
}

/// The files of the tests are what they are thought to be.
#[test]
fn the_logs_have_five_segments_each() {
    let (disk, _) = disk();
    for path in LOGS {
        let names = dir_of(&disk, path).list().unwrap();
        let segments = names
            .iter()
            .filter(|name| parse_segment_file_name(name).is_some());
        assert_eq!(segments.count(), 5, "{path}");
    }
}

/// A small device has 64 MiB for everything.
#[test]
fn a_check_takes_little_memory() {
    let step: Step = Arc::new(|_| Ok(()));
    let small = 2 * 10_044 + HEADER;
    let taken = [
        (4 << 20, 200_u32, false),
        (4 << 20, 200, true),
        (small, 200, false),
        (small, 800, false),
    ]
    .map(|(segment_bytes, messages, is_damaged)| {
        let (disk, _) = FaultFs::new(InMemoryFs::new());
        let config = LogConfig::new(segment_bytes).unwrap();
        let mut log = Log::open(disk.clone(), ManualClock::new(), config).unwrap();
        for _ in 0..messages {
            let message = Append {
                timestamp_ms: 1,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &[7; 10_000],
            };
            log.append(&message).unwrap();
        }
        log.sync().unwrap();
        if is_damaged {
            damage(&disk, "", 0, 0);
        }
        let shared = Shared::new(Duration::ZERO);
        let mut damaged = BTreeSet::new();
        let most = crate::registry::tests::most_bytes(|| {
            shared.check_all(&disk, &step, &mut damaged).unwrap();
        });
        assert_eq!(damaged.len(), usize::from(is_damaged));
        most
    });
    let [good, damaged, few, many] = taken;
    assert!(good < 300 << 10, "{taken:?}");
    assert!(damaged < 1 << 20, "{taken:?}");
    // 100 and 400 segments.
    assert!(many < few + (300 << 10), "{taken:?}");
}
