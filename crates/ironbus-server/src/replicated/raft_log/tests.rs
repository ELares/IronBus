// SPDX-License-Identifier: MIT OR Apache-2.0
use super::super::identity::{DataId, Member};
use super::*;
use ironbus_core::clock::ManualClock;
use ironbus_storage::fault::FaultFs;
use ironbus_storage::fs::InMemoryFs;
use ironbus_storage::io::RandomAccessFile as _;
use ironbus_storage::sim::SplitMix64;
use raft::storage::MemStorage;

/// Small enough that the entries of the tests are in several files, and most of them not in memory.
const SMALL: RaftLogConfig = RaftLogConfig {
    segment_bytes: 4096,
    recent_bytes: 5000,
};

type TestLog<F> = RaftLog<F, ManualClock>;

fn open<F: Filesystem + Clone>(fs: &F) -> Result<TestLog<F>, RaftLogError> {
    RaftLog::open(fs.clone(), ManualClock::new(), SMALL)
}

/// So many nodes, of which the last one is new.
fn members(count: u64) -> Members {
    let nodes = (1..=count).map(|node| {
        let (data, counts) = (DataId::default(), node == 1 || node < count);
        (node, Member { data, counts })
    });
    Members {
        since: count,
        nodes: nodes.collect(),
        ..Members::default()
    }
}

/// What is in a log, or should be.
#[derive(Clone, Debug, Default, PartialEq)]
struct Content {
    state: State,
    entries: Vec<Entry>,
}

impl Content {
    fn of<F: Filesystem>(log: &TestLog<F>) -> Content {
        let (first, last) = (log.first_index().unwrap(), log.last_index().unwrap());
        let context = GetEntriesContext::empty(false);
        let entries = log.entries(first, last + 1, None, context).unwrap();
        assert!(log.failure.get().is_none(), "{:?}", log.failure);
        for entry in &entries {
            assert_eq!(log.term(entry.index).unwrap(), entry.term);
        }
        assert_eq!(log.term(first - 1).unwrap(), log.state().start.term);
        let term = log.term(last).unwrap();
        assert_eq!(log.last(), EntryId { index: last, term });
        let bytes = entries.iter().map(bytes_of).sum::<usize>();
        assert_eq!(log.entry_bytes(), bytes as u64);
        Content {
            state: log.state().clone(),
            entries,
        }
    }

    fn first(&self) -> u64 {
        self.state.start.index + 1
    }

    fn end(&self) -> u64 {
        self.first() + self.entries.len() as u64
    }

    /// A leader only makes an entry that changes the members if the one before was agreed on. So a node knows that after a start.
    fn after_a_start(mut self) -> Content {
        let is_change = |entry: &&Entry| entry.get_entry_type() != EntryType::EntryNormal;
        let mut changes = self.entries.iter().rev().filter(is_change);
        if let Some(last_but_one) = changes.nth(1) {
            let commit = &mut self.state.hard_state.commit;
            *commit = last_but_one.index.max(*commit);
        }
        self
    }

    fn after(&self, change: &Change) -> Vec<Content> {
        let mut now = self.clone();
        match change {
            Change::Sync => return Vec::new(),
            Change::Append(entries) => {
                let one_more = |entry: &Entry| {
                    let position = usize::try_from(entry.index - now.first()).unwrap();
                    now.entries.truncate(position);
                    now.entries.push(entry.clone());
                    now.clone()
                };
                return entries.iter().map(one_more).collect();
            }
            Change::HardState(hard_state) => now.state.hard_state = hard_state.clone(),
            Change::Members(members) => now.state.members = members.clone(),
            Change::Saved(index) => {
                now.state.saved = *index;
                let commit = &mut now.state.hard_state.commit;
                *commit = (*commit).max(*index);
            }
            Change::Complete => now.state.is_incomplete = false,
            Change::DropUpTo(index) => {
                let position = usize::try_from(index - now.first()).unwrap();
                let term = now.entries.drain(..=position).next_back().unwrap().term;
                now.state.start = EntryId {
                    index: *index,
                    term,
                };
            }
            Change::Restart(state) => {
                now = Content {
                    state: state.clone(),
                    entries: Vec::new(),
                };
            }
        }
        vec![now]
    }
}

#[derive(Clone, Debug)]
enum Change {
    Append(Vec<Entry>),
    HardState(HardState),
    Members(Members),
    Saved(u64),
    Complete,
    DropUpTo(u64),
    Restart(State),
    Sync,
}

impl Change {
    /// A change that Raft could make to a log with this content.
    fn random(random: &mut SplitMix64, now: &Content) -> Change {
        let mut below = |end: u64| random.next_u64() % end;
        let bytes = |byte: u64, len: u64| {
            let bytes = vec![u8::try_from(byte).unwrap(); usize::try_from(len).unwrap()];
            Bytes::from(bytes)
        };
        let commit = now.state.hard_state.commit;
        let (term, saved) = (now.state.hard_state.term, now.state.saved);
        match below(50) {
            0..=15 => {
                // Entries that are agreed on are never replaced.
                let first = match below(3) {
                    0 => commit + 1 + below(now.end() - commit),
                    _ => now.end(),
                };
                let last = first + below(4);
                let entry = |index| {
                    let len = match below(4) {
                        0 => 0,
                        1 => below(3000),
                        _ => below(100),
                    };
                    let mut entry = Entry {
                        index,
                        term,
                        data: bytes(below(256), len),
                        context: bytes(99, below(3)),
                        ..Entry::default()
                    };
                    if below(5) == 0 {
                        entry.set_entry_type(EntryType::EntryConfChangeV2);
                    }
                    entry
                };
                Change::Append((first..=last).map(entry).collect())
            }
            16..=23 => Change::HardState(HardState {
                term: term + below(2),
                vote: below(4),
                commit: commit + below(now.end() - commit),
                ..HardState::default()
            }),
            24..=27 => Change::Members(members(1 + below(5))),
            // Raft may have agreed on some more in the meantime.
            28..=35 if saved < now.end() - 1 => {
                Change::Saved(saved + 1 + below(now.end() - 1 - saved))
            }
            36..=43 if now.state.start.index < saved => {
                let start = now.state.start.index;
                Change::DropUpTo(start + 1 + below(saved - start))
            }
            // All files are to come from another node, or have come. That one was further than this one.
            44 | 45 => {
                let mut state = now.state.clone();
                state.start = match below(2) {
                    0 => EntryId::default(),
                    _ => EntryId {
                        index: commit + 1 + below(30),
                        term: below(term + 1),
                    },
                };
                state.saved = state.start.index;
                state.hard_state.commit = state.start.index;
                state.hard_state.vote = below(4);
                state.is_incomplete = below(2) == 0;
                Change::Restart(state)
            }
            46 => Change::Complete,
            _ => Change::Sync,
        }
    }

    fn make<F: Filesystem>(&self, log: &mut TestLog<F>) -> Result<(), RaftLogError> {
        match self.clone() {
            Change::Append(entries) => log.append(entries),
            Change::HardState(hard_state) => log.set_hard_state(hard_state),
            Change::Members(members) => log.set_members(members),
            Change::Saved(index) => log.set_saved(index),
            Change::Complete => log.set_complete(),
            Change::DropUpTo(index) => log.drop_up_to(index),
            Change::Restart(state) => {
                let is_incomplete = state.is_incomplete;
                log.restart(state.start, state.hard_state, state.members, is_incomplete)
            }
            Change::Sync => log.sync(),
        }
    }
}

/// However many changes the disk has made when the power fails, and whatever is left of those that were not synced: everything that
/// was synced is there again, and nothing that was never there.
#[test]
fn a_power_failure_takes_only_what_was_not_synced() {
    let mut after_a_loss = 0;
    for seed in 0..600 {
        let mut random = SplitMix64::new(seed);
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        let (mut versions, mut synced) = (vec![Content::default()], 0);
        for round in 0..3 {
            let mut log = open(&fs).unwrap();
            let found = Content::of(&log);
            let is_found = |version: &Content| version.clone().after_a_start() == found;
            let version = versions.iter().rposition(is_found);
            let context = format!("seed {seed}, round {round}");
            let version = version.unwrap_or_else(|| panic!("{context}: {found:?}"));
            assert!(version >= synced, "{context}: {version} < {synced}");
            after_a_loss += usize::from(version + 1 < versions.len());
            // A new start may have found something that was never synced. From now on it counts, because Raft goes on with it.
            (versions, synced) = (vec![found], 0);

            control.stop_after(control.change_count() + random.next_u64() % 120);
            for _ in 0..40 {
                let now = versions.last().unwrap();
                let change = Change::random(&mut random, now);
                versions.extend(now.after(&change));
                if change.make(&mut log).is_err() {
                    break;
                }
                let is_safe = |change| {
                    matches!(
                        change,
                        Change::Sync | Change::Complete | Change::DropUpTo(_) | Change::Restart(_)
                    )
                };
                if is_safe(change) {
                    synced = versions.len() - 1;
                }
            }
            drop(log);
            let names = fs.inner().list().unwrap();
            let newest = names.iter().rfind(|name| name.starts_with("seg-"));
            match newest {
                Some(newest) if round == 1 => {
                    let _ = fs.inner().simulate_power_loss_reorder(newest, seed);
                }
                _ => fs.inner().simulate_power_loss_with(random.next_u64()),
            }
            control.stop_after(u64::MAX - 1);
        }
    }
    assert!(after_a_loss > 300, "{after_a_loss}");
}

/// The disk has changed one byte. Then the log is as it was, or it is not opened. Only the records of the last sync can be missing,
/// because nothing after them says that they were synced.
#[test]
fn a_node_that_has_forgotten_a_promise_does_not_start() {
    let fs = InMemoryFs::new();
    let mut log = open(&fs).unwrap();
    let mut random = SplitMix64::new(1);
    let mut now = Content::default();
    while log.log.segment_count() < 3 || now.entries.len() < 5 {
        let change = Change::random(&mut random, &now);
        now = now.after(&change).pop().unwrap_or(now);
        change.make(&mut log).unwrap();
    }
    log.sync().unwrap();
    let before = now.clone().after_a_start();
    let mut names = fs.list().unwrap();
    names.retain(|name| name.starts_with("seg-"));
    let newest = names.last().unwrap();
    let content = |name: &str| fs.open(name).unwrap().snapshot();
    let end = || content(newest).iter().rposition(|byte| *byte != 0).unwrap() + 1;
    let safe = end();
    let vote = Change::HardState(HardState {
        term: now.state.hard_state.term + 1,
        vote: 3,
        commit: now.state.hard_state.commit,
        ..HardState::default()
    });
    vote.make(&mut log).unwrap();
    log.sync().unwrap();
    now = now.after(&vote).remove(0).after_a_start();
    drop(log);
    let (mut refused, mut unchanged, mut lost) = (0, 0, 0);
    for name in &names {
        let len = if name == newest {
            end()
        } else {
            content(name).len()
        };
        for at in 0..len {
            let copy = InMemoryFs::new();
            for other in &names {
                let mut bytes = content(other);
                if name == other {
                    bytes[at] = !bytes[at];
                }
                let file = copy.create_new(other).unwrap();
                file.write_all_at(&bytes, 0).unwrap();
            }
            match open(&copy).map(|log| Content::of(&log)) {
                Err(_) => refused += 1,
                Ok(found) if found == now => unchanged += 1,
                Ok(found) => {
                    assert!(name == newest && at >= safe, "{name}, byte {at}: {found:?}");
                    assert_eq!(found, before);
                    lost += 1;
                }
            }
        }
    }
    assert!(refused > 4000 && lost > 0, "{refused} {unchanged} {lost}");
}

/// A disk writes what was not synced in any order. So a crash can take a record and leave a later one, which is no use then.
#[test]
fn what_comes_after_a_gap_does_not_count() {
    let fs = InMemoryFs::new();
    let mut log = open(&fs).unwrap();
    let entry = |index, byte| Entry {
        index,
        term: 1,
        data: vec![byte; 100].into(),
        ..Entry::default()
    };
    log.append(vec![entry(1, 1)]).unwrap();
    log.sync().unwrap();
    let mut expected = Content::of(&log);
    let file = fs.open(fs.list().unwrap().last().unwrap()).unwrap();
    let end = file.snapshot().iter().rposition(|byte| *byte != 0).unwrap() + 1;
    log.append(vec![entry(2, 2), entry(3, 3)]).unwrap();
    log.sync().unwrap();
    drop(log);
    file.write_all_at(&[0; 50], end as u64 + 50).unwrap();

    let mut log = open(&fs).unwrap();
    assert_eq!(Content::of(&log), expected);
    log.append(vec![entry(2, 4)]).unwrap();
    log.sync().unwrap();
    expected.entries.push(entry(2, 4));
    assert_eq!(Content::of(&open(&fs).unwrap()), expected);
}

/// Raft gets the same answers as from the storage in memory that comes with it.
#[test]
fn raft_can_read_the_entries() {
    for seed in 0..40 {
        let mut random = SplitMix64::new(seed);
        let fs = InMemoryFs::new();
        let (mut log, mut expected) = (open(&fs).unwrap(), MemStorage::new());
        let mut now = Content::default();
        for step in 0..60 {
            let change = Change::random(&mut random, &now);
            now = now.after(&change).pop().unwrap_or(now);
            change.make(&mut log).unwrap();
            log.sync().unwrap();
            match &change {
                Change::Append(entries) => expected.wl().append(entries).unwrap(),
                // The one in memory does not know where it starts if it has no entry.
                Change::DropUpTo(_) if now.entries.is_empty() => break,
                Change::DropUpTo(index) => expected.wl().compact(index + 1).unwrap(),
                Change::Restart(state) => {
                    expected = MemStorage::new();
                    if state.start.index > 0 {
                        // It is the last one whose changes are in the files.
                        let snapshot = log.snapshot(0, 2).unwrap();
                        assert_eq!(snapshot.get_metadata().index, state.start.index);
                        assert_eq!(snapshot.get_metadata().term, state.start.term);
                        let members = snapshot.get_metadata().get_conf_state();
                        assert_eq!(members, &conf_state(&state.members));
                        let members = Members::from_bytes(&snapshot.data);
                        assert_eq!(members.as_ref(), Some(&state.members));
                        expected.wl().apply_snapshot(snapshot).unwrap();
                    } else {
                        assert!(log.snapshot(0, 2).is_err());
                    }
                }
                _ => {}
            }
            if step % 7 == 0 {
                log = open(&fs).unwrap();
                now = now.after_a_start();
            }
            assert_eq!(Content::of(&log), now, "seed {seed}, step {step}");
            let (first, end) = (log.first_index().unwrap(), log.last_index().unwrap() + 1);
            assert_eq!(first, expected.first_index().unwrap());
            assert_eq!(end, expected.last_index().unwrap() + 1);
            for _ in 0..10 {
                let low = first - 1 + random.next_u64() % (end - first + 1);
                let high = low + random.next_u64() % (end - low + 1);
                let max = [None, Some(0), Some(random.next_u64() % 9000)];
                let max = max[usize::from(random.next_u64().to_le_bytes()[0] % 3)];
                let context = || GetEntriesContext::empty(false);
                let found = log.entries(low, high, max, context());
                let expected = match low < high {
                    true => expected.entries(low, high, max, context()),
                    false if low < first => Err(raft::StorageError::Compacted.into()),
                    false => Ok(Vec::new()),
                };
                assert_eq!(
                    found, expected,
                    "seed {seed}, step {step}: {low}..{high}, {max:?}"
                );
            }
        }
    }
}

/// Raft ends the program if its storage returns an error.
#[test]
fn an_entry_that_cannot_be_read_is_reported_later() {
    let (fs, control) = FaultFs::new(InMemoryFs::new());
    let mut log = open(&fs).unwrap();
    let entry = |index| Entry {
        index,
        term: 1,
        data: vec![7; 2000].into(),
        ..Entry::default()
    };
    log.append((1..=10).map(entry).collect()).unwrap();
    log.sync().unwrap();
    control.set_fail_read(true);
    let read = |log: &TestLog<_>, low, high| {
        let context = GetEntriesContext::empty(false);
        let entries = log.entries(low, high, None, context).unwrap();
        entries.iter().map(|entry| entry.index).collect::<Vec<_>>()
    };
    assert_eq!(read(&log, 9, 11), [9, 10]);
    assert!(log.take_failure().is_none());
    assert!(read(&log, 1, 11).is_empty());
    let failure = log.take_failure().unwrap();
    assert!(matches!(failure, RaftLogError::Storage(_)), "{failure}");
}

/// The files of entries that are not needed any more are deleted, and the rest is still there after a start.
#[test]
fn the_log_does_not_grow_for_ever() {
    let fs = InMemoryFs::new();
    let mut log = open(&fs).unwrap();
    assert!(log.is_new());
    let members = members(3);
    log.set_members(members.clone()).unwrap();
    assert!(!log.is_new());
    let mut most = 0;
    for index in 1..=500 {
        let entry = Entry {
            index,
            term: index / 100 + 1,
            data: vec![7; 500].into(),
            ..Entry::default()
        };
        log.append(vec![entry]).unwrap();
        log.sync().unwrap();
        if index % 20 == 0 {
            log.set_saved(index - 5).unwrap();
            log.drop_up_to(index - 10).unwrap();
        }
        most = most.max(log.log.segment_count());
    }
    assert!(most < 10, "{most}");
    let log = open(&fs).unwrap();
    assert_eq!(log.state().members, members);
    assert_eq!(
        (log.state().hard_state.commit, log.state().saved),
        (495, 495)
    );
    let start = EntryId {
        index: 490,
        term: 5,
    };
    assert_eq!(log.state().start, start);
    assert_eq!(log.first_index().unwrap(), 491);
    assert_eq!(log.last_index().unwrap(), 500);

    // If the last entries are to have so many bytes, which one is the last before them?
    let each = log.entry_bytes() / 10;
    for (bytes, last) in [
        // The rest is not saved.
        (0, 495),
        (5 * each, 495),
        (6 * each, 494),
        (6 * each + 1, 493),
        (9 * each, 491),
        (9 * each + 1, 490),
        (u64::MAX, 490),
    ] {
        assert_eq!(log.last_before(bytes), last, "{bytes}");
    }
}

/// All files come from another node, so nothing of the old entries is needed.
#[test]
fn nothing_is_left_after_a_new_beginning() {
    let fs = InMemoryFs::new();
    let mut log = open(&fs).unwrap();
    let entry = |index| Entry {
        index,
        term: 1,
        data: vec![7; 1000].into(),
        ..Entry::default()
    };
    log.append((1..=50).map(entry).collect()).unwrap();
    log.sync().unwrap();
    assert!(log.log.segment_count() > 9);
    let start = EntryId { index: 90, term: 2 };
    let hard_state = HardState {
        term: 3,
        vote: 2,
        ..HardState::default()
    };
    let members = members(2);
    log.restart(start, hard_state.clone(), members.clone(), true)
        .unwrap();
    // A file is only deleted if another one was begun after it.
    assert!(log.log.segment_count() <= 2, "{}", log.log.segment_count());
    let commit = 90;
    let expected = Content {
        state: State {
            hard_state: HardState {
                commit,
                ..hard_state
            },
            members,
            start,
            saved: 90,
            is_incomplete: true,
        },
        entries: Vec::new(),
    };
    assert_eq!(Content::of(&log), expected);
    let mut log = open(&fs).unwrap();
    assert_eq!(Content::of(&log), expected);
    assert!(log.append(vec![entry(51)]).is_err());
    log.append(vec![entry(91)]).unwrap();
}

/// Without that, a node could ask for votes with a list of the members that is two changes behind, and get enough of them, while another
/// node leads with the newest list.
#[test]
fn a_node_knows_that_all_changes_of_the_members_but_the_last_one_are_agreed_on() {
    for (changes, commit) in [(&[][..], 2), (&[5], 2), (&[1, 5], 2), (&[3, 5, 8], 5)] {
        let fs = InMemoryFs::new();
        let mut log = open(&fs).unwrap();
        let entry = |index: u64| {
            let mut entry = Entry {
                index,
                term: 1,
                ..Entry::default()
            };
            if changes.contains(&index) {
                entry.set_entry_type(EntryType::EntryConfChangeV2);
            }
            entry
        };
        log.append((1..=9).map(entry).collect()).unwrap();
        let hard_state = HardState {
            term: 1,
            commit: 2,
            ..HardState::default()
        };
        log.set_hard_state(hard_state).unwrap();
        log.sync().unwrap();
        let log = open(&fs).unwrap();
        assert_eq!(log.state().hard_state.commit, commit, "{changes:?}");
    }
}

/// An entry after a gap, or one that is not needed any more, would be a mistake in the program.
#[test]
fn only_entries_that_fit_are_taken() {
    let fs = InMemoryFs::new();
    let mut log = open(&fs).unwrap();
    let entry = |index| Entry {
        index,
        term: 1,
        ..Entry::default()
    };
    log.append(vec![entry(1), entry(2), entry(3)]).unwrap();
    // They take some space without data, too.
    assert!(log.entry_bytes() >= 300);
    assert!(log.drop_up_to(2).is_err(), "it is not saved");
    log.set_saved(2).unwrap();
    log.drop_up_to(2).unwrap();
    for index in [0, 2, 5] {
        let error = log.append(vec![entry(index)]).unwrap_err();
        let expected =
            format!("entry {index} does not fit the Raft log, which has the entries from 3 to 3");
        assert_eq!(error.to_string(), expected);
    }
    assert!(log.drop_up_to(4).is_err());
    log.drop_up_to(1).unwrap();
    assert_eq!(log.state().start, EntryId { index: 2, term: 1 });
    log.append(vec![entry(3), entry(4)]).unwrap();
    assert_eq!(log.last_index().unwrap(), 4);
}
