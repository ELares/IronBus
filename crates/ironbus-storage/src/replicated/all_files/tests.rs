// SPDX-License-Identifier: MIT OR Apache-2.0
use super::super::files::tests::{content, work};
use super::super::Applier;
use super::*;
use crate::fault::FaultFs;
use crate::fs::InMemoryFs;
use crate::io::RandomAccessFile;
use crate::layout::{check_layout_marker, open_or_upgrade, LayoutMarker, UNFINISHED_COPY};
use crate::segment::StorageError;
use crate::sim::SplitMix64;

/// Whether everything refuses these files, because some are missing.
fn is_unfinished(root: &InMemoryFs) -> bool {
    matches!(
        check_layout_marker(root),
        Err(StorageError::IncompatibleLayoutVersion {
            found: UNFINISHED_COPY,
            ..
        })
    )
}

/// Gives all files of `from` to `to`.
fn copy(from: &InMemoryFs, to: &InMemoryFs) {
    let mut target = Applier::new(to.clone());
    target.remove_all(&mut || Ok(())).unwrap();
    for part in AllFiles::new(from.clone(), 1000) {
        target.apply(&part.unwrap()).unwrap();
    }
    target.take_changed().sync().unwrap();
}

/// A node gets all files of another one, which goes on changing them. With the entries since the beginning of that, both have the same
/// in the end, whatever the first one had before, and also if the power fails in between.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_node_can_get_all_files_while_they_change() {
    let (mut copies, mut changes) = (0, 0);
    for seed in 0..300 {
        let (entries, expected) = work(seed, 200);
        let mut random = SplitMix64::new(seed);
        let mut below = |end: usize| usize::try_from(random.next_u64() % end as u64).unwrap();
        let (from, to) = (InMemoryFs::new(), InMemoryFs::new());
        let (mut source, mut target) = (Applier::new(from.clone()), Applier::new(to.clone()));
        let mut next = 1 + below(entries.len());
        for (at, entry) in entries[..next].iter().enumerate() {
            source.apply(entry).unwrap();
            // The other one has missed the rest.
            if at < next / 2 {
                target.apply(entry).unwrap();
            }
        }
        target.take_changed().sync().unwrap();
        // Most copies are not completed.
        let begin = loop {
            let begin = next;
            target = Applier::new(to.clone());
            target.remove_all(&mut || Ok(())).unwrap();
            let end = if below(4) == 0 { usize::MAX } else { below(15) };
            let mut files = AllFiles::new(from.clone(), 1 + below(600));
            for part in files.by_ref().take(end) {
                assert!(is_unfinished(&to), "seed {seed}");
                target.apply(&part.unwrap()).unwrap();
                while next < entries.len() && below(3) == 0 {
                    source.apply(&entries[next]).unwrap();
                    next += 1;
                    changes += 1;
                }
            }
            copies += 1;
            if files.next().is_none() {
                break begin;
            }
            if below(2) == 0 {
                to.simulate_power_loss_with(below(1000) as u64);
            }
        };
        target.take_changed().sync().unwrap();
        to.simulate_power_loss();
        assert!(!is_unfinished(&to), "seed {seed}");
        let mut target = Applier::new(to.clone());
        for entry in &entries[begin..] {
            target.apply(entry).unwrap();
        }
        assert_eq!(content(&to), expected, "seed {seed}");
    }
    // Otherwise, this test shows nothing.
    println!("{copies} copies, {changes} entries meanwhile");
    assert!(copies > 500 && changes > 2000, "{copies} {changes}");
}

/// As long as the last part is missing, no broker starts on the files, and nobody takes them for complete.
#[test]
fn the_files_are_refused_until_all_are_there() {
    let (from, to) = (InMemoryFs::new(), InMemoryFs::new());
    for (dir, name) in [("a", "x"), ("a", "y"), ("b", "x")] {
        let file = from.subdir(dir).unwrap().create_new(name).unwrap();
        file.write_all_at(name.as_bytes(), 0).unwrap();
    }
    from.create_new("last-of-all").unwrap();
    to.subdir("c").unwrap().create_new("old").unwrap();
    // Without a marker at first, and then with one.
    for expected in [LayoutMarker::AbsentTreatedAsV1, LayoutMarker::Present(1)] {
        let mut target = Applier::new(to.clone());
        target.remove_all(&mut || Ok(())).unwrap();
        let error = open_or_upgrade(&to).unwrap_err().to_string();
        assert!(error.contains("some of them are still missing"), "{error}");
        let others = |root: &InMemoryFs| {
            let mut files = content(root);
            files.remove(LAYOUT_MARKER_FILE);
            files
        };
        for part in AllFiles::new(from.clone(), 1) {
            assert!(is_unfinished(&to) || others(&to) == others(&from));
            target.apply(&part.unwrap()).unwrap();
        }
        assert_eq!(check_layout_marker(&to).unwrap(), expected);
        assert_eq!(content(&to), content(&from));
        open_or_upgrade(&from).unwrap();
    }
}

/// The space at the end of a file, where nothing is written yet, is only named, not sent.
#[test]
fn empty_space_is_not_sent() {
    let (from, to) = (InMemoryFs::new(), InMemoryFs::new());
    let file = from.create_new("segment").unwrap();
    file.write_all_at(&[7; 5000], 0).unwrap();
    file.write_all_at(&[8; 100], 40_000).unwrap();
    file.set_len(1_000_000).unwrap();
    let parts = AllFiles::new(from.clone(), 1000);
    let sent: usize = parts.map(|part| part.unwrap().len()).sum();
    assert!((5100..50_000).contains(&sent), "{sent}");
    copy(&from, &to);
    assert_eq!(content(&to), content(&from));
}

/// If something cannot be read, there is no copy. It must not look like a complete one.
#[test]
fn an_error_ends_a_copy() {
    let (from, control) = FaultFs::new(InMemoryFs::new());
    for name in ["a", "b", "c"] {
        let file = from.create_new(name).unwrap();
        file.write_all_at(&[7; 100], 0).unwrap();
    }
    // Each of the three files is opened once, and then read in four parts, until there is nothing more.
    for (is_read, expected) in [(true, 15), (false, 3)] {
        for broken in 1..=expected + 1 {
            if is_read {
                control.fail_read_on(broken);
            } else {
                control.fail_open_on(broken);
            }
            let mut files = AllFiles::new(from.clone(), 30);
            let error = files.by_ref().find_map(Result::err);
            assert_eq!(error.is_some(), broken <= expected, "{is_read}, {broken}");
            assert!(files.next().is_none(), "{is_read}, {broken}");
        }
        control.disarm_transient_faults();
    }
}

/// Whoever waits for the removal of many files can say that it is still there, or end it.
#[test]
fn the_removal_can_be_ended() {
    let root = InMemoryFs::new();
    for dir in ["a", "b"] {
        for name in ["x", "y", "z"] {
            root.subdir(dir).unwrap().create_new(name).unwrap();
        }
    }
    let mut steps = 0;
    let mut step = || {
        steps += 1;
        if steps < 5 {
            return Ok(());
        }
        Err(io::ErrorKind::TimedOut.into())
    };
    let error = Applier::new(root.clone()).remove_all(&mut step);
    assert_eq!(error.unwrap_err().kind(), io::ErrorKind::TimedOut);
    assert_eq!(steps, 5);
    // A part is gone, and that can be seen.
    assert!(is_unfinished(&root));
    assert_eq!(content(&root).len(), 2);
}
