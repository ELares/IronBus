// SPDX-License-Identifier: MIT OR Apache-2.0
use super::super::entry::Changes;
use super::super::files::tests::{content, work};
use super::super::Applier;
use super::*;
use crate::fault::FaultFs;
use crate::fs::InMemoryFs;
#[cfg(unix)]
use crate::fs::StdFs;
use crate::io::RandomAccessFile;
use crate::layout::{check_layout_marker, open_or_upgrade, LayoutMarker, UNFINISHED_COPY};
use crate::segment::StorageError;
use crate::sim::{seeds, SplitMix64};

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
fn copy<F: Filesystem + Clone, T: Filesystem + Clone>(from: &F, to: &T) -> io::Result<()> {
    let mut target = Applier::new(to.clone());
    target.remove_all(&mut || Ok(()))?;
    let mut files = AllFiles::new(from.clone(), 1000);
    for part in files.by_ref() {
        target.apply(&part?)?;
    }
    target.end_copy(&files.marker()?)
}

/// A node gets all files of another one, which goes on changing them. With the entries since the beginning of that, both have the same
/// in the end, whatever the first one had before, and also if the power fails in between.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_node_can_get_all_files_while_they_change() {
    let (mut copies, mut changes) = (0, 0);
    for seed in seeds(0..300) {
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
            assert!(is_unfinished(&to), "seed {seed}");
            if files.next().is_none() {
                target.end_copy(&files.marker().unwrap()).unwrap();
                break begin;
            }
            if below(2) == 0 {
                to.simulate_power_loss_with(below(1000) as u64);
            }
        };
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
        let mut files = AllFiles::new(from.clone(), 1);
        for part in files.by_ref() {
            target.apply(&part.unwrap()).unwrap();
            assert!(is_unfinished(&to));
        }
        target.end_copy(&files.marker().unwrap()).unwrap();
        assert_eq!(check_layout_marker(&to).unwrap(), expected);
        assert_eq!(content(&to), content(&from));
        open_or_upgrade(&from).unwrap();
    }
}

/// Whenever the power fails, and whatever the disk has written of what was not synced: the old files are there, or everything refuses
/// them, or all of the new ones are there.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_power_failure_does_not_make_a_part_look_complete() {
    let files = |root: &InMemoryFs| {
        let mut files = content(root);
        files.remove(LAYOUT_MARKER_FILE);
        files
    };
    let new = |dirs: &[&str], names: [&str; 2], byte: u8| {
        let root = InMemoryFs::new();
        open_or_upgrade(&root).unwrap();
        for dir in dirs {
            let dir = match *dir {
                "" => root.clone(),
                name => root.subdir(name).unwrap(),
            };
            for name in names {
                let file = dir.create_new(name).unwrap();
                file.write_all_at(&[byte; 700], 0).unwrap();
                file.sync_all().unwrap();
            }
            dir.sync_dir().unwrap();
        }
        root
    };
    for (old_dirs, new_dirs) in [(&["", "a", "b"][..], &["", "a", "c"][..]), (&[""], &[])] {
        let from = new(new_dirs, ["x", "y"], 1);
        // How many changes of the disk a copy takes.
        let (disk, control) = FaultFs::new(new(old_dirs, ["y", "z"], 2));
        let begin = control.change_count();
        copy(&from, &disk).unwrap();
        let all = control.change_count() - begin;
        let (mut before, mut between, mut after) = (0, 0, 0);
        for (changes, written) in (0..=all).flat_map(|n| (0..8).map(move |seed| (n, seed))) {
            let to = new(old_dirs, ["y", "z"], 2);
            let old = files(&to);
            let (disk, control) = FaultFs::new(to.clone());
            control.stop_after(control.change_count() + changes);
            let is_done = copy(&from, &disk).is_ok();
            assert_eq!(is_done, changes == all, "{changes}");
            to.simulate_power_loss_with(SplitMix64::new(written).next_u64());
            if is_unfinished(&to) {
                assert!(!is_done, "{changes}, {written}");
                between += 1;
                continue;
            }
            let found = files(&to);
            // The marker comes at the end, when everything else is on the disk. Without it, or with a part of it, the files count as well.
            let marker = check_layout_marker(&to).unwrap();
            let is_last = marker == LayoutMarker::AbsentTreatedAsV1 && found == files(&from);
            assert!(
                is_last || marker == LayoutMarker::Present(1),
                "{changes}, {written}"
            );
            if found == old {
                assert!(!is_done, "{changes}, {written}");
                before += 1;
            } else {
                assert_eq!(found, files(&from), "{changes}, {written}");
                after += 1;
            }
        }
        println!("{before} before, {between} in between, {after} after");
        assert!(before > 8 && between > 20 && after > 8);
    }
}

/// There are also directories with nothing in them.
#[cfg(unix)]
#[test]
#[cfg_attr(miri, ignore = "opens real files")]
fn empty_directories_are_copied() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let [from, to] = dirs
        .each_ref()
        .map(|dir| StdFs::new(dir.path().to_path_buf()));
    from.subdir("a").unwrap().subdir("b").unwrap();
    to.subdir("c").unwrap().subdir("d").unwrap();
    copy(&from, &to).unwrap();
    assert_eq!(to.list_subdirs().unwrap(), ["a"]);
    assert_eq!(to.subdir("a").unwrap().list_subdirs().unwrap(), ["b"]);
}

/// The node has just removed the last file of a directory, and that is not on the disk yet. The other one does not have this directory.
#[test]
fn old_files_do_not_come_back_after_a_copy() {
    let (from, to) = (InMemoryFs::new(), InMemoryFs::new());
    open_or_upgrade(&from).unwrap();
    let dir = to.subdir("dir").unwrap();
    dir.create_new("old").unwrap();
    dir.sync_dir().unwrap();
    dir.remove("old").unwrap();
    copy(&from, &to).unwrap();
    to.simulate_power_loss();
    assert_eq!(content(&to), content(&from));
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
    copy(&from, &to).unwrap();
    assert_eq!(content(&to), content(&from));
}

/// The other node syncs each file of a part before it says anything.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_part_has_only_some_of_many_small_files() {
    let (from, to) = (InMemoryFs::new(), InMemoryFs::new());
    for dir in ["a", "b"] {
        let dir = from.subdir(dir).unwrap();
        for number in 0..500 {
            let file = dir.create_new(&number.to_string()).unwrap();
            file.write_all_at(&[7; 10], 0).unwrap();
        }
    }
    assert_eq!(bytes_of_all_files(&from).unwrap(), 10_000);
    let parts = AllFiles::new(from.clone(), 1 << 20).map(Result::unwrap);
    let created = parts.map(|part| {
        let changes = Changes::of(&part).unwrap().map(Result::unwrap);
        changes.filter(|(_, it)| *it == Change::Create).count()
    });
    let created: Vec<_> = created.collect();
    assert_eq!(created.iter().sum::<usize>(), 1000);
    assert!(created.iter().all(|count| *count < 100), "{created:?}");
    assert!(created.len() < 30, "{created:?}");
    copy(&from, &to).unwrap();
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
