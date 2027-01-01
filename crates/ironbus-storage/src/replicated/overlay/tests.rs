// SPDX-License-Identifier: MIT OR Apache-2.0
use super::super::files::tests::{content, work, User};
use super::super::Applier;
use super::*;
use crate::fs::InMemoryFs;
use crate::sim::{seeds, SplitMix64};

/// Another disk with the same files.
fn copy(from: &InMemoryFs) -> InMemoryFs {
    let to = InMemoryFs::new();
    for (path, bytes) in content(from) {
        let mut names: Vec<_> = path.split('/').collect();
        let name = names.pop().unwrap();
        let dir = names.iter();
        let dir = dir.fold(to.clone(), |dir, name| dir.subdir(name).unwrap());
        let file = dir.create_new(name).unwrap();
        file.write_all_at(&bytes, 0).unwrap();
    }
    to
}

/// Somebody who changes files here sees the same as on an ordinary disk, and the disk below does not change.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn it_looks_like_an_ordinary_disk() {
    let mut from_below = 0;
    for seed in seeds(0..300) {
        let mut random = SplitMix64::new(seed);
        let mut first = User::new(InMemoryFs::new());
        for _ in 0..100 {
            first.act([(); 5].map(|()| random.next_u64()));
        }
        let below = first.root;
        let other = copy(&below);
        let before = content(&below);
        let (mut user, mut expected) = (
            User::new(Overlay::new(Some(below.clone()))),
            User::new(other.clone()),
        );
        for step in 0..200 {
            let numbers = [(); 5].map(|()| random.next_u64());
            let (found, expected) = (user.act(numbers), expected.act(numbers));
            assert_eq!(found, expected, "seed {seed}, step {step}");
        }
        assert_eq!(content(&user.root), content(&other), "seed {seed}");
        for name in ["x", "y", "z"] {
            let found = user.root.exists(name).unwrap();
            assert_eq!(found, other.exists(name).unwrap(), "seed {seed}");
        }
        assert_eq!(content(&below), before, "seed {seed}");
        // The files that are still those from before, at least in part.
        let files = lock(&user.root.dir.files);
        let files = files.values().flatten().map(|file| lock(file).below_len);
        from_below += files.filter(|len| *len > 0).count();
    }
    assert!(from_below > 100, "{from_below}");
}

/// The files of a node can lack changes that are in its log, or have only a part of them. With the log, they are complete.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn it_shows_what_a_start_would_see() {
    for seed in seeds(0..300) {
        let mut random = SplitMix64::new(seed);
        let (entries, expected) = work(seed, 200);
        let mut below = |end: usize| usize::try_from(random.next_u64() % (end as u64 + 1)).unwrap();
        let made = below(entries.len());
        let safe = below(made);
        let node = InMemoryFs::new();
        let mut applier = Applier::new(node.clone());
        for entry in &entries[..safe] {
            applier.apply(entry).unwrap();
        }
        applier.take_changed().sync().unwrap();
        for entry in &entries[safe..made] {
            applier.apply(entry).unwrap();
        }
        node.simulate_power_loss_with(random.next_u64());

        let before = content(&node);
        let with_log = Overlay::new(Some(node.clone()));
        let mut applier = Applier::new(with_log.clone());
        for entry in &entries[safe..] {
            applier.apply(entry).unwrap();
        }
        applier.take_changed().sync().unwrap();
        assert_eq!(content(&with_log), expected, "seed {seed}");
        assert_eq!(content(&node), before, "seed {seed}");
    }
}

/// What another disk would answer in rare cases.
#[test]
fn what_is_not_there_is_an_error() {
    let below = InMemoryFs::new();
    let file = below.subdir("full").unwrap().create_new("one").unwrap();
    file.write_all_at(b"abc", 0).unwrap();
    let fs = Overlay::new(Some(below.clone()));
    let kind = |error: io::Error| error.kind();
    for name in ["none", "full"] {
        assert_eq!(fs.open(name).err().map(kind), Some(io::ErrorKind::NotFound));
    }
    let missing = fs.remove_subdir("none").map_err(kind);
    assert_eq!(missing, Err(io::ErrorKind::NotFound));
    assert!(fs.existing_subdir("none").unwrap().is_none());
    assert!(fs.remove_subdir("full").is_err());
    for name in ["", "..", "a/b"] {
        assert!(fs.create_new(name).is_err() && fs.subdir(name).is_err());
    }
    let full = fs.subdir("full").unwrap();
    let file = full.open("one").unwrap();
    let too_far = file.write_all_at(b"abc", u64::MAX - 1).map_err(kind);
    assert_eq!(too_far, Err(io::ErrorKind::InvalidInput));
    // An empty write does not make it longer.
    file.write_all_at(b"", 10).unwrap();
    assert_eq!(file.len().unwrap(), 3);
    full.remove("one").unwrap();
    fs.remove_subdir("full").unwrap();
    assert!(!fs.subdir_exists("full").unwrap());
    assert_eq!(fs.list_subdirs().unwrap(), Vec::<String>::new());
    // It comes back without the file.
    assert_eq!(fs.subdir("full").unwrap().list().unwrap().len(), 0);
    assert!(below.subdir("full").unwrap().exists("one").unwrap());
}
