// SPDX-License-Identifier: MIT OR Apache-2.0
use super::super::Applier;
use super::*;
#[cfg(unix)]
use crate::fault::FaultFs;
use crate::fs::InMemoryFs;
#[cfg(unix)]
use crate::segment::StorageError;
use crate::sim::{seeds, SplitMix64};
use std::time::Duration;

type Entries = Arc<Mutex<VecDeque<Vec<u8>>>>;

/// The disk of a broker on a node with the files in `root`, and the entries for the nodes.
fn replicated(root: &InMemoryFs) -> (ReplicatedFs<InMemoryFs>, Entries) {
    let entries = Entries::default();
    let taken = Arc::clone(&entries);
    let propose = move |entry| lock(&taken).push_back(entry);
    (ReplicatedFs::new(root.clone(), propose).unwrap(), entries)
}

/// All files with their paths and their content.
pub(in crate::replicated) fn content<F: Filesystem>(dir: &F) -> BTreeMap<String, Vec<u8>> {
    let mut all = BTreeMap::new();
    for name in dir.list().unwrap() {
        let file = dir.open(&name).unwrap();
        let mut bytes = vec![0xEE; usize::try_from(file.len().unwrap()).unwrap()];
        file.read_exact_at(&mut bytes, 0).unwrap();
        all.insert(name, bytes);
    }
    for name in dir.list_subdirs().unwrap() {
        let inner = content(&dir.subdir(&name).unwrap());
        all.extend(
            inner
                .into_iter()
                .map(|(path, bytes)| (join(&name, &path), bytes)),
        );
    }
    all
}

/// Somebody who changes files and looks at them.
pub(in crate::replicated) struct User<F: Filesystem> {
    pub(in crate::replicated) root: F,
    /// The open files with their paths. A file can be open more than once.
    open: Vec<(String, F::File)>,
    /// Files that were open when they were removed.
    removed: Vec<F::File>,
}

const DIRS: [&[&str]; 4] = [&[], &["a"], &["b"], &["a", "c"]];

impl<F: Filesystem + Clone> User<F> {
    pub(in crate::replicated) fn new(root: F) -> User<F> {
        User {
            root,
            open: Vec::new(),
            removed: Vec::new(),
        }
    }

    fn dir(&self, number: usize) -> F {
        let names = DIRS[number].iter();
        names.fold(self.root.clone(), |dir, name| dir.subdir(name).unwrap())
    }

    /// Does what `numbers` say, and returns what it has seen.
    pub(in crate::replicated) fn act(&mut self, numbers: [u64; 5]) -> String {
        let [what, which, a, b, c] = numbers;
        let small = |number: u64, end: usize| usize::try_from(number % end as u64).unwrap();
        let which = small(which, 1000);
        let (dir, name) = (which % DIRS.len(), ["x", "y", "z"][small(a, 3)]);
        let path = format!("{}/{name}", DIRS[dir].join("/"));
        let file = (!self.open.is_empty()).then(|| &self.open[which % self.open.len()].1);
        // Most writes are at the end, as those of a broker.
        let len = file.map_or(0, |file| file.len().unwrap());
        let offset = if a % 3 == 0 { b % 2000 } else { len };
        match (what % 20, file) {
            (0..=2, _) => match self.dir(dir).create_new(name) {
                Ok(file) => self.open.push((path, file)),
                Err(error) => return format!("{:?}", error.kind()),
            },
            (3, _) => match self.dir(dir).open(name) {
                Ok(file) => self.open.push((path, file)),
                Err(error) => return format!("{:?}", error.kind()),
            },
            (4, _) => {
                let removed = self.dir(dir).remove(name);
                let open = std::mem::take(&mut self.open);
                let (gone, open): (Vec<_>, Vec<_>) =
                    open.into_iter().partition(|(other, _)| *other == path);
                self.removed.extend(gone.into_iter().map(|(_, file)| file));
                self.open = open;
                return format!("{:?}", removed.map_err(|error| error.kind()));
            }
            // In memory, a directory without files does not exist.
            (5, _) if DIRS[dir].len() == 1 && content(&self.dir(dir)).is_empty() => {
                let empty = self.dir(dir);
                for name in empty.list_subdirs().unwrap() {
                    empty.remove_subdir(&name).unwrap();
                }
                let _ = self.root.remove_subdir(DIRS[dir][0]);
                return String::new();
            }
            (6..=10, Some(file)) => {
                let bytes = vec![b.to_le_bytes()[1]; 1 + small(c, 700)];
                file.write_all_at(&bytes, offset).unwrap();
            }
            (11, Some(file)) => file.set_len(b % 2500).unwrap(),
            (12, Some(file)) => {
                file.preallocate(b % 2500).unwrap();
                if file.len().unwrap() < b % 2500 {
                    file.set_len(b % 2500).unwrap();
                }
            }
            (13, _) if !self.removed.is_empty() => {
                let file = &self.removed[which % self.removed.len()];
                let mut bytes = [0xEE; 50];
                let read = file.read_at(&mut bytes, b % 2000).unwrap();
                return format!("{:?} {:?}", file.len(), &bytes[..read]);
            }
            // Whoever opens the file again sees all that was done with it.
            (14, Some(_)) => drop(self.open.swap_remove(which % self.open.len())),
            (_, Some(file)) => {
                let mut bytes = vec![0xEE; small(c, 700)];
                let read = file.read_at(&mut bytes, b % 2500).unwrap();
                return format!("{len} {:?}", &bytes[..read]);
            }
            _ => {}
        }
        format!("{:?}", self.dir(dir).list())
    }
}

/// A user with random wishes. Returns all entries that this made, and the files in the end.
pub(in crate::replicated) fn work(
    seed: u64,
    steps: usize,
) -> (Vec<Vec<u8>>, BTreeMap<String, Vec<u8>>) {
    let mut random = SplitMix64::new(seed);
    let node = InMemoryFs::new();
    let (fs, entries) = replicated(&node);
    let mut applier = Applier::new(node.clone());
    let (mut user, mut expected) = (User::new(fs.clone()), User::new(InMemoryFs::new()));
    let mut all = Vec::new();
    let mut apply_next = || {
        if let Some(entry) = lock(&entries).pop_front() {
            fs.applied(applier.apply(&entry).unwrap());
            all.push(entry);
        }
    };
    for step in 0..steps {
        let numbers = [(); 5].map(|()| random.next_u64());
        let (found, expected) = (user.act(numbers), expected.act(numbers));
        assert_eq!(found, expected, "seed {seed}, step {step}");
        match random.next_u64() % 8 {
            0 | 1 => drop(fs.start_sync().unwrap()),
            2 | 3 => apply_next(),
            _ => {}
        }
    }
    let sync = fs.start_sync().unwrap();
    while !fs.is_synced(sync).unwrap() {
        apply_next();
    }
    // Nothing is waiting, so this returns at once.
    fs.sync_dir().unwrap();
    let expected = content(&expected.root);
    assert_eq!(content(&fs), expected, "seed {seed}");
    assert_eq!(content(&node), expected, "seed {seed}");
    // A broker that starts now has the same.
    assert_eq!(content(&replicated(&node).0), expected, "seed {seed}");
    (all, expected)
}

/// A broker that has to refuse damaged files sees that everywhere, but nobody else does.
#[test]
fn the_same_files_can_be_strict_and_not() {
    let (files, _) = replicated(&InMemoryFs::new());
    let seen = |files: &ReplicatedFs<InMemoryFs>| {
        let dir = files.subdir("dir").unwrap();
        let inner = dir.subdir("inner").unwrap();
        let again = files.clone().existing_subdir("dir").unwrap().unwrap();
        [files, &dir, &inner, &again].map(Filesystem::must_be_whole)
    };
    let strict = files.with_copies(true);
    assert_eq!(seen(&strict), [true; 4]);
    assert_eq!(seen(&files), [false; 4]);
    assert_eq!(seen(&strict.with_copies(false)), [false; 4]);
    strict.create_new("new").unwrap();
    assert!(files.exists("new").unwrap());
}

/// The broker always sees its own changes, however late they are made. In the end, all nodes have the same files.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn it_looks_like_an_ordinary_disk() {
    for seed in seeds(0..300) {
        let (entries, expected) = work(seed, 300);
        let other = InMemoryFs::new();
        let mut applier = Applier::new(other.clone());
        for entry in &entries {
            applier.apply(entry).unwrap();
        }
        assert_eq!(content(&other), expected, "seed {seed}");
    }
}

/// After a crash, each file has some of the changes since the last sync, or none, or all. Whatever there is, applying the entries once
/// more makes the files right.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn entries_can_be_applied_again_after_a_crash() {
    for seed in seeds(0..300) {
        let mut random = SplitMix64::new(seed);
        let (entries, expected) = work(seed, 200);
        let node = InMemoryFs::new();
        let (mut synced, mut next) = (0, 0);
        for _ in 0..4 {
            let mut applier = Applier::new(node.clone());
            // Not all entries are applied again before the next crash.
            next = synced;
            let goal = next + usize::from(random.next_u64().to_le_bytes()[0]) * entries.len() / 400;
            while next < goal.min(entries.len()) {
                applier.apply(&entries[next]).unwrap();
                next += 1;
                match random.next_u64() % 12 {
                    0 => {
                        applier.take_changed().sync().unwrap();
                        synced = next;
                    }
                    // The disk has written some files earlier than it had to.
                    1 | 2 => {
                        for name in node.list().unwrap() {
                            if random.next_u64() % 2 == 0 {
                                node.open(&name).unwrap().sync_all().unwrap();
                            }
                        }
                    }
                    3 => node.sync_dir().unwrap(),
                    _ => {}
                }
            }
            // Only the program has ended, or the power is gone.
            if random.next_u64() % 3 > 0 {
                node.simulate_power_loss_with(random.next_u64());
            }
        }
        let mut applier = Applier::new(node.clone());
        for entry in &entries[synced..] {
            applier.apply(entry).unwrap();
        }
        assert_eq!(content(&node), expected, "seed {seed}, {next}");
        applier.take_changed().sync().unwrap();
        node.simulate_power_loss();
        assert_eq!(content(&node), expected, "seed {seed}, after a sync");
    }
}

/// On some disks, there can be anything in a file after a power loss, as long as nobody has synced it.
#[test]
fn a_new_file_has_nothing_from_before_a_crash() {
    let root = InMemoryFs::new();
    let (fs, entries) = replicated(&root);
    let file = fs.create_new("one").unwrap();
    file.write_all_at(b"abc", 2).unwrap();
    fs.start_sync().unwrap();
    let entry = lock(&entries).pop_front().unwrap();
    let file = root.create_new("one").unwrap();
    file.write_all_at(b"what is this?", 0).unwrap();
    Applier::new(root.clone()).apply(&entry).unwrap();
    assert_eq!(content(&root)["one"], b"\0\0abc");
}

/// Tells [`node`] that no more entries come, also if a test fails.
struct End<'a>(&'a Entries);

impl Drop for End<'_> {
    fn drop(&mut self) {
        lock(self.0).push_back(Vec::new());
    }
}

/// Applies the entries on a thread of its own as they come, each a little late, until it gets an empty one.
fn node(fs: &ReplicatedFs<InMemoryFs>, root: &InMemoryFs, entries: &Entries) {
    let mut applier = Applier::new(root.clone());
    loop {
        let entry = lock(entries).pop_front();
        match entry {
            Some(entry) if entry.is_empty() => return,
            Some(entry) => fs.applied(applier.apply(&entry).unwrap()),
            None => std::thread::sleep(Duration::from_micros(200)),
        }
    }
}

/// A sync returns when the node has made all changes before it, of all files.
#[test]
fn a_sync_waits_for_the_nodes() {
    let root = InMemoryFs::new();
    let (fs, entries) = replicated(&root);
    std::thread::scope(|threads| {
        let _end = End(&entries);
        threads.spawn(|| node(&fs, &root, &entries));
        let dir = fs.subdir("orders").unwrap();
        let (one, two) = (
            fs.create_new("one").unwrap(),
            dir.create_new("two").unwrap(),
        );
        for round in 0..20_u8 {
            let at = u64::from(round);
            one.write_all_at(&[round], at).unwrap();
            two.write_all_at(&[round], at).unwrap();
            assert!(content(&root).len() < 3);
            match round % 3 {
                0 => one.sync_data().unwrap(),
                1 => one.sync_all().unwrap(),
                _ => fs.sync_dir().unwrap(),
            }
            let written = (0..=round).collect::<Vec<_>>();
            let found = content(&root);
            assert_eq!(found["one"], written);
            assert_eq!(found["orders/two"], written);
        }
    });
}

/// Whoever writes faster than the nodes can store it has to wait, and the memory has a limit.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn a_broker_does_not_get_too_far_ahead_of_the_nodes() {
    let root = InMemoryFs::new();
    let (fs, entries) = replicated(&root);
    std::thread::scope(|threads| {
        let _end = End(&entries);
        threads.spawn(|| node(&fs, &root, &entries));
        let file = fs.create_new("large").unwrap();
        // One write is larger than all that may wait.
        let bytes: Vec<u8> = (0..3 * MOST_WAITING_BYTES)
            .map(|at| at.to_le_bytes()[1])
            .collect();
        file.write_all_at(&bytes, 5).unwrap();
        let waiting = lock(&fs.shared.state).waiting_bytes;
        assert!(waiting < MOST_WAITING_BYTES + 2 * ENTRY_BYTES, "{waiting}");
        file.sync_data().unwrap();
        let found = content(&root).remove("large").unwrap();
        assert_eq!(found[..5], [0; 5]);
        assert!(found[5..] == bytes);
    });
    assert_eq!(lock(&fs.shared.state).waiting_bytes, 0);
}

/// When another node takes over, nothing can be changed or seen here any more, and nobody waits for ever.
#[test]
fn nothing_works_after_the_end() {
    let root = InMemoryFs::new();
    let (fs, entries) = replicated(&root);
    let file = fs.create_new("one").unwrap();
    file.write_all_at(b"abc", 0).unwrap();
    std::thread::scope(|threads| {
        let waiting = threads.spawn(|| file.sync_data());
        while lock(&entries).is_empty() {
            std::thread::sleep(Duration::from_millis(1));
        }
        fs.close();
        assert!(waiting.join().unwrap().is_err());
    });
    let all = [
        file.sync_data(),
        fs.start_sync().map(drop),
        fs.is_synced(0).map(drop),
        file.write_all_at(b"d", 3),
        file.set_len(1),
        file.len().map(drop),
        file.read_at(&mut [0], 0).map(drop),
        file.preallocate(100).map(drop),
        fs.open("one").map(drop),
        fs.create_new("two").map(drop),
        fs.remove("one"),
        fs.list().map(drop),
        fs.exists("one").map(drop),
        fs.subdir("a").map(drop),
        fs.subdir_exists("a").map(drop),
        fs.list_subdirs().map(drop),
    ];
    for (number, result) in all.into_iter().enumerate() {
        assert!(result.is_err(), "{number}");
    }
    // The nodes had agreed on the entry all the same. This is no matter for the old broker, but a new one has it.
    let entry = lock(&entries).pop_front().unwrap();
    fs.applied(Applier::new(root.clone()).apply(&entry).unwrap());
    assert_eq!(content(&root)["one"], b"abc");
    assert!(lock(&entries).is_empty());
}

/// Whoever has closed the files relies on that.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn the_nodes_get_nothing_after_the_end() {
    for _ in 0..20 {
        let root = InMemoryFs::new();
        let (fs, entries) = replicated(&root);
        let file = fs.create_new("large").unwrap();
        let bytes = vec![1; 2 * MOST_WAITING_BYTES];
        std::thread::scope(|threads| {
            let _end = End(&entries);
            let writer = threads.spawn(|| file.write_all_at(&bytes, 0));
            while lock(&fs.shared.state).waiting_bytes < MOST_WAITING_BYTES {
                std::thread::yield_now();
            }
            // Now there is room for one more, and the writer wakes up.
            let entry = lock(&entries).pop_front().unwrap();
            fs.applied(Applier::new(root.clone()).apply(&entry).unwrap());
            fs.close();
            let count = lock(&entries).len();
            assert!(writer.join().unwrap().is_err());
            assert_eq!(lock(&entries).len(), count);
        });
    }
}

/// A broker that has to refuse damaged files cannot use them any more once it has found something.
#[test]
fn files_that_must_be_whole_are_closed_at_the_first_damage() {
    let (files, _entries) = replicated(&InMemoryFs::new());
    let count = Arc::new(Mutex::new(0));
    let ends = Arc::clone(&count);
    files.at_close(move || *lock(&ends) += 1);
    let strict = files.with_copies(true);
    let dir = strict.subdir("dir").unwrap();
    files.found_damage("no matter");
    assert!(!files.is_closed() && files.damage().is_none());
    dir.found_damage("one");
    strict.found_damage("two");
    assert!(files.is_closed() && strict.create_new("new").is_err());
    assert_eq!([files.damage(), strict.damage()], [Some("one"); 2]);
    assert_eq!(*lock(&count), 1);

    // An ordinary end is something else.
    let (files, _entries) = replicated(&InMemoryFs::new());
    files.close();
    assert!(files.damage().is_none());
}

/// A disk that cannot read a sector any more says so.
#[test]
#[cfg(unix)]
fn a_sector_that_cannot_be_read_is_damage() {
    for must_be_whole in [false, true] {
        let root = InMemoryFs::new();
        let file = root.create_new("one").unwrap();
        file.write_all_at(b"abc", 0).unwrap();
        let (disk, control) = FaultFs::new(root);
        let files = ReplicatedFs::new(disk, drop::<Vec<u8>>).unwrap();
        let file = files.with_copies(must_be_whole).open("one").unwrap();
        control.fail_read_on(1);
        assert!(file.read_at(&mut [0; 3], 0).is_err());
        assert!(!files.is_closed());
        control.set_unreadable(true);
        let error = file.read_at(&mut [0; 3], 0).unwrap_err();
        assert!(StorageError::from(error).is_damage());
        assert_eq!(files.is_closed(), must_be_whole);
        let damage = files
            .damage()
            .map(|text| text.contains("cannot read memory/one"));
        assert_eq!(damage, must_be_whole.then_some(true));
    }
}

/// So the clients can hear of the end of a broker before it does.
#[test]
fn something_can_be_done_right_before_the_end() {
    let (fs, _entries) = replicated(&InMemoryFs::new());
    let done = Arc::<Mutex<Vec<(u32, bool)>>>::default();
    let note = |number: u32| {
        let (done, its_fs) = (Arc::clone(&done), fs.clone());
        move || lock(&done).push((number, its_fs.is_closed()))
    };
    fs.at_close(note(1));
    fs.at_close(note(2));
    assert!(lock(&done).is_empty() && !fs.is_closed());
    fs.close();
    assert_eq!(*lock(&done), [(2, false)]);
    fs.close();
    fs.at_close(note(3));
    assert_eq!(*lock(&done), [(2, false), (3, true)]);
}

/// Files that nobody uses any more are forgotten.
#[test]
#[cfg_attr(miri, ignore = "takes too long")]
fn it_does_not_remember_files_for_ever() {
    let root = InMemoryFs::new();
    let (fs, entries) = replicated(&root);
    let mut applier = Applier::new(root);
    for number in 0..1000 {
        let name = format!("file-{number}");
        fs.create_new(&name)
            .unwrap()
            .write_all_at(b"abc", 0)
            .unwrap();
        fs.start_sync().unwrap();
        let entry = lock(&entries).pop_front().unwrap();
        fs.applied(applier.apply(&entry).unwrap());
    }
    assert_eq!(fs.list().unwrap().len(), 1000);
    let state = lock(&fs.shared.state);
    assert!(state.files.len() < 100, "{}", state.files.len());
}

/// The errors are the same as those of a real disk.
#[test]
fn what_is_not_possible_is_an_error() {
    use io::ErrorKind::{AlreadyExists, InvalidInput, NotFound};
    let (fs, _) = replicated(&InMemoryFs::new());
    let kind = |result: io::Result<()>| result.unwrap_err().kind();
    let dir = fs.subdir("dir").unwrap();
    let file = dir.create_new("file").unwrap();
    assert_eq!(kind(dir.create_new("file").map(drop)), AlreadyExists);
    assert_eq!(kind(fs.create_new("dir").map(drop)), AlreadyExists);
    assert_eq!(kind(dir.subdir("file").map(drop)), AlreadyExists);
    assert_eq!(kind(fs.open("file").map(drop)), NotFound);
    assert_eq!(kind(fs.remove("file")), NotFound);
    assert_eq!(kind(fs.remove_subdir("other")), NotFound);
    assert!(fs.remove_subdir("dir").is_err());
    for name in ["", ".", "..", "a/b", &"a".repeat(256)] {
        assert_eq!(kind(fs.create_new(name).map(drop)), InvalidInput);
        assert_eq!(kind(fs.subdir(name).map(drop)), InvalidInput);
    }
    dir.remove("file").unwrap();
    // It would be written into another file that gets the same name.
    assert_eq!(kind(file.write_all_at(b"abc", 0)), NotFound);
    fs.remove_subdir("dir").unwrap();
    assert_eq!(kind(dir.create_new("file").map(drop)), NotFound);
    assert_eq!(kind(dir.list().map(drop)), NotFound);
}
