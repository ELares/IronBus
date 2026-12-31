// SPDX-License-Identifier: MIT OR Apache-2.0
//! The files of the broker in a cluster.

use super::entry::{Change, Draft};
use crate::fs::{check_length, is_plain_component, Filesystem};
use crate::io::{is_unreadable, no_space, DiskSpace, RandomAccessFile, Reservation};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

/// How many bytes an entry has at most, about. A longer write gets several.
const ENTRY_BYTES: usize = 256 << 10;

/// How many bytes can wait for the nodes. Whoever wants to write more waits, too.
const MOST_WAITING_BYTES: usize = if cfg!(test) { 1 << 20 } else { 64 << 20 };

/// The files of the broker in a cluster, see the [module](super).
///
/// A sync makes all changes safe, not only those of one file. Without a sync, the nodes get them when there are enough of them.
#[derive(Clone)]
pub struct ReplicatedFs<F: Filesystem> {
    shared: Arc<Shared<F>>,
    /// Which directory this is. The outermost one has an empty path.
    path: String,
    /// The same directory in the files of the node.
    local: OnceLock<F>,
    /// See [`ReplicatedFs::with_copies`].
    must_be_whole: bool,
}

struct Shared<F: Filesystem> {
    root: F,
    propose: Box<dyn Fn(Vec<u8>) + Send + Sync>,
    is_closed: AtomicBool,
    /// See [`ReplicatedFs::damage`].
    damage: OnceLock<String>,
    /// See [`ReplicatedFs::at_close`].
    at_close: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    state: Mutex<State<F>>,
    /// Changes were made, or no more will be.
    progress: Condvar,
}

/// All of it is as the broker sees it.
struct State<F: Filesystem> {
    /// What is in each directory.
    dirs: HashMap<String, BTreeMap<String, Kind>>,
    /// The files that somebody has open, or that have changes on their way.
    files: HashMap<String, Weak<File<F>>>,
    /// With how many `files` it is time to look for those that are not needed any more.
    many_files: usize,
    /// How many changes there have been.
    changes: u64,
    /// How many of them the node has made.
    made: u64,
    /// The changes that the nodes do not have yet, and what belongs to them.
    draft: Draft,
    next: Part<F>,
    /// How many entries there have been.
    entries: u64,
    /// The entries that the nodes have, but this one has not applied yet.
    on_their_way: VecDeque<Part<F>>,
    waiting_bytes: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    File,
    Dir,
}

/// What this side knows of an entry.
struct Part<F: Filesystem> {
    /// The number of its last change.
    last: u64,
    bytes: usize,
    /// The files whose content it changes.
    changed: Vec<Arc<File<F>>>,
    created: Vec<Arc<File<F>>>,
}

impl<F: Filesystem> Default for Part<F> {
    fn default() -> Part<F> {
        Part {
            last: 0,
            bytes: 0,
            changed: Vec::new(),
            created: Vec::new(),
        }
    }
}

struct File<F: Filesystem> {
    path: String,
    /// The file of the node. A new one is missing until the node has created it.
    local: OnceLock<Arc<F::File>>,
    content: Mutex<Content>,
}

#[derive(Default)]
struct Content {
    len: u64,
    is_removed: bool,
    /// What the node has not made yet, with the numbers of the changes.
    changes: Arc<Vec<(u64, Pending)>>,
    /// How many entries there had been when this file was put into [`Part::changed`].
    noted_at: Option<u64>,
}

#[derive(Clone)]
enum Pending {
    Write(u64, Arc<[u8]>),
    SetLen(u64),
}

pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(super) fn not_found() -> io::Error {
    io::ErrorKind::NotFound.into()
}

fn closed() -> io::Error {
    io::Error::other("this node does not run the broker of the cluster any more")
}

/// The path of `name` in the directory at `dir`.
pub(super) fn join(dir: &str, name: &str) -> String {
    match dir {
        "" => name.to_owned(),
        dir => format!("{dir}/{name}"),
    }
}

impl<F: Filesystem + Clone> ReplicatedFs<F> {
    /// The files in `root`, for a broker that starts now. All nodes must have the same.
    ///
    /// `propose` takes the entries. It must not wait for anything. The nodes have to apply them in this order, and
    /// [`ReplicatedFs::applied`] has to be told after each of them.
    ///
    /// # Errors
    /// An IO error while it looks which files there are.
    pub fn new(
        root: F,
        propose: impl Fn(Vec<u8>) + Send + Sync + 'static,
    ) -> io::Result<ReplicatedFs<F>> {
        let mut dirs = HashMap::new();
        let mut unread = vec![(String::new(), root.clone())];
        while let Some((path, dir)) = unread.pop() {
            let files = dir.list()?.into_iter().map(|name| (name, Kind::File));
            let mut names: BTreeMap<_, _> = files.collect();
            for name in dir.list_subdirs()? {
                unread.push((join(&path, &name), dir.subdir(&name)?));
                names.insert(name, Kind::Dir);
            }
            dirs.insert(path, names);
        }
        let state = State {
            dirs,
            files: HashMap::new(),
            many_files: 64,
            changes: 0,
            made: 0,
            draft: Draft::new(),
            next: Part::default(),
            entries: 0,
            on_their_way: VecDeque::new(),
            waiting_bytes: 0,
        };
        Ok(ReplicatedFs {
            shared: Arc::new(Shared {
                root,
                propose: Box::new(propose),
                is_closed: AtomicBool::new(false),
                damage: OnceLock::new(),
                at_close: Mutex::default(),
                state: Mutex::new(state),
                progress: Condvar::new(),
            }),
            path: String::new(),
            local: OnceLock::new(),
            must_be_whole: false,
        })
    }

    /// The same files, for a broker that has to refuse them if something in them is damaged ([`Filesystem::must_be_whole`]), or for one
    /// that has to do with what there is. It is the first one as long as another node can have better files.
    #[must_use]
    pub fn with_copies(&self, must_be_whole: bool) -> ReplicatedFs<F> {
        ReplicatedFs {
            must_be_whole,
            ..self.clone()
        }
    }

    /// This node has applied the next of the entries. `created` are the files that [`Applier::apply`](super::Applier::apply) has
    /// returned.
    pub fn applied(&self, created: Vec<Arc<F::File>>) {
        let mut state = lock(&self.shared.state);
        let Some(part) = state.on_their_way.pop_front() else {
            return;
        };
        for (file, local) in part.created.iter().zip(created) {
            let _ = file.local.set(local);
        }
        for file in &part.changed {
            let mut content = lock(&file.content);
            if content
                .changes
                .iter()
                .any(|(number, _)| *number > part.last)
            {
                Arc::make_mut(&mut content.changes).retain(|(number, _)| *number > part.last);
            } else {
                content.changes = Arc::default();
            }
        }
        state.made = part.last;
        state.waiting_bytes -= part.bytes;
        self.shared.progress.notify_all();
    }

    /// This node does not run the broker any more. From now on, whatever the broker does with its files fails, and the changes that
    /// were not applied yet are forgotten. If the nodes have agreed on some of them, they are applied all the same. When this returns,
    /// the node has got all entries that there will ever be from here.
    pub fn close(&self) {
        self.shared.close();
    }

    /// Runs `what` when the files are closed, before the broker can notice that. If they are closed already, this is now. Only the last
    /// one counts.
    pub fn at_close(&self, what: impl FnOnce() + Send + 'static) {
        let mut at_close = lock(&self.shared.at_close);
        if self.is_closed() {
            what();
        } else {
            *at_close = Some(Box::new(what));
        }
    }

    /// Whether the broker cannot use the files any more, see [`ReplicatedFs::close`].
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.shared.is_closed.load(Ordering::SeqCst)
    }

    /// What is damaged in these files, if the broker has found something and they had to be whole ([`Filesystem::found_damage`]). Then they
    /// are closed.
    #[must_use]
    pub fn damage(&self) -> Option<&str> {
        self.shared.damage.get().map(String::as_str)
    }

    /// Like [`Filesystem::sync_dir`], but does not wait. Returns what [`ReplicatedFs::is_synced`] needs.
    ///
    /// # Errors
    /// If this node does not run the broker any more.
    pub fn start_sync(&self) -> io::Result<u64> {
        let mut state = self.shared.state()?;
        self.shared.propose(&mut state);
        Ok(state.changes)
    }

    /// Whether everything is safe that was there at [`ReplicatedFs::start_sync`].
    ///
    /// # Errors
    /// If this node does not run the broker any more.
    pub fn is_synced(&self, sync: u64) -> io::Result<bool> {
        Ok(self.shared.state()?.made >= sync)
    }

    /// The directory in the files of the node. Only called if there is a file in it, so it does not create one.
    fn local(&self) -> io::Result<&F> {
        if let Some(dir) = self.local.get() {
            return Ok(dir);
        }
        let mut dir = self.shared.root.clone();
        for name in self.path.split('/').filter(|name| !name.is_empty()) {
            dir = dir.subdir(name)?;
        }
        Ok(self.local.get_or_init(|| dir))
    }
}

impl<F: Filesystem> Shared<F> {
    /// See [`ReplicatedFs::close`].
    fn close(&self) {
        // This does not wait for whoever has the lock of the state now, and may wait for the disk with it.
        let mut at_close = lock(&self.at_close);
        if let Some(run) = at_close.take() {
            run();
        }
        self.is_closed.store(true, Ordering::SeqCst);
        drop(at_close);
        let mut state = lock(&self.state);
        state.on_their_way.clear();
        self.progress.notify_all();
    }

    /// Closes the files because something in them is damaged.
    fn found_damage(&self, what: &str) {
        // Only the first damage counts. The rest could be a consequence of it.
        let _ = self.damage.set(what.to_owned());
        // If another thread is just closing them, this one has to wait for that. Otherwise, a client could still hear of the damage.
        self.close();
    }

    fn check_open(&self) -> io::Result<()> {
        if self.is_closed.load(Ordering::SeqCst) {
            return Err(closed());
        }
        Ok(())
    }

    fn state(&self) -> io::Result<MutexGuard<'_, State<F>>> {
        let state = lock(&self.state);
        self.check_open().map(|()| state)
    }

    fn wait<'a>(&self, state: MutexGuard<'a, State<F>>) -> io::Result<MutexGuard<'a, State<F>>> {
        self.check_open()?;
        let state = self.progress.wait(state);
        // Whoever has closed the files relies on it that nobody proposes anything after that.
        self.check_open()?;
        Ok(state.unwrap_or_else(PoisonError::into_inner))
    }

    /// Gives the changes to the nodes that they do not have yet.
    fn propose(&self, state: &mut State<F>) {
        if state.draft.is_empty() {
            return;
        }
        let draft = std::mem::replace(&mut state.draft, Draft::new());
        let mut part = std::mem::take(&mut state.next);
        part.last = state.changes;
        part.bytes = draft.len();
        state.entries += 1;
        state.waiting_bytes += part.bytes;
        state.on_their_way.push_back(part);
        (self.propose)(draft.finish());
    }

    /// Adds a change of the content of `file`.
    fn change(&self, file: &Arc<File<F>>, change: Change<'_>) -> io::Result<()> {
        let mut state = self.state()?;
        while state.waiting_bytes >= MOST_WAITING_BYTES {
            state = self.wait(state)?;
        }
        let mut content = lock(&file.content);
        if content.is_removed {
            return Err(not_found());
        }
        let (len, pending) = match change {
            Change::Write(offset, bytes) => {
                let end = offset.checked_add(bytes.len() as u64);
                let end = end.ok_or(io::ErrorKind::InvalidInput)?;
                (
                    content.len.max(end),
                    Some(Pending::Write(offset, bytes.into())),
                )
            }
            Change::SetLen(len) => (len, Some(Pending::SetLen(len))),
            Change::Reserve(len) => (content.len.max(len), None),
            _ => (content.len, None),
        };
        content.len = len;
        let number = state.add(&file.path, change);
        if let Some(pending) = pending {
            Arc::make_mut(&mut content.changes).push((number, pending));
        }
        // This also keeps the file here until the node has made the change. Before that, whoever opens it could not see its length.
        if content.noted_at != Some(state.entries) {
            content.noted_at = Some(state.entries);
            state.next.changed.push(Arc::clone(file));
        }
        drop(content);
        if state.draft.len() >= ENTRY_BYTES {
            self.propose(&mut state);
        }
        Ok(())
    }

    /// Waits until this node has made all changes that there are now. The nodes have agreed on them then.
    fn sync(&self) -> io::Result<()> {
        let mut state = self.state()?;
        let last = state.changes;
        if state.made < last {
            self.propose(&mut state);
        }
        while state.made < last {
            state = self.wait(state)?;
        }
        Ok(())
    }

    /// The space of the node's disk that is left when all changes are made.
    fn disk_space(&self, disk: Option<DiskSpace>) -> Option<DiskSpace> {
        let state = lock(&self.state);
        let waiting = (state.waiting_bytes + state.draft.len()) as u64;
        disk.map(|disk| DiskSpace {
            free: disk.free.saturating_sub(waiting),
            ..disk
        })
    }
}

impl<F: Filesystem> State<F> {
    /// Adds a change of what is at `path`. Returns its number.
    fn add(&mut self, path: &str, change: Change<'_>) -> u64 {
        self.changes += 1;
        self.draft.push(path, change);
        self.changes
    }

    /// What the directory at `path` has.
    fn dir(&mut self, path: &str) -> io::Result<&mut BTreeMap<String, Kind>> {
        self.dirs.get_mut(path).ok_or_else(not_found)
    }

    /// Whether the directory at `path` has a file or a directory with this name.
    fn has(&self, path: &str, name: &str, kind: Kind) -> bool {
        self.dirs.get(path).and_then(|dir| dir.get(name)) == Some(&kind)
    }

    /// Whoever opens the file from now on gets this one, too.
    fn keep(&mut self, file: File<F>) -> Arc<File<F>> {
        if self.files.len() >= self.many_files {
            self.files.retain(|_, file| file.strong_count() > 0);
            self.many_files = 64.max(self.files.len() * 2);
        }
        let path = file.path.clone();
        let file = Arc::new(file);
        self.files.insert(path, Arc::downgrade(&file));
        file
    }
}

impl<F: Filesystem + Clone + 'static> Filesystem for ReplicatedFs<F> {
    type File = ReplicatedFile<F>;

    fn open(&self, name: &str) -> io::Result<ReplicatedFile<F>> {
        let mut state = self.shared.state()?;
        if !state.has(&self.path, name, Kind::File) {
            return Err(not_found());
        }
        let path = join(&self.path, name);
        if let Some(file) = state.files.get(&path).and_then(Weak::upgrade) {
            return Ok(self.file(file));
        }
        let local = self.local()?.open(name)?;
        let len = local.len()?;
        let file = state.keep(File {
            path,
            local: OnceLock::from(Arc::new(local)),
            content: Mutex::new(Content {
                len,
                ..Content::default()
            }),
        });
        Ok(self.file(file))
    }

    fn create_new(&self, name: &str) -> io::Result<ReplicatedFile<F>> {
        check_name(name)?;
        let mut state = self.shared.state()?;
        let dir = state.dir(&self.path)?;
        if dir.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        dir.insert(name.to_owned(), Kind::File);
        let path = join(&self.path, name);
        state.add(&path, Change::Create);
        let file = state.keep(File {
            path,
            local: OnceLock::new(),
            content: Mutex::default(),
        });
        state.next.created.push(Arc::clone(&file));
        Ok(self.file(file))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut state = self.shared.state()?;
        if !state.has(&self.path, name, Kind::File) {
            return Err(not_found());
        }
        state.dir(&self.path)?.remove(name);
        let path = join(&self.path, name);
        if let Some(file) = state.files.remove(&path).and_then(|file| file.upgrade()) {
            lock(&file.content).is_removed = true;
        }
        state.add(&path, Change::Remove);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        self.names(Kind::File)
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        Ok(self.shared.state()?.has(&self.path, name, Kind::File))
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.shared.sync()
    }

    fn subdir(&self, name: &str) -> io::Result<ReplicatedFs<F>> {
        check_name(name)?;
        let path = join(&self.path, name);
        let mut state = self.shared.state()?;
        let dir = state.dir(&self.path)?;
        match dir.get(name) {
            Some(Kind::Dir) => {}
            Some(Kind::File) => return Err(io::ErrorKind::AlreadyExists.into()),
            None => {
                dir.insert(name.to_owned(), Kind::Dir);
                state.dirs.insert(path.clone(), BTreeMap::new());
                state.add(&path, Change::MakeDir);
            }
        }
        Ok(ReplicatedFs {
            shared: Arc::clone(&self.shared),
            path,
            local: OnceLock::new(),
            must_be_whole: self.must_be_whole,
        })
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        check_name(name)?;
        Ok(self.shared.state()?.has(&self.path, name, Kind::Dir))
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        self.names(Kind::Dir)
    }

    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        check_name(name)?;
        let path = join(&self.path, name);
        let mut state = self.shared.state()?;
        if !state.has(&self.path, name, Kind::Dir) {
            return Err(not_found());
        }
        if !state.dir(&path)?.is_empty() {
            return Err(io::Error::other("the subdirectory is not empty"));
        }
        state.dirs.remove(&path);
        state.dir(&self.path)?.remove(name);
        state.add(&path, Change::RemoveDir);
        Ok(())
    }

    fn must_be_whole(&self) -> bool {
        self.must_be_whole
    }

    fn found_damage(&self, what: &str) {
        if self.must_be_whole {
            self.shared.found_damage(what);
        }
    }

    fn bytes_written(&self) -> u64 {
        // This also has what the node writes for the cluster.
        self.shared.root.bytes_written()
    }

    fn location(&self) -> String {
        join(&self.shared.root.location(), &self.path)
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        self.shared.disk_space(self.shared.root.disk_space())
    }

    fn await_space(&self, free: u64) {
        // The node has to delete the files first.
        if self.shared.sync().is_ok() {
            self.shared.root.await_space(free);
        }
    }
}

pub(super) fn check_name(name: &str) -> io::Result<()> {
    if !is_plain_component(name) {
        let reason = "a name must be a single path component";
        return Err(io::Error::new(io::ErrorKind::InvalidInput, reason));
    }
    check_length(name)
}

impl<F: Filesystem + Clone> ReplicatedFs<F> {
    fn file(&self, file: Arc<File<F>>) -> ReplicatedFile<F> {
        ReplicatedFile {
            shared: Arc::clone(&self.shared),
            file,
            must_be_whole: self.must_be_whole,
        }
    }

    fn names(&self, kind: Kind) -> io::Result<Vec<String>> {
        let mut state = self.shared.state()?;
        let names = state.dir(&self.path)?.iter();
        let names = names.filter(|(_, other)| **other == kind);
        Ok(names.map(|(name, _)| name.clone()).collect())
    }
}

/// A file of a [`ReplicatedFs`].
pub struct ReplicatedFile<F: Filesystem> {
    shared: Arc<Shared<F>>,
    file: Arc<File<F>>,
    must_be_whole: bool,
}

impl<F: Filesystem> RandomAccessFile for ReplicatedFile<F> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.shared.check_open()?;
        // Before the file is read. A change that is made after this is there twice then, and that is no harm.
        let (len, changes) = {
            let content = lock(&self.file.content);
            (content.len, Arc::clone(&content.changes))
        };
        let rest = usize::try_from(len.saturating_sub(offset)).unwrap_or(usize::MAX);
        let len = rest.min(buf.len());
        let buf = &mut buf[..len];
        let mut filled = 0;
        if let Some(local) = self.file.local.get() {
            while filled < len {
                match local.read_at(&mut buf[filled..], offset + filled as u64) {
                    Ok(0) => break,
                    Ok(more) => filled += more,
                    Err(error) => {
                        if self.must_be_whole && is_unreadable(&error) {
                            let path = join(&self.shared.root.location(), &self.file.path);
                            let what = format!("the disk cannot read {path}: {error}");
                            self.shared.found_damage(&what);
                        }
                        return Err(error);
                    }
                }
            }
        }
        buf[filled..].fill(0);
        for (_, change) in changes.iter() {
            change.make(buf, offset);
        }
        Ok(len)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let mut at = offset;
        for piece in buf.chunks(ENTRY_BYTES) {
            self.shared.change(&self.file, Change::Write(at, piece))?;
            at = at.saturating_add(piece.len() as u64);
        }
        Ok(())
    }

    fn sync_data(&self) -> io::Result<()> {
        self.shared.sync()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.shared.sync()
    }

    fn len(&self) -> io::Result<u64> {
        self.shared.check_open()?;
        Ok(lock(&self.file.content).len)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        if self.len()? == len {
            return Ok(());
        }
        self.shared.change(&self.file, Change::SetLen(len))
    }

    /// Each node reserves the space when it applies the change. If one of them has none, that is no error here. So a write can still
    /// find a disk full.
    fn preallocate(&self, len: u64) -> io::Result<Reservation> {
        let missing = len.saturating_sub(self.len()?);
        if self.disk_space().is_some_and(|disk| disk.free < missing) {
            return Err(no_space());
        }
        if missing > 0 {
            self.shared.change(&self.file, Change::Reserve(len))?;
        }
        Ok(Reservation::Unsure)
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        self.shared.disk_space(match self.file.local.get() {
            Some(local) => local.disk_space(),
            None => self.shared.root.disk_space(),
        })
    }

    fn forget_cached(&self) {
        if let Some(local) = self.file.local.get() {
            local.forget_cached();
        }
    }

    #[cfg(unix)]
    fn splice_fd(&self) -> Option<std::os::fd::BorrowedFd<'_>> {
        let is_all_there = lock(&self.file.content).changes.is_empty();
        let local = self.file.local.get().filter(|_| is_all_there)?;
        self.shared.check_open().ok()?;
        local.splice_fd()
    }
}

impl Pending {
    /// Makes the change in `buf`, which has the bytes of the file from `offset` on.
    fn make(&self, buf: &mut [u8], offset: u64) {
        let end = offset + buf.len() as u64;
        // Where a byte of the file is in `buf`. None is beyond its end.
        let place = |at: u64| usize::try_from(at.clamp(offset, end) - offset).unwrap_or(buf.len());
        match self {
            Pending::Write(at, bytes) => {
                let (from, to) = (place(*at), place(at + bytes.len() as u64));
                if from < to {
                    let skipped = usize::try_from(offset.saturating_sub(*at)).unwrap_or(0);
                    buf[from..to].copy_from_slice(&bytes[skipped..][..to - from]);
                }
            }
            Pending::SetLen(len) => {
                let from = place(*len);
                buf[from..].fill(0);
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
