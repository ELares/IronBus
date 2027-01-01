// SPDX-License-Identifier: MIT OR Apache-2.0
//! The data-directory seam for IronBus storage.
//!
//! A queue's on-disk state is one directory of self-describing segment files. Storage
//! manages that directory through the [`Filesystem`] seam rather than calling the OS
//! directly, so the deterministic simulation can substitute an in-memory directory it
//! fully controls, including directory-entry durability across a simulated power loss
//! (a created-but-not-dir-synced segment vanishes; a not-yet-durable removal is undone).

use crate::io::{DiskSpace, EphemeralFile, InMemoryFile, RandomAccessFile, SharedMemory};
use crate::sim::SplitMix64;
use crate::written::WrittenBytes;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

#[cfg(unix)]
use crate::io::{sync_dir, StdFile};
// The O_DIRECT direct-write backend is unix-only (`DirectFile` uses `RawFd`/`O_DIRECT`). On
// non-unix (Windows is a v1 non-goal for `StdFs`) the filesystem hands out the buffered `StdFile`
// directly — exactly today's path — so the whole io-mode surface is a no-op there.
#[cfg(unix)]
use crate::io::{DirectFile, MaybeDirectFile};
#[cfg(unix)]
use crate::substrate::ResolvedIoMode;
#[cfg(unix)]
use std::time::{Duration, Instant};

/// Whether a file with a secret is safe from other users, judging by the bits of its `mode` and by its `owner`: only the owner has
/// access to it. If that is root, a group may read it, too. This is how a computer gives a secret to a service that has a user of its
/// own, and so does Kubernetes.
#[must_use]
pub fn is_private(mode: u32, owner: u32) -> bool {
    let allowed = if owner == 0 { 0o040 } else { 0 };
    mode & 0o077 & !allowed == 0
}

/// A flat directory of named files: the seam through which the storage engine
/// creates, opens, lists, and removes the segment files of one data directory.
///
/// Names are single path components (a segment file name), never nested paths:
/// IronBus lays one logical topic out as one flat directory of files. Every method
/// takes `&self` so the directory can be shared; the one-writer-per-file rule is
/// enforced by the layers above, exactly as for [`RandomAccessFile`].
pub trait Filesystem: Send + Sync {
    /// The file handle this filesystem hands out.
    type File: RandomAccessFile + 'static;

    /// Opens an existing file for reading and writing.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::NotFound`] if the file does not exist, or an IO error.
    fn open(&self, name: &str) -> io::Result<Self::File>;

    /// Creates a new file for reading and writing, failing with
    /// [`io::ErrorKind::AlreadyExists`] if a file of that name already exists. This is
    /// the safe primitive for creating a durable segment: it can never clobber one.
    ///
    /// # Errors
    /// Returns `AlreadyExists` if the name is taken, or an IO error.
    fn create_new(&self, name: &str) -> io::Result<Self::File>;

    /// Removes a file by name.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::NotFound`] if the file does not exist, or an IO error.
    fn remove(&self, name: &str) -> io::Result<()>;

    /// Lists the names of the regular files in the directory, in sorted order.
    ///
    /// Only regular files are reported (not subdirectories), and every returned name
    /// can be passed to [`Filesystem::open`]. The order is deterministic across
    /// backends so recovery never depends on raw directory order.
    ///
    /// # Errors
    /// Propagates the underlying IO error.
    fn list(&self) -> io::Result<Vec<String>>;

    /// Reports whether a regular file of this name exists (consistent with
    /// [`Filesystem::list`], which reports only regular files).
    ///
    /// # Errors
    /// Propagates the underlying IO error.
    fn exists(&self, name: &str) -> io::Result<bool>;

    /// Fsyncs the directory so a create or remove is crash-durable. Per the
    /// segment-create ordering, call this AFTER the new file's own `sync_all`, so the
    /// sequence is fsync-the-file, then full-fsync-the-parent-directory, then ack.
    ///
    /// # Errors
    /// Propagates the underlying IO error.
    fn sync_dir(&self) -> io::Result<()>;

    /// Returns a [`Filesystem`] of the SAME type rooted at the `name` subdirectory of this
    /// one, creating the subdirectory if it does not yet exist. This is how a secondary
    /// durable store (the dead-letter sink, #63) gets its own isolated, recoverable segment
    /// set under the data directory without escaping it: the returned filesystem's `list`,
    /// `open`, `create_new`, `remove`, and `sync_dir` operate only within the subdirectory.
    ///
    /// `name` must be a single, safe path component (no `/`, `.`, `..`, or NUL), exactly as
    /// the other methods require of a file name; an unsafe name is rejected with
    /// [`io::ErrorKind::InvalidInput`] so a subdirectory can never escape the root.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::InvalidInput`] for an unsafe `name`, or an IO error creating
    /// the subdirectory.
    fn subdir(&self, name: &str) -> io::Result<Self>
    where
        Self: Sized;

    /// Whether the `name` subdirectory already exists, WITHOUT creating it. The complement to
    /// [`Filesystem::subdir`] (which creates on demand): a caller probes here first to avoid
    /// materializing a subdirectory as a side effect (the DLQ sink is opened only when a prior run
    /// created it, #63).
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::InvalidInput`] for an unsafe `name`, or an IO error.
    fn subdir_exists(&self, name: &str) -> io::Result<bool>;

    /// The `name` subdirectory if it is there. This never creates it, also if somebody removes it at the same moment. The default
    /// can do that. A wrapper should delegate to its inner backend.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::InvalidInput`] for an unsafe `name`, or an IO error.
    fn existing_subdir(&self, name: &str) -> io::Result<Option<Self>>
    where
        Self: Sized,
    {
        if self.subdir_exists(name)? {
            self.subdir(name).map(Some)
        } else {
            Ok(None)
        }
    }

    /// Lists the names of the immediate SUBDIRECTORIES of this directory, in sorted order, WITHOUT
    /// creating any. This is the directory-level complement to [`Filesystem::list`] (which reports
    /// only regular files): it is what lets a multi-store layer enumerate its children, e.g. the
    /// `StreamSet` enumerating each `streams/<name>/` per-stream log at open (M2-I2), the same way
    /// segment recovery enumerates `seg-<id>.log` files. Each returned name is a single, safe path
    /// component that can be passed to [`Filesystem::subdir`]. The order is deterministic across
    /// backends so recovery never depends on raw directory order. A directory with no
    /// subdirectories yields an empty list, never an error.
    ///
    /// # Errors
    /// Propagates the underlying IO error.
    fn list_subdirs(&self) -> io::Result<Vec<String>>;

    /// Removes the `name` subdirectory, which must be empty. The default says that this is not possible. A wrapper
    /// should delegate to its inner backend.
    ///
    /// # Errors
    /// Returns [`io::ErrorKind::InvalidInput`] for an unsafe `name`, or an IO error, also if there is anything in
    /// the subdirectory.
    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        let _ = name;
        Err(io::ErrorKind::Unsupported.into())
    }

    /// Whether this backend's sync operations are REAL durability barriers — an actual device
    /// flush (or a faithful model of one, like [`InMemoryFs`]'s durable-image commit) with a
    /// per-call cost worth amortizing across a batch. `false` only for a backend whose syncs are
    /// NO-OPS by construction ([`EphemeralFs`], #492: there is no durable image at all), so a
    /// group-commit scheduler (the append actor's bounded gather, #454/#1026) knows there is
    /// nothing to amortize and must not delay acks to batch them. Defaults to `true` — the
    /// conservative answer for an unknown backend (assume its syncs cost something). A WRAPPER
    /// filesystem should delegate to its inner backend so the answer reflects where the bytes
    /// actually land.
    fn sync_is_real_barrier(&self) -> bool {
        true
    }

    /// Whether all files are gone when the process ends, as in [`EphemeralFs`]. Then nothing has to be written that only the
    /// next start would read.
    fn is_ephemeral(&self) -> bool {
        !self.sync_is_real_barrier()
    }

    /// How many bytes were written to the disk through this directory, its clones, and all directories that come from them
    /// ([`WrittenBytes`]). This is the number since the first of them was opened, so whoever wants to know what a certain time has
    /// added asks twice. The default is 0, for files that are not on a disk. A wrapper should delegate to its inner backend.
    fn bytes_written(&self) -> u64 {
        0
    }

    /// Whether nobody may go on without what is damaged in these files, because another node of a cluster has the same ones, and
    /// can take over with them. Then, whatever opens them refuses all damage that it finds, before it changes anything.
    ///
    /// Otherwise, and that is the default, the broker does without some things. For example, a log gives up the damaged records of
    /// its newest segment. A wrapper should delegate to its inner backend.
    fn must_be_whole(&self) -> bool {
        false
    }

    /// Tells that something in these files turned out to be damaged after they had been opened. If they
    /// [must be whole](Self::must_be_whole), nobody can use them from then on, because another node goes on with its own ones.
    /// Otherwise, this does nothing, and that is the default. A wrapper should delegate to its inner backend.
    ///
    /// `what` is for a person reading a log line.
    fn found_damage(&self, what: &str) {
        let _ = what;
    }

    /// Where this directory is, for a person reading a log line. A wrapper should delegate to its
    /// inner backend.
    fn location(&self) -> String {
        String::from("memory")
    }

    /// The space of the disk that this directory is on. `None`, the default, if that is not known. A wrapper
    /// should delegate to its inner backend.
    fn disk_space(&self) -> Option<DiskSpace> {
        None
    }

    /// Waits until `free` bytes of the disk are free after files were deleted, but only for a moment. Not every file
    /// system gives their space back at once, and some have to be asked. The default does nothing. A wrapper should
    /// delegate to its inner backend.
    fn await_space(&self, free: u64) {
        let _ = free;
    }
}

/// Validates that `name` is a single, safe path component (no separator, no `.`/`..`, no NUL),
/// so a subdirectory or file name can never escape the data directory. Shared by the `StdFs`
/// path resolution and the subdirectory check.
pub(crate) fn is_plain_component(name: &str) -> bool {
    !name.is_empty() && name != "." && name != ".." && !name.contains('/') && !name.contains('\0')
}

/// The error of [`Filesystem::remove_subdir`] of the stores in memory if there is something in it.
fn not_empty() -> io::Error {
    io::Error::other("the subdirectory is not empty")
}

#[derive(Debug, Default)]
struct DirState {
    /// The current directory entries.
    live: BTreeMap<String, Arc<InMemoryFile>>,
    /// The entries as of the last `sync_dir` of their directory: the only entries that survive a
    /// power loss. An entry created but not dir-synced vanishes; a removal not dir-synced is
    /// undone.
    durable: BTreeMap<String, Arc<InMemoryFile>>,
    /// The directories that are there, without the root.
    live_dirs: BTreeSet<String>,
    /// Those that are there after a power loss. One that was created is, because [`Filesystem::subdir`] also syncs the directory that it
    /// is in. One that was removed comes back with all that was durable in it, unless that directory was synced.
    durable_dirs: BTreeSet<String>,
}

/// An in-memory [`Filesystem`] for tests and the deterministic simulation.
///
/// It models directory-entry durability the way a real filesystem does: a created or
/// removed entry becomes durable only at the [`Filesystem::sync_dir`] of its own directory, and
/// [`InMemoryFs::simulate_power_loss`] reverts each directory to its last-synced entry
/// set and reverts every surviving file to its own last-synced content. With this the
/// simulation can prove recovery never resurrects a half-created segment and never
/// loses a durably created one.
#[derive(Clone, Debug, Default)]
pub struct InMemoryFs {
    /// Shared behind an `Arc`, so cloning a handle aliases the SAME disk. A test can keep a
    /// probe handle to drive [`InMemoryFs::simulate_power_loss`] or inspect the durable image
    /// after the fs has been moved into an engine or wrapped in a fault layer.
    state: Arc<Mutex<DirState>>,
    /// The key prefix this handle operates under, so a [`InMemoryFs::subdir`] view shares the
    /// SAME backing store (hence the same power-loss and durability model) while seeing only the
    /// keys under its prefix. The root handle has an empty prefix, that of a subdirectory is `"<name>/"`.
    prefix: String,
    written: WrittenBytes,
}

impl InMemoryFs {
    /// Creates an empty in-memory directory.
    #[must_use]
    pub fn new() -> InMemoryFs {
        InMemoryFs::default()
    }

    // See [`InMemoryFile`]: recovering a poisoned guard keeps the simulation process
    // alive, and the only mutations here are map and `Arc` operations that never leave
    // the state structurally torn.
    fn lock(&self) -> MutexGuard<'_, DirState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Discards every change to a directory since its last `sync_dir` and reverts each
    /// surviving file to its last-synced content, modelling a power loss. This is a
    /// disk-wide event: it reverts EVERY key in the store, including those under a
    /// [`InMemoryFs::subdir`] prefix, since they share one backing image.
    pub fn simulate_power_loss(&self) {
        self.simulate_power_loss_with(0);
    }

    /// Like [`InMemoryFs::simulate_power_loss`], but the disk has already written some of the changes that were not synced, unless
    /// `written` is 0. Its bits say which changes to the directories: files that were created, removed or replaced, the lowest one
    /// for the first path in alphabetical order. For the contents of the files, it is where a random generator begins
    /// ([`InMemoryFile::simulate_power_loss_with`]).
    pub fn simulate_power_loss_with(&self, written: u64) {
        let mut random = (written != 0).then(|| SplitMix64::new(written));
        let mut g = self.lock();
        g.write_some(written);
        g.revert();
        for f in g.live.values() {
            match &mut random {
                Some(random) => f.simulate_power_loss_with(random),
                None => f.simulate_power_loss(),
            }
        }
    }

    /// Models a power loss with page-cache reorder/drop of the unsynced tail (#164, #55).
    ///
    /// Like [`simulate_power_loss`](InMemoryFs::simulate_power_loss), the directory reverts to its
    /// last `sync_dir` image and every surviving file reverts its unsynced bytes. The difference is
    /// the ACTIVE segment named `active_name`: instead of the all-or-nothing revert, its unsynced
    /// tail is reordered/dropped to a seeded strict prefix (only fsync'd bytes are guaranteed
    /// durable), via [`InMemoryFile::simulate_power_loss_reorder`]. Every other surviving file does
    /// the plain revert (the sealed predecessors carry only fsync'd bytes anyway). Deterministic in
    /// `seed`. Returns the number of unsynced tail bytes the cut KEPT on the active segment (0 if it
    /// did not survive the directory revert), so a caller can assert the byte state crossed the
    /// modelled boundary.
    ///
    /// [`simulate_power_loss`]: InMemoryFs::simulate_power_loss
    /// [`InMemoryFile::simulate_power_loss_reorder`]: crate::io::InMemoryFile::simulate_power_loss_reorder
    #[must_use]
    pub fn simulate_power_loss_reorder(&self, active_name: &str, seed: u64) -> u64 {
        let mut g = self.lock();
        g.revert();
        let active_key = format!("{}{}", self.prefix, active_name);
        let mut kept = 0u64;
        for (key, f) in &g.live {
            if *key == active_key {
                kept = f.simulate_power_loss_reorder(seed);
            } else {
                f.simulate_power_loss();
            }
        }
        kept
    }

    /// Maps a caller-visible name to its backing-store key by prepending this handle's prefix.
    fn key(&self, name: &str) -> String {
        format!("{}{}", self.prefix, name)
    }
}

/// Whether `path` is right in the directory with the prefix `dir`, and not in one below it.
fn is_right_in(path: &str, dir: &str) -> bool {
    path.strip_prefix(dir)
        .is_some_and(|name| !name.contains('/'))
}

impl DirState {
    /// Makes the entries of the directory with the prefix `dir` durable, and no others, as on a real disk. What is in a
    /// subdirectory needs a sync of its own. But if that was removed, its files are gone, too.
    fn sync(&mut self, dir: &str) {
        self.durable.retain(|path, _| !is_right_in(path, dir));
        let entries = self.live.iter().filter(|(path, _)| is_right_in(path, dir));
        self.durable
            .extend(entries.map(|(path, file)| (path.clone(), Arc::clone(file))));
        for removed in self.removed_dirs() {
            if is_right_in(&removed, dir) {
                self.forget_dir(&removed);
            }
        }
    }

    /// Nobody can use a directory that was removed.
    fn check_dir(&self, prefix: &str) -> io::Result<()> {
        let is_there = prefix
            .strip_suffix('/')
            .map_or(true, |dir| self.live_dirs.contains(dir));
        is_there
            .then_some(())
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    /// The directories that were removed, and that come back after a power loss.
    fn removed_dirs(&self) -> Vec<String> {
        let removed = self.durable_dirs.difference(&self.live_dirs);
        removed.cloned().collect()
    }

    /// The directory does not come back after a power loss, with all that is in it.
    fn forget_dir(&mut self, dir: &str) {
        let prefix = format!("{dir}/");
        self.durable.retain(|path, _| !path.starts_with(&prefix));
        self.durable_dirs
            .retain(|path| path != dir && !path.starts_with(&prefix));
    }

    /// Makes the changes durable for which a bit is set in `written`. Those of files come first, then the directories that were removed.
    fn write_some(&mut self, mut written: u64) {
        let paths: BTreeSet<_> = self.live.keys().chain(self.durable.keys()).collect();
        let mut is_written = |path: &&String| {
            let is_same = match (self.live.get(*path), self.durable.get(*path)) {
                (Some(live), Some(durable)) => Arc::ptr_eq(live, durable),
                _ => false,
            };
            if is_same {
                return false;
            }
            let is_written = written & 1 == 1;
            written >>= 1;
            is_written
        };
        let paths = paths.into_iter().filter(|path| is_written(path));
        for path in paths.cloned().collect::<Vec<_>>() {
            match self.live.get(&path) {
                Some(file) => self.durable.insert(path, Arc::clone(file)),
                None => self.durable.remove(&path),
            };
        }
        for removed in self.removed_dirs() {
            if written & 1 == 1 {
                self.forget_dir(&removed);
            }
            written >>= 1;
        }
    }

    /// Goes back to what is durable.
    fn revert(&mut self) {
        self.live.clone_from(&self.durable);
        self.live_dirs.clone_from(&self.durable_dirs);
    }
}

/// Refuses a name that is too long for a real disk.
pub(crate) fn check_length(name: &str) -> io::Result<()> {
    if name.len() > 255 {
        let reason = "file name too long";
        return Err(io::Error::new(io::ErrorKind::InvalidInput, reason));
    }
    Ok(())
}

impl Filesystem for InMemoryFs {
    type File = Arc<InMemoryFile>;

    fn open(&self, name: &str) -> io::Result<Self::File> {
        self.lock()
            .live
            .get(&self.key(name))
            .map(Arc::clone)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such file"))
    }

    fn create_new(&self, name: &str) -> io::Result<Self::File> {
        check_length(name)?;
        let key = self.key(name);
        let mut g = self.lock();
        g.check_dir(&self.prefix)?;
        if g.live.contains_key(&key) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "file already exists",
            ));
        }
        let file = Arc::new(InMemoryFile::new().counted_by(&self.written));
        g.live.insert(key, Arc::clone(&file));
        Ok(file)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        if self.lock().live.remove(&self.key(name)).is_some() {
            Ok(())
        } else {
            Err(io::Error::new(io::ErrorKind::NotFound, "no such file"))
        }
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let g = self.lock();
        g.check_dir(&self.prefix)?;
        // Only the entries under this handle's prefix, with the prefix stripped, and never an
        // entry that lies in a deeper subdirectory (one whose remainder still contains a `/`),
        // so a subdir view never reports its own children's children as flat files.
        Ok(g.live
            .keys()
            .filter_map(|k| k.strip_prefix(&self.prefix))
            .filter(|rest| !rest.is_empty() && !rest.contains('/'))
            .map(ToOwned::to_owned)
            .collect())
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        Ok(self.lock().live.contains_key(&self.key(name)))
    }

    fn sync_dir(&self) -> io::Result<()> {
        let mut g = self.lock();
        g.check_dir(&self.prefix)?;
        g.sync(&self.prefix);
        Ok(())
    }

    fn subdir(&self, name: &str) -> io::Result<InMemoryFs> {
        if !is_plain_component(name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "subdirectory name must be a single path component",
            ));
        }
        check_length(name)?;
        let dir = self.key(name);
        let mut g = self.lock();
        g.check_dir(&self.prefix)?;
        if g.live_dirs.insert(dir.clone()) {
            // Like `StdFs`, which syncs this directory if it has to create the other one. So if there was one before that was removed,
            // its files do not come back.
            g.forget_dir(&dir);
            g.durable_dirs.insert(dir.clone());
        }
        drop(g);
        Ok(InMemoryFs {
            prefix: format!("{dir}/"),
            ..self.clone()
        })
    }

    fn bytes_written(&self) -> u64 {
        self.written.get()
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        if !is_plain_component(name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "subdirectory name must be a single path component",
            ));
        }
        Ok(self.lock().live_dirs.contains(&self.key(name)))
    }

    fn existing_subdir(&self, name: &str) -> io::Result<Option<InMemoryFs>> {
        let is_there = self.subdir_exists(name)?;
        Ok(is_there.then(|| InMemoryFs {
            prefix: format!("{}/", self.key(name)),
            ..self.clone()
        }))
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        let g = self.lock();
        g.check_dir(&self.prefix)?;
        let here = g.live_dirs.iter().filter_map(|dir| {
            let name = dir.strip_prefix(&self.prefix)?;
            (!name.contains('/')).then(|| name.to_owned())
        });
        Ok(here.collect())
    }

    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        if !is_plain_component(name) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let dir = self.key(name);
        let prefix = format!("{dir}/");
        let mut g = self.lock();
        let mut paths = g.live.keys().chain(&g.live_dirs);
        if paths.any(|path| path.starts_with(&prefix)) {
            return Err(not_empty());
        }
        if g.live_dirs.remove(&dir) {
            Ok(())
        } else {
            Err(io::ErrorKind::NotFound.into())
        }
    }
}

/// An EPHEMERAL in-memory [`Filesystem`] for the real `--storage memory` broker (#492).
///
/// It is the directory-level companion to [`EphemeralFile`]: a flat namespace of named ephemeral
/// files with NO `durable` directory shadow and a no-op `sync_dir`. [`InMemoryFs`] keeps a second
/// `durable` `BTreeMap` (and each file keeps its own `durable` byte image) ONLY so the deterministic
/// crash-recovery simulation can revert created/removed entries and unsynced bytes at a modelled
/// power loss. The real `--storage memory` path models no power loss — it is ephemeral, a crash
/// loses everything — so that second map is pure overhead, the directory half of the ~2x RSS blowup
/// (#492). This backend drops it, so directory state is ~1x and `sync_dir` is O(1).
///
/// It is deliberately MISSING `simulate_power_loss` / `simulate_power_loss_reorder`: the crash
/// simulation must keep using [`InMemoryFs`], which still carries the durable images those models
/// revert to. Like [`InMemoryFs`], a clone aliases the SAME backing store (an `Arc`) and a
/// [`subdir`](Filesystem::subdir) is a key-prefix view over it (the DLQ sink lives there), so the
/// engine's subdirectory and multi-handle behavior is unchanged.
///
/// [`EphemeralFile`]: crate::io::EphemeralFile
#[derive(Clone, Debug, Default)]
pub struct EphemeralFs {
    /// The single live directory image, shared behind an `Arc` so a clone aliases the same store.
    /// There is no `durable` companion map: an ephemeral directory has no power loss to model.
    files: Arc<Mutex<BTreeMap<String, Arc<EphemeralFile>>>>,
    /// The key prefix this handle operates under, so a [`subdir`](Filesystem::subdir) view shares
    /// the SAME backing store while seeing only the keys under its prefix. The root handle's prefix
    /// is empty; the flat store models a subdirectory as a `"<name>/"` key prefix, exactly as
    /// [`InMemoryFs`] does.
    prefix: String,
    /// The memory that all files share. Without this, they can take as much as there is.
    memory: Option<Arc<SharedMemory>>,
}

impl EphemeralFs {
    /// Creates an empty ephemeral in-memory directory.
    #[must_use]
    pub fn new() -> EphemeralFs {
        EphemeralFs::default()
    }

    /// Creates an empty one that is like a disk with `bytes` bytes: all files together, also those in subdirectories,
    /// cannot have more. A file that is removed gives its space back as soon as nobody has it open any more.
    #[must_use]
    pub fn with_size(bytes: u64) -> EphemeralFs {
        EphemeralFs {
            memory: Some(Arc::new(SharedMemory::new(bytes))),
            ..EphemeralFs::default()
        }
    }

    // As in [`InMemoryFs::lock`]: recovering a poisoned guard keeps the broker process alive, and
    // the only mutations are map and `Arc` operations that never leave the state structurally torn.
    fn lock(&self) -> MutexGuard<'_, BTreeMap<String, Arc<EphemeralFile>>> {
        self.files.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Maps a caller-visible name to its backing-store key by prepending this handle's prefix.
    fn key(&self, name: &str) -> String {
        format!("{}{}", self.prefix, name)
    }
}

impl Filesystem for EphemeralFs {
    type File = Arc<EphemeralFile>;

    fn open(&self, name: &str) -> io::Result<Self::File> {
        self.lock()
            .get(&self.key(name))
            .map(Arc::clone)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such file"))
    }

    fn create_new(&self, name: &str) -> io::Result<Self::File> {
        let key = self.key(name);
        let mut g = self.lock();
        if g.contains_key(&key) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "file already exists",
            ));
        }
        let file = Arc::new(EphemeralFile::sharing(self.memory.clone()));
        g.insert(key, Arc::clone(&file));
        Ok(file)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        if self.lock().remove(&self.key(name)).is_some() {
            Ok(())
        } else {
            Err(io::Error::new(io::ErrorKind::NotFound, "no such file"))
        }
    }

    fn list(&self) -> io::Result<Vec<String>> {
        // Only the entries directly under this handle's prefix (not a deeper subdirectory's), with
        // the prefix stripped — exactly the InMemoryFs flat-listing rule.
        Ok(self
            .lock()
            .keys()
            .filter_map(|k| k.strip_prefix(&self.prefix))
            .filter(|rest| !rest.is_empty() && !rest.contains('/'))
            .map(ToOwned::to_owned)
            .collect())
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        Ok(self.lock().contains_key(&self.key(name)))
    }

    // No durable directory image to advance and no device to flush: directory durability is not a
    // concept for an ephemeral store, so this is a faithful O(1) no-op (cf. InMemoryFs::sync_dir,
    // which clones the whole live map into a durable shadow purely for the power-loss simulation).
    fn sync_dir(&self) -> io::Result<()> {
        Ok(())
    }

    fn subdir(&self, name: &str) -> io::Result<EphemeralFs> {
        if !is_plain_component(name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "subdirectory name must be a single path component",
            ));
        }
        // A subdirectory is a deeper key prefix over the SAME shared store, so the subdir's files
        // share the parent's image (the DLQ sink, #63). The flat store materializes a directory
        // lazily as its files appear, so nothing is created here.
        Ok(EphemeralFs {
            files: Arc::clone(&self.files),
            prefix: format!("{}{name}/", self.prefix),
            memory: self.memory.clone(),
        })
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        if !is_plain_component(name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "subdirectory name must be a single path component",
            ));
        }
        // The flat store has no standalone directory entries: a subdirectory "exists" iff at least
        // one key under its `<prefix><name>/` namespace is present.
        let dir_prefix = format!("{}{name}/", self.prefix);
        Ok(self.lock().keys().any(|k| k.starts_with(&dir_prefix)))
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        // Same flat-store rule as `InMemoryFs::list_subdirs`: the immediate subdirectories are the
        // first path components of the keys under this handle's prefix whose remainder still holds a
        // `/`, deduped and sorted.
        let g = self.lock();
        let mut dirs = BTreeSet::new();
        for k in g.keys() {
            if let Some(rest) = k.strip_prefix(&self.prefix) {
                if let Some((head, _)) = rest.split_once('/') {
                    if !head.is_empty() {
                        dirs.insert(head.to_owned());
                    }
                }
            }
        }
        Ok(dirs.into_iter().collect())
    }

    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        // It has no entries for directories, so there is nothing to remove.
        let has_files = self.subdir_exists(name)?;
        if has_files {
            return Err(not_empty());
        }
        Ok(())
    }

    // The whole point of the ephemeral backend (#492): its file and directory syncs are no-ops by
    // construction (no durable image, nothing to flush), so there is NO per-sync cost for a
    // group-commit gather to amortize — a scheduler that delayed acks to batch these syncs would
    // pay latency for nothing (#1026).
    fn sync_is_real_barrier(&self) -> bool {
        false
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        self.memory.as_ref().map(|memory| memory.space())
    }
}

/// A production [`Filesystem`] rooted at a real data directory, using positioned IO
/// for each file (Unix targets; Windows is a v1 non-goal, see [`StdFile`]).
#[cfg(unix)]
#[derive(Clone, Debug)]
pub struct StdFs {
    root: std::path::PathBuf,
    /// The durable-write io-mode every file this fs hands out uses (COLD: fixed for the fs's life,
    /// and inherited by [`StdFs::subdir`] so a DLQ / stream subtree writes the same way). Defaults
    /// to [`ResolvedIoMode::Buffered`] via [`StdFs::new`], so every existing caller is unchanged.
    io_mode: ResolvedIoMode,
    /// See [`StdFs::read_only`].
    is_read_only: bool,
    written: WrittenBytes,
}

#[cfg(unix)]
impl StdFs {
    /// Roots a BUFFERED filesystem at `root` (the default io-mode). The directory itself must
    /// already exist. Byte-and-behavior identical to today — every file it hands out is a plain
    /// buffered [`StdFile`].
    #[must_use]
    pub fn new(root: std::path::PathBuf) -> StdFs {
        StdFs::with_io_mode(root, ResolvedIoMode::Buffered)
    }

    /// Roots a filesystem at `root` that only reads, and refuses everything that would change something. So it also works on a
    /// disk that is mounted read-only, such as a snapshot, and for a user who may not write there.
    #[must_use]
    pub fn read_only(root: std::path::PathBuf) -> StdFs {
        StdFs {
            is_read_only: true,
            ..StdFs::new(root)
        }
    }

    /// Roots a filesystem at `root` with an explicit resolved durable-write io-mode. In
    /// [`ResolvedIoMode::Direct`] every file it hands out is a [`DirectFile`] (`O_DIRECT` writes over
    /// pre-formatted written extents, barrier KEPT); in [`ResolvedIoMode::Buffered`] it is exactly
    /// [`StdFs::new`]. The mode is COLD (open fds carry it; a change needs a restart). Production
    /// only reaches `Direct` where `substrate::resolve_for_dir` confirmed it is supported.
    #[must_use]
    pub fn with_io_mode(root: std::path::PathBuf, io_mode: ResolvedIoMode) -> StdFs {
        StdFs {
            root,
            io_mode,
            is_read_only: false,
            written: WrittenBytes::default(),
        }
    }

    /// The io-mode this filesystem writes with.
    #[must_use]
    pub fn io_mode(&self) -> ResolvedIoMode {
        self.io_mode
    }

    /// Resolves `name` to a path inside the data directory, rejecting anything that is
    /// not a single, safe path component so a segment name can never escape the root.
    fn resolve(&self, name: &str) -> io::Result<std::path::PathBuf> {
        // A backslash is a legal byte in a Unix filename, so it is NOT rejected here:
        // rejecting it would make `list` (which does not filter it) return names this
        // `resolve` then refuses, an asymmetry the recovery walk would trip over. The
        // checks below are exactly what keeps a name from escaping the data directory.
        if !is_plain_component(name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "file name must be a single path component",
            ));
        }
        Ok(self.root.join(name))
    }

    fn counted(&self, file: StdFile) -> MaybeDirectFile {
        MaybeDirectFile::Buffered(file.counted_by(&self.written))
    }

    fn counted_direct(&self, file: DirectFile) -> MaybeDirectFile {
        MaybeDirectFile::Direct(file.counted_by(&self.written))
    }

    /// The same, for something that is about to change.
    fn resolve_to_change(&self, name: &str) -> io::Result<std::path::PathBuf> {
        if self.is_read_only {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "the directory is only open for reading",
            ));
        }
        self.resolve(name)
    }
}

/// Creates the directory at `path`, unless it is there. With `sync_parent`, its entry becomes durable. Otherwise, a power loss could take it
/// away with all that is in it by then, because not every file system writes this entry when a file in the directory is synced.
#[cfg(unix)]
fn create_durable_dir(
    path: &std::path::Path,
    sync_parent: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    match std::fs::create_dir(path) {
        Ok(()) => sync_parent(),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            // Whoever created it may have been killed before the sync, or that has failed. Then nobody has put anything in it.
            let is_empty = std::fs::read_dir(path)?.next().is_none();
            if is_empty {
                sync_parent()?;
            }
            Ok(())
        }
        Err(e) => Err(e),
    }
}

/// Whether an entry of a directory is of this kind. On some disks, this has to look for it, and somebody can have removed it since the
/// directory was read. It must not look then as if the whole directory were gone.
#[cfg(unix)]
fn is_still(entry: &std::fs::DirEntry, kind: fn(&std::fs::FileType) -> bool) -> io::Result<bool> {
    match entry.file_type() {
        Ok(found) => Ok(kind(&found)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

#[cfg(unix)]
impl Filesystem for StdFs {
    #[cfg(unix)]
    type File = MaybeDirectFile;
    // Non-unix: the buffered `StdFile` IS the file — no io-mode dispatch (direct mode is unix-only).
    #[cfg(not(unix))]
    type File = StdFile;

    #[cfg(unix)]
    fn open(&self, name: &str) -> io::Result<MaybeDirectFile> {
        let path = self.resolve(name)?;
        if self.is_read_only {
            return Ok(MaybeDirectFile::Buffered(StdFile::open_to_read(&path)?));
        }
        match self.io_mode {
            ResolvedIoMode::Buffered => Ok(self.counted(StdFile::open(&path)?)),
            ResolvedIoMode::Direct => Ok(self.counted_direct(DirectFile::open(&path)?)),
        }
    }
    #[cfg(not(unix))]
    fn open(&self, name: &str) -> io::Result<StdFile> {
        StdFile::open(&self.resolve(name)?)
    }

    #[cfg(unix)]
    fn create_new(&self, name: &str) -> io::Result<MaybeDirectFile> {
        let path = self.resolve_to_change(name)?;
        match self.io_mode {
            ResolvedIoMode::Buffered => Ok(self.counted(StdFile::create_new(&path)?)),
            ResolvedIoMode::Direct => Ok(self.counted_direct(DirectFile::create_new(&path)?)),
        }
    }
    #[cfg(not(unix))]
    fn create_new(&self, name: &str) -> io::Result<StdFile> {
        StdFile::create_new(&self.resolve(name)?)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        std::fs::remove_file(self.resolve_to_change(name)?)
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.root)? {
            let entry = entry?;
            if !is_still(&entry, std::fs::FileType::is_file)? {
                continue;
            }
            // A non-UTF-8 entry cannot be an IronBus segment (segment names are ASCII),
            // so skip it rather than failing the whole listing on one foreign file.
            // Everything returned is therefore a regular file that `open` can resolve.
            if let Ok(name) = entry.file_name().into_string() {
                names.push(name);
            }
        }
        // Sorted, so `list` is deterministic across backends (an in-memory `BTreeMap`
        // is already sorted); recovery must not depend on raw `read_dir` order.
        names.sort();
        Ok(names)
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        // Match `list`: report true only for a regular file (not a directory or a
        // dangling symlink), so the two backends answer `exists` identically.
        match std::fs::symlink_metadata(self.resolve(name)?) {
            Ok(meta) => Ok(meta.is_file()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn sync_dir(&self) -> io::Result<()> {
        sync_dir(&self.root)
    }

    fn location(&self) -> String {
        self.root.display().to_string()
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        DiskSpace::of_directory(&self.root)
    }

    fn await_space(&self, free: u64) {
        let began = Instant::now();
        let is_free_within = |millis| loop {
            if self.disk_space().map_or(true, |space| space.free >= free) {
                return true;
            }
            if began.elapsed() >= Duration::from_millis(millis) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        // XFS only needs a moment.
        if is_free_within(5) {
            return;
        }
        // Btrfs gives the space back when it writes everything to the disk. That can take a while if other programs
        // have written much, so nobody waits for this thread. By itself, Btrfs does it every 30 seconds.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            let root = self.root.clone();
            let thread = std::thread::Builder::new().name("ironbus-await-space".to_string());
            let _ = thread.spawn(move || crate::io::sync_whole_disk(&root));
        }
        is_free_within(100);
    }

    fn subdir(&self, name: &str) -> io::Result<StdFs> {
        if self.is_read_only {
            let dir = self.existing_subdir(name)?;
            return dir.ok_or_else(|| io::ErrorKind::NotFound.into());
        }
        let path = self.resolve(name)?;
        // An existing one is fine (the DLQ sink is opened on demand, and a reopen must reuse it).
        create_durable_dir(&path, || sync_dir(&self.root))?;
        // The subtree inherits the parent's io-mode, so a DLQ / stream subdir writes durably the
        // same way the root does.
        Ok(StdFs {
            root: path,
            ..self.clone()
        })
    }

    fn bytes_written(&self) -> u64 {
        self.written.get()
    }

    fn existing_subdir(&self, name: &str) -> io::Result<Option<StdFs>> {
        let is_there = self.subdir_exists(name)?;
        let root = self.resolve(name)?;
        Ok(is_there.then(|| StdFs {
            root,
            ..self.clone()
        }))
    }

    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        std::fs::remove_dir(self.resolve_to_change(name)?)
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        match std::fs::symlink_metadata(self.resolve(name)?) {
            Ok(meta) => Ok(meta.is_dir()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.root)? {
            let entry = entry?;
            // Only real directories (the segment file `list` reports only files; this is its mirror
            // for directories). A symlink to a directory is NOT followed: `file_type` reports the
            // link itself, so a planted symlink cannot make enumeration escape the data dir.
            if !is_still(&entry, std::fs::FileType::is_dir)? {
                continue;
            }
            // A non-UTF-8 name cannot be an IronBus subdir (stream subdir names are ASCII hex), so
            // skip it rather than failing the whole listing on one foreign entry — exactly as `list`
            // does for files.
            if let Ok(name) = entry.file_name().into_string() {
                names.push(name);
            }
        }
        // Sorted, so `list_subdirs` is deterministic across backends; recovery must not depend on
        // raw `read_dir` order.
        names.sort();
        Ok(names)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::FaultFs;
    use crate::limited::LimitedFs;

    #[cfg(all(unix, not(miri)))]
    #[test]
    fn a_directory_is_durable_before_something_is_in_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("new");
        // Returns whether the parent was synced.
        let create = |error: Option<io::Error>| {
            let mut is_synced = false;
            let created = create_durable_dir(&path, || {
                assert!(path.is_dir());
                is_synced = true;
                error.map_or(Ok(()), Err)
            });
            created.map(|()| is_synced)
        };
        create(Some(io::Error::other("the disk failed"))).unwrap_err();
        // Nobody knows now whether its entry is durable. That is also so if a broker was killed right after it had created the directory.
        assert!(create(None).unwrap());
        assert!(create(None).unwrap());
        std::fs::write(path.join("file"), "").unwrap();
        assert!(!create(None).unwrap());
        std::fs::remove_dir_all(&path).unwrap();
        assert!(create(None).unwrap());
    }

    #[test]
    fn only_root_can_let_a_group_read_a_secret() {
        for (mode, for_user, for_root) in [
            (0o600, true, true),
            (0o400, true, true),
            (0o700, true, true),
            (0o640, false, true),
            (0o440, false, true),
            (0o620, false, false),
            (0o660, false, false),
            (0o650, false, false),
            (0o604, false, false),
            (0o644, false, false),
            (0o602, false, false),
            (0o601, false, false),
        ] {
            // What `stat` returns has the kind of the file, too.
            for mode in [mode, 0o100_000 | mode] {
                assert_eq!(is_private(mode, 1000), for_user, "{mode:o}");
                assert_eq!(is_private(mode, 0), for_root, "{mode:o}");
            }
        }
    }

    fn write_all(f: &Arc<InMemoryFile>, bytes: &[u8]) {
        f.write_all_at(bytes, 0).unwrap();
    }

    #[test]
    fn a_clone_aliases_the_same_disk() {
        let fs = InMemoryFs::new();
        let probe = fs.clone();
        // A file created and synced through one handle is visible on the clone, durably.
        let f = fs.create_new("seg").unwrap();
        write_all(&f, b"hello");
        f.sync_data().unwrap();
        fs.sync_dir().unwrap();
        assert!(probe.exists("seg").unwrap());
        // A power loss driven through the clone reverts the other handle's view too: the
        // synced bytes survive, an unsynced overwrite does not.
        f.write_all_at(b"WORLD", 0).unwrap(); // unsynced
        probe.simulate_power_loss();
        let mut buf = [0u8; 5];
        fs.open("seg").unwrap().read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(
            &buf, b"hello",
            "the unsynced overwrite was reverted on both handles"
        );
    }

    #[test]
    fn create_open_list_roundtrip() {
        let fs = InMemoryFs::new();
        let a = fs.create_new("a.log").unwrap();
        write_all(&a, b"alpha");
        fs.create_new("b.log").unwrap();
        let mut names = fs.list().unwrap();
        names.sort();
        assert_eq!(names, vec!["a.log".to_owned(), "b.log".to_owned()]);
        // Opening returns a handle to the same bytes.
        let again = fs.open("a.log").unwrap();
        let mut buf = [0u8; 5];
        again.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"alpha");
    }

    #[test]
    fn create_new_refuses_existing_and_open_missing_errors() {
        let fs = InMemoryFs::new();
        fs.create_new("x").unwrap();
        assert_eq!(
            fs.create_new("x").unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs.open("nope").unwrap_err().kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn a_directory_is_there_until_it_is_removed() {
        fn check<F: Filesystem>(fs: &F, lose_power: impl Fn(&F)) {
            let inner = fs.subdir("outer").unwrap().subdir("inner").unwrap();
            // Although there is nothing in it.
            lose_power(fs);
            assert_eq!(fs.list_subdirs().unwrap(), ["outer"]);
            let outer = fs.existing_subdir("outer").unwrap().unwrap();
            assert_eq!(outer.list_subdirs().unwrap(), ["inner"]);
            fs.remove_subdir("outer").unwrap_err();
            outer.remove_subdir("inner").unwrap();
            assert!(!outer.subdir_exists("inner").unwrap());
            let errors = [
                outer.remove_subdir("inner").unwrap_err(),
                inner.create_new("file").map(drop).unwrap_err(),
                inner.subdir("deeper").map(drop).unwrap_err(),
                inner.list().map(drop).unwrap_err(),
                inner.list_subdirs().map(drop).unwrap_err(),
                inner.sync_dir().unwrap_err(),
            ];
            for error in errors {
                assert_eq!(error.kind(), io::ErrorKind::NotFound);
            }
            fs.remove_subdir("outer").unwrap();
            assert_eq!(fs.list_subdirs().unwrap(), [""; 0]);
        }
        check(&InMemoryFs::new(), InMemoryFs::simulate_power_loss);
        #[cfg(all(unix, not(miri)))]
        {
            let dir = tempfile::tempdir().unwrap();
            check(&StdFs::new(dir.path().to_path_buf()), |_| {});
        }
    }

    #[test]
    fn only_an_empty_subdirectory_can_be_removed() {
        fn check(fs: &impl Filesystem) {
            let file = "file";
            fs.subdir("dir").unwrap().create_new(file).unwrap();
            fs.subdir("other").unwrap().create_new(file).unwrap();
            fs.remove_subdir("dir").unwrap_err();
            fs.subdir("dir").unwrap().remove(file).unwrap();
            fs.remove_subdir("dir").unwrap();
            assert_eq!(fs.list_subdirs().unwrap(), ["other"]);
            let error = fs.remove_subdir("../other").unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        }
        check(&InMemoryFs::new());
        check(&EphemeralFs::new());
        check(&crate::fault::FaultFs::new(InMemoryFs::new()).0);
        check(&crate::limited::LimitedFs::new(InMemoryFs::new(), 1_000).0);
        #[cfg(all(unix, not(miri)))]
        {
            let dir = tempfile::tempdir().unwrap();
            check(&StdFs::new(dir.path().to_path_buf()));
        }
    }

    #[test]
    fn remove_then_absent() {
        let fs = InMemoryFs::new();
        fs.create_new("gone").unwrap();
        assert!(fs.exists("gone").unwrap());
        fs.remove("gone").unwrap();
        assert!(!fs.exists("gone").unwrap());
        assert_eq!(
            fs.remove("gone").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn power_loss_drops_a_file_created_without_a_dir_sync() {
        let fs = InMemoryFs::new();
        let f = fs.create_new("fresh").unwrap();
        write_all(&f, b"data");
        f.sync_data().unwrap(); // the file's bytes are durable...
                                // ...but the directory entry was never synced.
        fs.simulate_power_loss();
        assert!(!fs.exists("fresh").unwrap());
        assert!(fs.list().unwrap().is_empty());
    }

    #[test]
    fn power_loss_keeps_a_dir_synced_file_with_its_synced_content() {
        let fs = InMemoryFs::new();
        let f = fs.create_new("kept").unwrap();
        write_all(&f, b"durable");
        f.sync_data().unwrap();
        fs.sync_dir().unwrap();
        // A further write that is not file-synced is lost; the file itself survives.
        f.write_all_at(b"!!!", 7).unwrap();
        fs.simulate_power_loss();
        assert!(fs.exists("kept").unwrap());
        let g = fs.open("kept").unwrap();
        let mut buf = [0u8; 7];
        g.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"durable");
        assert_eq!(g.len().unwrap(), 7);
    }

    #[test]
    fn power_loss_undoes_a_removal_that_was_not_dir_synced() {
        let fs = InMemoryFs::new();
        let f = fs.create_new("seg").unwrap();
        write_all(&f, b"body");
        f.sync_data().unwrap();
        fs.sync_dir().unwrap();
        // Remove but do not sync the directory: the unlink is not yet durable.
        fs.remove("seg").unwrap();
        assert!(!fs.exists("seg").unwrap());
        fs.simulate_power_loss();
        assert!(fs.exists("seg").unwrap());
        let g = fs.open("seg").unwrap();
        let mut buf = [0u8; 4];
        g.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"body");
    }

    #[test]
    fn power_loss_keeps_a_removal_that_was_dir_synced() {
        let fs = InMemoryFs::new();
        fs.create_new("seg").unwrap();
        fs.sync_dir().unwrap();
        fs.remove("seg").unwrap();
        fs.sync_dir().unwrap();
        fs.simulate_power_loss();
        assert!(!fs.exists("seg").unwrap());
    }

    #[test]
    fn a_subdir_is_isolated_from_the_parent_keyspace() {
        let fs = InMemoryFs::new();
        fs.create_new("seg-0.log").unwrap();
        let dlq = fs.subdir("dlq").unwrap();
        dlq.create_new("seg-0.log").unwrap();
        dlq.create_new("seg-1.log").unwrap();
        // The subdir sees only its own files (not the parent's), and the parent's flat list does
        // not surface the subdir's deeper keys (they still contain a `/` after the prefix strip).
        let mut sub = dlq.list().unwrap();
        sub.sort();
        assert_eq!(sub, vec!["seg-0.log".to_owned(), "seg-1.log".to_owned()]);
        assert_eq!(fs.list().unwrap(), vec!["seg-0.log".to_owned()]);
        // Same-named files in the parent and the subdir are distinct objects.
        dlq.open("seg-0.log")
            .unwrap()
            .write_all_at(b"sub", 0)
            .unwrap();
        fs.open("seg-0.log")
            .unwrap()
            .write_all_at(b"PARENT", 0)
            .unwrap();
        let mut buf = [0u8; 3];
        dlq.open("seg-0.log")
            .unwrap()
            .read_exact_at(&mut buf, 0)
            .unwrap();
        assert_eq!(&buf, b"sub");
    }

    #[test]
    fn list_subdirs_enumerates_immediate_children_only_sorted() {
        let fs = InMemoryFs::new();
        // A flat file at the root is not a subdir.
        fs.create_new("seg-0.log").unwrap();
        // Two immediate subdirs (materialized lazily as a file appears in each), each with a deeper
        // child that must NOT be reported as a top-level subdir of the root.
        let beta = fs.subdir("beta").unwrap();
        beta.create_new("seg-0.log").unwrap();
        let alpha = fs.subdir("alpha").unwrap();
        alpha.create_new("seg-0.log").unwrap();
        alpha.subdir("nested").unwrap().create_new("x").unwrap();
        // Sorted, deduped, immediate children only (not "nested", which is alpha's child).
        assert_eq!(
            fs.list_subdirs().unwrap(),
            vec!["alpha".to_owned(), "beta".to_owned()]
        );
        // From inside alpha, only its own immediate child is reported.
        assert_eq!(alpha.list_subdirs().unwrap(), vec!["nested".to_owned()]);
        // A leaf subdir with no children reports none.
        assert!(beta.list_subdirs().unwrap().is_empty());
        // A subdir with only files (no child dirs) is itself listed by its parent but lists nothing.
        assert_eq!(fs.list().unwrap(), vec!["seg-0.log".to_owned()]);
    }

    #[test]
    fn a_subdir_shares_the_power_loss_image_with_the_parent() {
        let fs = InMemoryFs::new();
        let dlq = fs.subdir("dlq").unwrap();
        let f = dlq.create_new("seg-0.log").unwrap();
        f.write_all_at(b"durable", 0).unwrap();
        f.sync_all().unwrap();
        dlq.sync_dir().unwrap();
        // An unsynced overwrite is reverted by a power loss driven through the PARENT handle, since
        // the subdir shares the one backing image.
        f.write_all_at(b"X", 0).unwrap();
        fs.simulate_power_loss();
        let mut buf = [0u8; 7];
        dlq.open("seg-0.log")
            .unwrap()
            .read_exact_at(&mut buf, 0)
            .unwrap();
        assert_eq!(&buf, b"durable");
    }

    #[test]
    fn subdir_rejects_an_unsafe_name() {
        let fs = InMemoryFs::new();
        for bad in ["", ".", "..", "a/b", "with\0nul"] {
            assert_eq!(
                fs.subdir(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "subdir name {bad:?} should be rejected"
            );
        }
    }

    /// As on a real disk, so that a test can find out that the wrong directory was synced.
    #[test]
    fn a_sync_makes_only_the_entries_of_its_own_directory_durable() {
        let fs = InMemoryFs::new();
        let child = fs.subdir("child").unwrap();
        let sibling = fs.subdir("child2").unwrap();
        let grandchild = child.subdir("child").unwrap();
        let dirs = [&fs, &child, &sibling, &grandchild];
        let files = || dirs.map(|dir| dir.exists("file").unwrap());
        for synced in 0..dirs.len() {
            let mut expected = [false; 4];
            for dir in dirs {
                dir.create_new("file").unwrap();
            }
            dirs[synced].sync_dir().unwrap();
            fs.simulate_power_loss();
            expected[synced] = true;
            assert_eq!(files(), expected);

            for (dir, exists) in dirs.iter().zip(files()) {
                if !exists {
                    dir.create_new("file").unwrap();
                }
                dir.sync_dir().unwrap();
            }
            for dir in dirs {
                dir.remove("file").unwrap();
            }
            dirs[synced].sync_dir().unwrap();
            fs.simulate_power_loss();
            assert_eq!(files(), expected.map(|is_synced| !is_synced));

            for (dir, exists) in dirs.iter().zip(files()) {
                if exists {
                    dir.remove("file").unwrap();
                }
                dir.sync_dir().unwrap();
            }
        }
    }

    /// Without a sync, nobody knows what the disk has written, and what it has not.
    #[test]
    fn a_disk_can_write_any_of_the_changes_that_were_not_synced() {
        let content = |fs: &InMemoryFs, name: &str| {
            let file = fs.open(name).ok()?;
            let mut content = [0];
            file.read_exact_at(&mut content, 0).unwrap();
            Some(content[0])
        };
        for written in 0..8 {
            let fs = InMemoryFs::new();
            let create = |name: &str, content: u8| {
                let file = fs.create_new(name).unwrap();
                file.write_all_at(&[content], 0).unwrap();
                file.sync_all().unwrap();
            };
            for name in ["intact", "removed", "replaced"] {
                create(name, 1);
            }
            fs.sync_dir().unwrap();
            for name in ["removed", "replaced"] {
                fs.remove(name).unwrap();
            }
            create("created", 2);
            create("replaced", 2);

            fs.simulate_power_loss_with(written);
            let is_written = [0, 1, 2].map(|change| written >> change & 1 == 1);
            assert_eq!(content(&fs, "created"), is_written[0].then_some(2));
            assert_eq!(content(&fs, "removed"), (!is_written[1]).then_some(1));
            let replaced = if is_written[2] { 2 } else { 1 };
            assert_eq!(content(&fs, "replaced"), Some(replaced));
            assert_eq!(content(&fs, "intact"), Some(1));
            // What is there when the power is back is durable.
            let names = fs.list().unwrap();
            fs.simulate_power_loss();
            assert_eq!(fs.list().unwrap(), names);
        }
    }

    #[test]
    fn a_directory_without_files_is_there_until_nothing_can_come_back() {
        let fs = InMemoryFs::new();
        let child = fs.subdir("child").unwrap();
        child.create_new("file").unwrap();
        child.sync_dir().unwrap();
        child.remove("file").unwrap();
        assert!(fs.subdir_exists("child").unwrap());
        assert!(fs.existing_subdir("child").unwrap().is_some());
        assert_eq!(fs.list_subdirs().unwrap(), ["child"]);
        fs.remove_subdir("child").unwrap();
        assert!(!fs.subdir_exists("child").unwrap());
        assert_eq!(fs.list_subdirs().unwrap(), [""; 0]);
        fs.sync_dir().unwrap();
        fs.simulate_power_loss();
        assert_eq!(fs.list_subdirs().unwrap(), [""; 0]);
    }

    #[test]
    fn a_removed_directory_can_come_back_until_its_parent_is_synced() {
        let fs = InMemoryFs::new();
        let child = fs.subdir("child").unwrap();
        for is_synced in [false, true] {
            child.create_new("file").unwrap();
            child.sync_dir().unwrap();
            // Its removal is only known in the directory that is removed.
            child.remove("file").unwrap();
            fs.remove_subdir("child").unwrap();
            if is_synced {
                fs.sync_dir().unwrap();
            }
            fs.simulate_power_loss();
            assert_eq!(fs.subdir_exists("child").unwrap(), !is_synced);
            if !is_synced {
                // Now it is there again, as if it had never been removed.
                fs.sync_dir().unwrap();
                fs.simulate_power_loss();
                child.remove("file").unwrap();
                child.sync_dir().unwrap();
            }
        }
        // `StdFs::subdir` syncs the parent, too, when it creates a directory.
        let child = fs.subdir("child").unwrap();
        child.create_new("file").unwrap();
        child.sync_dir().unwrap();
        child.remove("file").unwrap();
        fs.remove_subdir("child").unwrap();
        let child = fs.subdir("child").unwrap();
        fs.simulate_power_loss();
        assert!(!child.exists("file").unwrap());
    }

    #[test]
    fn power_loss_after_remove_and_recreate_same_name_restores_original_inode() {
        // The durable directory keeps the ORIGINAL file object when a name is removed
        // and recreated before a dir-sync, so power loss restores the original inode's
        // content, not the replacement's. This pins that load-bearing Arc-identity
        // behavior: a future change that deep-copied content or reused the Arc on
        // recreate would silently break recovery while every other test still passed.
        let fs = InMemoryFs::new();
        let original = fs.create_new("a").unwrap();
        original.write_all_at(b"ORIGINAL", 0).unwrap();
        original.sync_all().unwrap();
        fs.sync_dir().unwrap();

        fs.remove("a").unwrap();
        let replacement = fs.create_new("a").unwrap();
        replacement.write_all_at(b"NEW", 0).unwrap();
        replacement.sync_all().unwrap(); // file-synced, but the directory is not synced

        fs.simulate_power_loss();
        let g = fs.open("a").unwrap();
        let mut buf = [0u8; 8];
        g.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"ORIGINAL");
        assert_eq!(g.len().unwrap(), 8);
    }

    /// Opens a directory that is there, and does not create one that is not.
    pub(super) fn a_directory_can_be_opened_without_creating_it<F: Filesystem>(fs: &F) {
        assert!(fs.existing_subdir("a").unwrap().is_none());
        assert!(!fs.subdir_exists("a").unwrap() && fs.list_subdirs().unwrap().is_empty());
        let inner = fs.subdir("a").unwrap().subdir("b").unwrap();
        inner.create_new("x").unwrap();
        let there = fs.existing_subdir("a").unwrap().unwrap();
        assert!(there.existing_subdir("x").unwrap().is_none());
        let there = there.existing_subdir("b").unwrap().unwrap();
        assert_eq!(there.list().unwrap(), ["x"]);
        // It can be changed like the other one.
        there.create_new("y").unwrap();
        assert_eq!(inner.list().unwrap(), ["x", "y"]);
        for name in ["", "..", "a/b"] {
            let error = fs.existing_subdir(name).map(drop).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{name}");
        }
    }

    #[test]
    fn a_directory_can_be_opened_without_creating_it_in_memory() {
        a_directory_can_be_opened_without_creating_it(&InMemoryFs::new());
        a_directory_can_be_opened_without_creating_it(&EphemeralFs::new());
        a_directory_can_be_opened_without_creating_it(
            &crate::fault::FaultFs::new(InMemoryFs::new()).0,
        );
        let (limited, _) = crate::limited::LimitedFs::new(InMemoryFs::new(), 1 << 20);
        a_directory_can_be_opened_without_creating_it(&limited);
    }

    /// Writes files in `fs` and in directories below it, one after the other, and syncs each.
    pub(super) fn all_files_count_together<F: Filesystem + Clone>(fs: &F) {
        let below = fs.subdir("a").unwrap();
        let known = below.clone();
        let mut expected = 0;
        let mut write = |dir: &F, name: &str, len: usize, blocks: u64| {
            let file = if dir.exists(name).unwrap() {
                dir.open(name).unwrap()
            } else {
                dir.create_new(name).unwrap()
            };
            file.write_all_at(&vec![7; len], 0).unwrap();
            file.sync_data().unwrap();
            // Nothing new has to be written for these.
            file.sync_all().unwrap();
            dir.sync_dir().unwrap();
            expected += blocks * 4096;
            for dir in [fs, dir, &known, &fs.subdir("b").unwrap()] {
                assert_eq!(dir.bytes_written(), expected);
            }
        };
        write(fs, "x", 1, 1);
        write(&below, "x", 5000, 2);
        let again = fs.existing_subdir("a").unwrap().unwrap();
        write(&again, "x", 1, 1);
        write(&again.subdir("c").unwrap(), "y", 4096, 1);
    }

    #[test]
    fn a_directory_counts_what_is_written_there() {
        all_files_count_together(&InMemoryFs::new());
        all_files_count_together(&FaultFs::new(InMemoryFs::new()).0);
        all_files_count_together(&LimitedFs::new(InMemoryFs::new(), 1 << 20).0);
        // This is not on a disk.
        let memory = EphemeralFs::new();
        let file = memory.create_new("x").unwrap();
        file.write_all_at(b"x", 0).unwrap();
        file.sync_data().unwrap();
        assert_eq!(memory.bytes_written(), 0);
    }
}

#[cfg(test)]
mod ephemeral_fs_tests {
    use super::*;
    use crate::io::is_no_space;
    use crate::sim::{seeds, SplitMix64};

    fn write_all(f: &Arc<EphemeralFile>, bytes: &[u8]) {
        f.write_all_at(bytes, 0).unwrap();
    }

    #[test]
    fn create_open_list_remove_roundtrip() {
        let fs = EphemeralFs::new();
        let a = fs.create_new("a.log").unwrap();
        write_all(&a, b"alpha");
        fs.create_new("b.log").unwrap();
        let mut names = fs.list().unwrap();
        names.sort();
        assert_eq!(names, vec!["a.log".to_owned(), "b.log".to_owned()]);
        // Opening returns a handle to the same bytes (the same Arc-backed file).
        let again = fs.open("a.log").unwrap();
        let mut buf = [0u8; 5];
        again.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"alpha");
        // Remove drops it; create_new refuses an existing name; open of a missing name errors.
        fs.remove("a.log").unwrap();
        assert!(!fs.exists("a.log").unwrap());
        assert_eq!(
            fs.create_new("b.log").unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            fs.open("a.log").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.remove("a.log").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    #[test]
    fn list_subdirs_enumerates_immediate_children_only() {
        // The ephemeral backend uses the same flat-store subdir rule as InMemoryFs, so list_subdirs
        // must report immediate children only, sorted, deduped.
        let fs = EphemeralFs::new();
        fs.create_new("seg-0.log").unwrap();
        let alpha = fs.subdir("alpha").unwrap();
        alpha.create_new("seg-0.log").unwrap();
        fs.subdir("beta").unwrap().create_new("seg-0.log").unwrap();
        alpha.subdir("nested").unwrap().create_new("x").unwrap();
        assert_eq!(
            fs.list_subdirs().unwrap(),
            vec!["alpha".to_owned(), "beta".to_owned()]
        );
        assert_eq!(alpha.list_subdirs().unwrap(), vec!["nested".to_owned()]);
    }

    #[test]
    fn a_clone_aliases_the_same_disk_with_no_durable_revert() {
        // A clone shares the one backing store. The whole point of #492: there is NO durable shadow,
        // so syncs are no-ops and nothing is ever reverted — the live bytes are the only truth.
        let fs = EphemeralFs::new();
        let probe = fs.clone();
        let f = fs.create_new("seg").unwrap();
        write_all(&f, b"hello");
        f.sync_all().unwrap();
        fs.sync_dir().unwrap();
        assert!(probe.exists("seg").unwrap());
        // An overwrite is immediately visible on the clone; a sync changes nothing (no revert).
        f.write_all_at(b"WORLD", 0).unwrap();
        let mut buf = [0u8; 5];
        probe
            .open("seg")
            .unwrap()
            .read_exact_at(&mut buf, 0)
            .unwrap();
        assert_eq!(&buf, b"WORLD");
    }

    #[test]
    fn a_subdir_is_isolated_and_shares_the_store() {
        let fs = EphemeralFs::new();
        fs.create_new("seg-0.log").unwrap();
        assert!(!fs.subdir_exists("dlq").unwrap());
        let dlq = fs.subdir("dlq").unwrap();
        dlq.create_new("seg-0.log").unwrap();
        dlq.create_new("seg-1.log").unwrap();
        assert!(fs.subdir_exists("dlq").unwrap());
        // The subdir sees only its own files; the parent's flat list never surfaces the deeper keys.
        let mut sub = dlq.list().unwrap();
        sub.sort();
        assert_eq!(sub, vec!["seg-0.log".to_owned(), "seg-1.log".to_owned()]);
        assert_eq!(fs.list().unwrap(), vec!["seg-0.log".to_owned()]);
        // Same-named files in the parent and the subdir are distinct objects.
        dlq.open("seg-0.log")
            .unwrap()
            .write_all_at(b"sub", 0)
            .unwrap();
        fs.open("seg-0.log")
            .unwrap()
            .write_all_at(b"PARENT", 0)
            .unwrap();
        let mut buf = [0u8; 3];
        dlq.open("seg-0.log")
            .unwrap()
            .read_exact_at(&mut buf, 0)
            .unwrap();
        assert_eq!(&buf, b"sub");
    }

    /// All files share the memory. What does not fit is refused as on a full disk, and changes nothing. A file takes up as
    /// much as it is long, until it is removed and nobody has it open any more.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn all_files_share_the_memory() {
        /// A file, its content, and where it is as long as it has not been removed.
        type Stored = (Arc<EphemeralFile>, Vec<u8>, Option<(usize, String)>);
        const TOTAL: u64 = 10_000;
        let mut random = SplitMix64::new(seeds(3..4).start);
        let root = EphemeralFs::with_size(TOTAL);
        let dirs = [root.clone(), root.subdir("a").unwrap()];
        let mut files: Vec<Stored> = Vec::new();
        let (mut stored, mut refused) = (0, 0);
        for step in 0..20_000_u32 {
            let mut below = |n: usize| usize::try_from(random.next_u64() % n as u64).unwrap();
            let free = TOTAL
                - files
                    .iter()
                    .map(|(_, bytes, _)| bytes.len() as u64)
                    .sum::<u64>();
            for space in [root.disk_space(), dirs[1].disk_space()] {
                assert_eq!(space, Some(DiskSpace { free, total: TOTAL }), "{step}");
            }
            if files.len() < 3 || (files.len() < 20 && below(10) == 0) {
                let (dir, name) = (below(2), step.to_string());
                let file = dirs[dir].create_new(&name).unwrap();
                files.push((file, Vec::new(), Some((dir, name))));
                continue;
            }
            let at = below(files.len());
            let (file, bytes, place) = &mut files[at];
            assert_eq!(file.snapshot(), *bytes, "{step}");
            match below(12) {
                0 => {
                    if let Some((dir, name)) = place.take() {
                        dirs[dir].remove(&name).unwrap();
                    }
                }
                1 if place.is_none() => drop(files.swap_remove(at)),
                2 | 3 => {
                    let len = below(3_000);
                    let more = len.saturating_sub(bytes.len()) as u64;
                    let result = file.set_len(len as u64);
                    assert_eq!(result.is_ok(), more <= free, "{step}");
                    if result.is_ok() {
                        bytes.resize(len, 0);
                    }
                }
                _ => {
                    let (from, new) = (below(1_500), vec![1; below(1_500)]);
                    let end = from + new.len();
                    let more = end.saturating_sub(bytes.len()) as u64;
                    match file.write_all_at(&new, from as u64) {
                        Ok(()) => {
                            assert!(more <= free, "{step}");
                            bytes.resize(bytes.len().max(end), 0);
                            bytes[from..end].copy_from_slice(&new);
                            stored += 1;
                        }
                        Err(error) => {
                            assert!(more > free && is_no_space(&error), "{step}: {error}");
                            refused += 1;
                        }
                    }
                }
            }
        }
        assert!(stored > 1_000 && refused > 1_000, "{stored} {refused}");
        let left = files.iter().filter(|(_, _, place)| place.is_some());
        let left: u64 = left.map(|(_, bytes, _)| bytes.len() as u64).sum();
        drop(files);
        assert_eq!(root.disk_space().unwrap().free, TOTAL - left);
    }

    /// Without a size, there is nothing to run out of.
    #[test]
    fn a_store_without_a_size_takes_everything() {
        let fs = EphemeralFs::new();
        fs.create_new("a").unwrap().set_len(1 << 20).unwrap();
        assert_eq!(fs.disk_space(), None);
    }

    #[test]
    fn subdir_rejects_an_unsafe_name() {
        let fs = EphemeralFs::new();
        for bad in ["", ".", "..", "a/b", "with\0nul"] {
            assert_eq!(
                fs.subdir(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "subdir name {bad:?} should be rejected"
            );
            assert_eq!(
                fs.subdir_exists(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
            );
        }
    }
}

#[cfg(all(test, not(miri), unix))]
mod std_tests {
    use super::*;

    #[test]
    fn create_list_open_remove_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        let f = fs.create_new("seg-000001.log").unwrap();
        f.write_all_at(b"hello", 0).unwrap();
        f.sync_all().unwrap();
        fs.sync_dir().unwrap();
        assert_eq!(fs.list().unwrap(), vec!["seg-000001.log".to_owned()]);
        assert!(fs.exists("seg-000001.log").unwrap());
        let g = fs.open("seg-000001.log").unwrap();
        let mut buf = [0u8; 5];
        g.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"hello");
        fs.remove("seg-000001.log").unwrap();
        assert!(fs.list().unwrap().is_empty());
    }

    #[test]
    fn a_directory_can_be_opened_without_creating_it() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        super::tests::a_directory_can_be_opened_without_creating_it(&fs);
        // What was removed since does not come back.
        let there = fs.existing_subdir("a").unwrap().unwrap();
        std::fs::remove_dir_all(dir.path().join("a")).unwrap();
        for error in [there.list(), there.list_subdirs()] {
            assert_eq!(error.unwrap_err().kind(), io::ErrorKind::NotFound);
        }
        assert!(there.open("x").is_err() && !fs.subdir_exists("a").unwrap());
        assert!(fs.existing_subdir("a").unwrap().is_none());
    }

    #[test]
    fn a_directory_counts_what_is_written_there() {
        for io_mode in [ResolvedIoMode::Buffered, ResolvedIoMode::Direct] {
            let dir = tempfile::tempdir().unwrap();
            let fs = StdFs::with_io_mode(dir.path().to_path_buf(), io_mode);
            super::tests::all_files_count_together(&fs);
        }
    }

    /// A command that only looks must not change anything, whatever it calls by mistake.
    #[test]
    fn a_read_only_filesystem_refuses_every_change() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        fs.subdir("empty").unwrap();
        fs.subdir("sub").unwrap().subdir("empty").unwrap();
        for fs in [&fs, &fs.subdir("sub").unwrap()] {
            let file = fs.create_new("file").unwrap();
            file.write_all_at(b"hello", 0).unwrap();
        }
        let fs = StdFs::read_only(dir.path().to_path_buf());
        for fs in [&fs, &fs.subdir("sub").unwrap()] {
            let file = fs.open("file").unwrap();
            file.write_all_at(b"x", 0).unwrap_err();
            file.set_len(0).unwrap_err();
            file.preallocate(1_000_000).unwrap_err();
            for refused in [
                fs.create_new("new").map(|_| ()),
                fs.remove("file"),
                fs.remove_subdir("empty"),
            ] {
                let kind = refused.unwrap_err().kind();
                assert_eq!(kind, io::ErrorKind::PermissionDenied);
            }
            let missing = fs.subdir("new").unwrap_err();
            assert_eq!(missing.kind(), io::ErrorKind::NotFound);

            let mut bytes = [0; 5];
            file.read_exact_at(&mut bytes, 0).unwrap();
            assert_eq!((&bytes, file.len().unwrap()), (b"hello", 5));
            assert_eq!(fs.list().unwrap(), ["file"]);
            assert!(fs.subdir_exists("empty").unwrap());
            assert!(!fs.subdir_exists("new").unwrap());
        }
    }

    /// Another program can take the space at the same time, or a snapshot keep it.
    #[test]
    fn nobody_waits_long_for_space() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        let waited_for = |free| {
            let began = Instant::now();
            fs.await_space(free);
            began.elapsed()
        };
        let forever = waited_for(u64::MAX);
        assert!(forever >= Duration::from_millis(100), "{forever:?}");
        // The machine can be busy.
        assert!(forever < Duration::from_secs(30), "{forever:?}");
        let fastest = (0..20).map(|_| waited_for(0)).min();
        assert!(fastest < Some(Duration::from_millis(100)), "{fastest:?}");
        let gone = StdFs::new(dir.path().join("missing"));
        gone.await_space(u64::MAX);
    }

    #[test]
    fn create_new_refuses_existing_file() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        fs.create_new("x").unwrap();
        assert_eq!(
            fs.create_new("x").unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
    }

    #[test]
    fn names_must_be_single_components() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        for bad in [
            "../escape",
            "a/b",
            "",
            ".",
            "..",
            "with\0nul",
            "/etc/passwd",
        ] {
            assert_eq!(
                fs.create_new(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "name {bad:?} should be rejected"
            );
        }
    }

    #[test]
    fn list_returns_files_not_subdirectories() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("subdir")).unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        fs.create_new("a.log").unwrap();
        assert_eq!(fs.list().unwrap(), vec!["a.log".to_owned()]);
        // A subdirectory is never reported as an existing file.
        assert!(!fs.exists("subdir").unwrap());
        assert!(fs.exists("a.log").unwrap());
    }

    #[test]
    fn subdir_creates_an_isolated_child_directory_reopenable() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        fs.create_new("a.log").unwrap();
        let dlq = fs.subdir("dlq").unwrap();
        dlq.create_new("seg.log").unwrap();
        // The child sees only its own files; the parent's flat list never surfaces the subdir.
        assert_eq!(dlq.list().unwrap(), vec!["seg.log".to_owned()]);
        assert_eq!(fs.list().unwrap(), vec!["a.log".to_owned()]);
        // Reopening the same subdir name reuses the existing directory (no AlreadyExists error)
        // and sees the file written before.
        let dlq_again = fs.subdir("dlq").unwrap();
        assert_eq!(dlq_again.list().unwrap(), vec!["seg.log".to_owned()]);
    }

    #[test]
    fn list_subdirs_reports_directories_not_files_sorted() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        // Files at the root are never reported as subdirs.
        fs.create_new("a.log").unwrap();
        fs.create_new("layout.meta").unwrap();
        // Real subdirectories, created out of lexicographic order.
        let streams = fs.subdir("streams").unwrap();
        fs.subdir("dlq").unwrap();
        // Children of `streams/` are not top-level subdirs of the root.
        streams.subdir("6f7264657273").unwrap(); // streams/<hex("orders")>
                                                 // The root reports exactly its two immediate subdirs, sorted, never the files or grandchildren.
        assert_eq!(
            fs.list_subdirs().unwrap(),
            vec!["dlq".to_owned(), "streams".to_owned()]
        );
        assert_eq!(
            streams.list_subdirs().unwrap(),
            vec!["6f7264657273".to_owned()]
        );
        // A leaf subdir with no child directories reports none, and matches the in-memory backend.
        assert!(fs.subdir("dlq").unwrap().list_subdirs().unwrap().is_empty());
    }

    #[test]
    fn subdir_rejects_an_unsafe_name() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        for bad in ["../escape", "a/b", "", ".", "..", "with\0nul"] {
            assert_eq!(
                fs.subdir(bad).unwrap_err().kind(),
                io::ErrorKind::InvalidInput,
                "subdir name {bad:?} should be rejected"
            );
        }
    }

    #[test]
    fn every_listed_name_is_openable_and_sorted() {
        let dir = tempfile::tempdir().unwrap();
        let fs = StdFs::new(dir.path().to_path_buf());
        // Created out of lexicographic order, including a backslash name (a legal Unix
        // filename byte that resolve must accept so list/open stay consistent).
        for name in [
            "seg-000003.log",
            "seg-000001.log",
            "odd\\name",
            "seg-000002.log",
        ] {
            fs.create_new(name).unwrap();
        }
        let listed = fs.list().unwrap();
        let mut sorted = listed.clone();
        sorted.sort();
        assert_eq!(listed, sorted, "list must be sorted");
        for name in &listed {
            // The whole point of the consistency fix: nothing list returns is rejected.
            fs.open(name).unwrap();
            assert!(fs.exists(name).unwrap());
        }
    }
}
