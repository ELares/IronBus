// SPDX-License-Identifier: MIT OR Apache-2.0
//! A disk that can be full, and that can run out of files a program may have open, for tests.
//!
//! [`LimitedFs`] wraps another [`Filesystem`] and counts the space that its files take. What does not fit
//! fails as it does on a real disk: a write puts as much into the file as there is space for before it fails,
//! and the space of a deleted file is free once nobody has it open any more. Without any space, nothing new can be
//! created, although a file or directory itself takes none. A [`Disk`] shows how much is free, and changes it, as
//! other programs do that use the same disk.
//!
//! It also knows how many files are open, and can set a limit for that. As on a real system, listing or syncing a
//! directory takes one for a moment.

use crate::fs::Filesystem;
use crate::io::{no_space, too_many_files, DiskSpace, RandomAccessFile, Reservation};
use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The space on the disk of a [`LimitedFs`]. All clones are the same disk.
#[derive(Clone, Debug)]
pub struct Disk {
    space: Arc<Mutex<Space>>,
    open: Arc<Mutex<OpenFiles>>,
}

#[derive(Debug)]
struct OpenFiles {
    now: usize,
    most: usize,
    max: usize,
}

/// One of the files that can be open at the same time.
#[derive(Debug)]
struct Handle(Disk);

impl Drop for Handle {
    fn drop(&mut self) {
        lock(&self.0.open).now -= 1;
    }
}

#[derive(Debug)]
#[allow(clippy::struct_excessive_bools)] // File systems differ in each of them.
struct Space {
    free: u64,
    total: u64,
    reservation: Reservation,
    can_shorten: bool,
    is_found_by_sync: bool,
    is_told: bool,
    /// How many bytes the deleted files still take. `None` if they take none.
    kept: Option<u64>,
    /// How many bytes were free when somebody last waited for space, if a program is only told that.
    counted: Option<u64>,
    /// How many bytes a program is told are free, if that is not true.
    claimed: Option<u64>,
}

impl Space {
    fn told(&self) -> Option<DiskSpace> {
        self.is_told.then_some(DiskSpace {
            free: self.claimed.or(self.counted).unwrap_or(self.free),
            total: self.total,
        })
    }
}

impl Disk {
    /// How many files are open.
    #[must_use]
    pub fn open_files(&self) -> usize {
        lock(&self.open).now
    }

    /// How many files have been open at the same time since the last [`Disk::set_max_open_files`].
    #[must_use]
    pub fn most_open_files(&self) -> usize {
        lock(&self.open).most
    }

    /// Sets how many files can be open at the same time. At the start, there is no limit.
    pub fn set_max_open_files(&self, max: usize) {
        let mut open = lock(&self.open);
        open.max = max;
        open.most = open.now;
    }

    fn handle(&self) -> io::Result<Handle> {
        let mut open = lock(&self.open);
        if open.now >= open.max {
            return Err(too_many_files());
        }
        open.now += 1;
        open.most = open.most.max(open.now);
        Ok(Handle(self.clone()))
    }

    /// How many bytes are free.
    #[must_use]
    pub fn free(&self) -> u64 {
        lock(&self.space).free
    }

    /// Changes how many bytes are free.
    pub fn set_free(&self, bytes: u64) {
        let mut space = lock(&self.space);
        space.free = bytes;
        space.counted = space.counted.map(|_| bytes);
    }

    /// Sets how large the disk says it is. At the start that is 0, so a log keeps nothing free unless its settings
    /// say how much.
    pub fn set_total(&self, bytes: u64) {
        lock(&self.space).total = bytes;
    }

    /// Sets what a file gets when it reserves space ([`RandomAccessFile::preallocate`]). At the start, it is
    /// [`Reservation::Kept`]. With [`Reservation::Unsure`], every write fails while no space is free, even one
    /// into what the file has already. With [`Reservation::Nothing`], a file only takes its space when something
    /// is written there.
    pub fn set_reservation(&self, reservation: Reservation) {
        lock(&self.space).reservation = reservation;
    }

    /// Sets whether a file can be made shorter while no space is free, which is so at the start. APFS cannot do
    /// that, for example.
    pub fn set_can_shorten(&self, can_shorten: bool) {
        lock(&self.space).can_shorten = can_shorten;
    }

    /// Sets whether a write succeeds although there is no space for it, and the next sync of the file fails, as
    /// it can happen with APFS and NFS. At the start, the write fails.
    pub fn set_found_by_sync(&self, is_found_by_sync: bool) {
        lock(&self.space).is_found_by_sync = is_found_by_sync;
    }

    /// Sets whether a program can ask how much space is free ([`RandomAccessFile::disk_space`]), as it can at the
    /// start.
    pub fn set_told(&self, is_told: bool) {
        lock(&self.space).is_told = is_told;
    }

    /// Sets how many bytes a program is told are free, whatever the truth is. A quota can have that effect. `None`
    /// is the truth, as at the start.
    pub fn set_claimed(&self, free: Option<u64>) {
        lock(&self.space).claimed = free;
    }

    /// Sets whether the files that are deleted from now on still take their space, because a snapshot has them,
    /// for example. When that ends, the space of all of them becomes free.
    pub fn set_keeps_deleted(&self, keeps_deleted: bool) {
        let mut space = lock(&self.space);
        let kept = space.kept.take();
        if keeps_deleted {
            space.kept = kept.or(Some(0));
        } else {
            space.free += kept.unwrap_or(0);
        }
    }

    /// Sets whether the space of files that are deleted from now on is only free once somebody waits for it
    /// ([`Filesystem::await_space`]), as with Btrfs. Until then, a program is not told either that a file has taken
    /// some.
    pub fn set_counts_when_awaited(&self, counts_when_awaited: bool) {
        self.set_keeps_deleted(counts_when_awaited);
        let mut space = lock(&self.space);
        space.counted = counts_when_awaited.then_some(space.free);
    }
}

/// The space that a file has, from its start on. It is free again when the file is deleted and no longer open.
#[derive(Debug)]
struct Extent {
    disk: Disk,
    /// Only changed while [`Disk::space`] is locked.
    bytes: Mutex<u64>,
    /// How far the writes go that have succeeded without space.
    owed: Mutex<u64>,
}

impl Extent {
    /// Gives the file what it still needs to reach up to `end`, or as much of that as there is. Returns how
    /// far it reaches now.
    fn grow(&self, end: u64) -> u64 {
        let mut space = lock(&self.disk.space);
        let mut bytes = lock(&self.bytes);
        let taken = end.saturating_sub(*bytes).min(space.free);
        space.free -= taken;
        *bytes += taken;
        *bytes
    }

    /// Gives the file all that it needs to reach up to `end`, or fails, if the disk can do that.
    fn reserve(&self, end: u64) -> io::Result<Reservation> {
        let mut space = lock(&self.disk.space);
        let mut bytes = lock(&self.bytes);
        let needed = end.saturating_sub(*bytes);
        if space.reservation == Reservation::Nothing {
            return Ok(Reservation::Nothing);
        }
        if needed > space.free {
            return Err(no_space());
        }
        space.free -= needed;
        *bytes += needed;
        Ok(space.reservation)
    }

    /// Whether the file can be written to, however much space it has already.
    fn is_writable(&self) -> bool {
        let space = lock(&self.disk.space);
        space.reservation != Reservation::Unsure || space.free > 0
    }

    /// Accepts a write up to `end` for which there is no space, if the disk does that.
    fn owe(&self, end: u64) -> bool {
        let is_accepted = lock(&self.disk.space).is_found_by_sync;
        if is_accepted {
            let mut owed = lock(&self.owed);
            *owed = (*owed).max(end);
        }
        is_accepted
    }

    /// Takes the space for what was written without, or fails.
    fn settle(&self) -> io::Result<()> {
        let mut owed = lock(&self.owed);
        if self.grow(*owed) < *owed {
            return Err(no_space());
        }
        *owed = 0;
        Ok(())
    }

    /// Takes away what the file has behind `end`.
    fn shrink(&self, end: u64) {
        let mut owed = lock(&self.owed);
        *owed = (*owed).min(end);
        let mut space = lock(&self.disk.space);
        let mut bytes = lock(&self.bytes);
        space.free += bytes.saturating_sub(end);
        *bytes = (*bytes).min(end);
    }
}

impl Drop for Extent {
    fn drop(&mut self) {
        let mut space = lock(&self.disk.space);
        let bytes = *lock(&self.bytes);
        match &mut space.kept {
            Some(kept) => *kept += bytes,
            None => space.free += bytes,
        }
    }
}

/// A [`Filesystem`] on a disk with limited space, see the [module](self).
#[derive(Clone, Debug)]
pub struct LimitedFs<F> {
    inner: F,
    disk: Disk,
    /// The files by their path. The ones that were there before are added when they are first used.
    files: Arc<Mutex<HashMap<String, Arc<Extent>>>>,
    /// The directories that were used, by their path. An in-memory filesystem does not know the empty ones.
    dirs: Arc<Mutex<HashSet<String>>>,
    /// The path of this directory. It is empty or ends with a `/`.
    path: String,
}

impl<F: Filesystem> LimitedFs<F> {
    /// Puts `inner` on a disk that has `free` more bytes than it takes now.
    pub fn new(inner: F, free: u64) -> (LimitedFs<F>, Disk) {
        let disk = Disk {
            space: Arc::new(Mutex::new(Space {
                free,
                total: 0,
                reservation: Reservation::Kept,
                can_shorten: true,
                is_found_by_sync: false,
                is_told: true,
                kept: None,
                counted: None,
                claimed: None,
            })),
            open: Arc::new(Mutex::new(OpenFiles {
                now: 0,
                most: 0,
                max: usize::MAX,
            })),
        };
        let fs = LimitedFs {
            inner,
            disk: disk.clone(),
            files: Arc::default(),
            dirs: Arc::default(),
            path: String::new(),
        };
        (fs, disk)
    }

    fn extent(&self, bytes: u64) -> Arc<Extent> {
        Arc::new(Extent {
            disk: self.disk.clone(),
            bytes: Mutex::new(bytes),
            owed: Mutex::new(0),
        })
    }

    /// The space of the file `name`, which is `inner`.
    fn extent_of(&self, name: &str, inner: &F::File) -> io::Result<Arc<Extent>> {
        let len = inner.len()?;
        let mut files = lock(&self.files);
        let extent = files.entry(self.path.clone() + name);
        Ok(Arc::clone(extent.or_insert_with(|| self.extent(len))))
    }
}

impl<F: Filesystem> Filesystem for LimitedFs<F> {
    type File = LimitedFile<F::File>;

    fn open(&self, name: &str) -> io::Result<Self::File> {
        let handle = self.disk.handle()?;
        let inner = self.inner.open(name)?;
        Ok(LimitedFile {
            extent: self.extent_of(name, &inner)?,
            inner,
            _handle: handle,
        })
    }

    fn create_new(&self, name: &str) -> io::Result<Self::File> {
        let handle = self.disk.handle()?;
        if self.disk.free() == 0 && !self.inner.exists(name)? {
            return Err(no_space());
        }
        let inner = self.inner.create_new(name)?;
        let extent = self.extent(0);
        lock(&self.files).insert(self.path.clone() + name, Arc::clone(&extent));
        Ok(LimitedFile {
            inner,
            extent,
            _handle: handle,
        })
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        // Its space must be known.
        let extent = self.extent_of(name, &self.inner.open(name)?)?;
        self.inner.remove(name)?;
        lock(&self.files).remove(&(self.path.clone() + name));
        drop(extent);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        let _handle = self.disk.handle()?;
        self.inner.list()
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.inner.exists(name)
    }

    fn sync_dir(&self) -> io::Result<()> {
        let _handle = self.disk.handle()?;
        self.inner.sync_dir()
    }

    fn subdir(&self, name: &str) -> io::Result<Self> {
        let path = format!("{}{name}/", self.path);
        let exists = lock(&self.dirs).contains(&path) || self.inner.subdir_exists(name)?;
        if !exists && self.disk.free() == 0 {
            return Err(no_space());
        }
        let inner = self.inner.subdir(name)?;
        lock(&self.dirs).insert(path.clone());
        if !exists {
            // It syncs this directory.
            let _handle = self.disk.handle()?;
        }
        Ok(LimitedFs {
            inner,
            disk: self.disk.clone(),
            files: Arc::clone(&self.files),
            dirs: Arc::clone(&self.dirs),
            path,
        })
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        self.inner.subdir_exists(name)
    }

    fn existing_subdir(&self, name: &str) -> io::Result<Option<Self>> {
        let dir = self.inner.existing_subdir(name)?;
        Ok(dir.map(|inner| LimitedFs {
            inner,
            disk: self.disk.clone(),
            files: Arc::clone(&self.files),
            dirs: Arc::clone(&self.dirs),
            path: format!("{}{name}/", self.path),
        }))
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        let _handle = self.disk.handle()?;
        self.inner.list_subdirs()
    }

    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        self.inner.remove_subdir(name)?;
        lock(&self.dirs).remove(&format!("{}{name}/", self.path));
        Ok(())
    }

    fn sync_is_real_barrier(&self) -> bool {
        self.inner.sync_is_real_barrier()
    }

    fn must_be_whole(&self) -> bool {
        self.inner.must_be_whole()
    }

    fn found_damage(&self, what: &str) {
        self.inner.found_damage(what);
    }

    fn location(&self) -> String {
        self.inner.location()
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        lock(&self.disk.space).told()
    }

    fn await_space(&self, _free: u64) {
        let mut space = lock(&self.disk.space);
        if space.counted.is_some() {
            space.free += space.kept.replace(0).unwrap_or(0);
            space.counted = Some(space.free);
        }
    }
}

/// A file of a [`LimitedFs`].
#[derive(Debug)]
pub struct LimitedFile<F> {
    inner: F,
    extent: Arc<Extent>,
    _handle: Handle,
}

impl<F: RandomAccessFile> RandomAccessFile for LimitedFile<F> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.inner.read_at(buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        if !self.extent.is_writable() {
            return Err(no_space());
        }
        let end = offset.saturating_add(buf.len() as u64);
        let missing = end.saturating_sub(self.extent.grow(end));
        if missing == 0 || self.extent.owe(end) {
            return self.inner.write_all_at(buf, offset);
        }
        let missing = usize::try_from(missing).unwrap_or(usize::MAX);
        let fitting = &buf[..buf.len().saturating_sub(missing)];
        if !fitting.is_empty() {
            self.inner.write_all_at(fitting, offset)?;
        }
        Err(no_space())
    }

    fn sync_data(&self) -> io::Result<()> {
        self.extent.settle()?;
        self.inner.sync_data()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.extent.settle()?;
        self.inner.sync_all()
    }

    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let is_shorter = len < self.inner.len()?;
        let is_possible = {
            let space = lock(&self.extent.disk.space);
            space.can_shorten || space.free > 0
        };
        if is_shorter && !is_possible {
            return Err(no_space());
        }
        self.inner.set_len(len)?;
        // A file that gets longer takes no space until something is written there.
        self.extent.shrink(len);
        Ok(())
    }

    /// Makes the file longer, too, as [`StdFile`](crate::io::StdFile) does.
    fn preallocate(&self, len: u64) -> io::Result<Reservation> {
        let reservation = self.extent.reserve(len)?;
        self.inner.preallocate(len)?;
        if self.inner.len()? < len {
            self.inner.set_len(len)?;
        }
        Ok(reservation)
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        lock(&self.extent.disk.space).told()
    }

    fn forget_cached(&self) {
        self.inner.forget_cached();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::InMemoryFs;
    use crate::io::is_no_space;

    fn fs(free: u64) -> (LimitedFs<InMemoryFs>, Disk) {
        LimitedFs::new(InMemoryFs::new(), free)
    }

    fn content(file: &impl RandomAccessFile) -> Vec<u8> {
        let mut bytes = vec![0; usize::try_from(file.len().unwrap()).unwrap()];
        file.read_exact_at(&mut bytes, 0).unwrap();
        bytes
    }

    #[test]
    fn a_write_puts_into_the_file_what_fits() {
        let (fs, disk) = fs(10);
        let file = fs.create_new("a").unwrap();
        file.write_all_at(b"123456", 0).unwrap();
        assert_eq!(disk.free(), 4);
        // What is there already can be overwritten, and takes no space.
        file.write_all_at(b"abcd", 1).unwrap();
        assert_eq!(disk.free(), 4);

        let error = file.write_all_at(b"789012", 6).unwrap_err();
        assert!(is_no_space(&error), "{error}");
        assert_eq!(disk.free(), 0);
        assert_eq!(content(&file), b"1abcd67890");
        file.write_all_at(b"xyz", 7).unwrap();
        let error = file.write_all_at(b"1", 10).unwrap_err();
        assert!(is_no_space(&error), "{error}");
        assert_eq!(content(&file), b"1abcd67xyz");

        // There is no space for another file either. One that exists is another error.
        assert!(is_no_space(&fs.create_new("b").unwrap_err()));
        assert_eq!(fs.list().unwrap(), ["a"]);
        let error = fs.create_new("a").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);

        disk.set_free(1);
        file.write_all_at(b"1", 10).unwrap();
        assert_eq!(disk.free(), 0);
    }

    #[test]
    fn space_is_free_again_when_nobody_uses_it() {
        let (fs, disk) = fs(10);
        let file = fs.create_new("a").unwrap();
        file.write_all_at(b"12345678", 0).unwrap();
        file.set_len(5).unwrap();
        assert_eq!(disk.free(), 5);
        // Making it longer again takes no space until something is written there.
        file.set_len(9).unwrap();
        assert_eq!(disk.free(), 5);
        assert_eq!(content(&file), b"12345\0\0\0\0");

        // The space of a deleted file can only be used once no program has it open.
        let reader = fs.open("a").unwrap();
        disk.set_can_shorten(false);
        file.set_len(7).unwrap();
        file.set_len(9).unwrap();
        disk.set_free(0);
        file.set_len(9).unwrap();
        assert!(is_no_space(&file.set_len(8).unwrap_err()));
        disk.set_free(5);
        fs.remove("a").unwrap();
        drop(file);
        assert_eq!(disk.free(), 5);
        // A new file of that name has nothing to do with it.
        let next = fs.create_new("a").unwrap();
        next.write_all_at(b"12", 0).unwrap();
        assert_eq!(disk.free(), 3);
        drop(reader);
        assert_eq!(disk.free(), 8);

        let error = fs.remove("b").unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);

        // Unless a snapshot has it.
        disk.set_keeps_deleted(true);
        drop(next);
        for (name, free) in [("a", 8), ("c", 7), ("d", 6)] {
            if name != "a" {
                fs.create_new(name).unwrap().write_all_at(b"1", 0).unwrap();
            }
            disk.set_keeps_deleted(true);
            fs.remove(name).unwrap();
            assert_eq!(disk.free(), free);
        }
        disk.set_keeps_deleted(false);
        assert_eq!(disk.free(), 10);
        disk.set_keeps_deleted(false);
        assert_eq!(disk.free(), 10);
    }

    #[test]
    fn a_disk_can_count_late() {
        let (fs, disk) = fs(10);
        disk.set_counts_when_awaited(true);
        let told = || fs.disk_space().unwrap().free;
        let file = fs.create_new("a").unwrap();
        file.write_all_at(b"123", 0).unwrap();
        assert_eq!((disk.free(), told()), (7, 10));
        fs.await_space(0);
        assert_eq!((disk.free(), told()), (7, 7));
        drop(file);
        fs.remove("a").unwrap();
        assert_eq!((disk.free(), told()), (7, 7));
        fs.await_space(0);
        assert_eq!((disk.free(), told()), (10, 10));

        disk.set_free(4);
        assert_eq!(told(), 4);
        disk.set_counts_when_awaited(false);
        let file = fs.create_new("b").unwrap();
        file.write_all_at(b"1", 0).unwrap();
        assert_eq!((disk.free(), told()), (3, 3));
    }

    #[test]
    fn space_can_be_reserved() {
        let (fs, disk) = fs(10);
        let file = fs.create_new("a").unwrap();
        file.write_all_at(b"123", 0).unwrap();
        assert_eq!(file.preallocate(8).unwrap(), Reservation::Kept);
        assert_eq!(disk.free(), 2);
        assert_eq!(content(&file), b"123\0\0\0\0\0");
        disk.set_free(0);
        file.write_all_at(b"45678", 3).unwrap();

        // It gets all of it or nothing.
        disk.set_free(3);
        assert!(is_no_space(&file.preallocate(12).unwrap_err()));
        assert_eq!((disk.free(), file.len().unwrap()), (3, 8));

        disk.set_total(100);
        for space in [file.disk_space(), fs.disk_space()] {
            let space = space.unwrap();
            assert_eq!((space.free, space.total), (3, 100));
        }
        disk.set_claimed(Some(1_000));
        assert_eq!(fs.disk_space().unwrap().free, 1_000);
        disk.set_claimed(None);
        assert_eq!(fs.disk_space().unwrap().free, disk.free());
        disk.set_told(false);
        assert_eq!(file.disk_space(), None);
        assert_eq!(fs.disk_space(), None);
        disk.set_reservation(Reservation::Nothing);
        assert_eq!(file.preallocate(12).unwrap(), Reservation::Nothing);
        assert_eq!((disk.free(), file.len().unwrap()), (3, 12));
        let error = file.write_all_at(b"9012", 8).unwrap_err();
        assert!(is_no_space(&error), "{error}");
        assert_eq!(content(&file), b"12345678901\0");

        disk.set_reservation(Reservation::Unsure);
        disk.set_free(2);
        assert_eq!(file.preallocate(12).unwrap(), Reservation::Unsure);
        assert_eq!(disk.free(), 1);
        file.write_all_at(b"2", 11).unwrap();
        disk.set_free(0);
        let error = file.write_all_at(b"xyz", 0).unwrap_err();
        assert!(is_no_space(&error), "{error}");
        assert_eq!(content(&file), b"123456789012");
    }

    #[test]
    fn a_sync_can_be_the_one_to_find_no_space() {
        let (fs, disk) = fs(4);
        disk.set_found_by_sync(true);
        let file = fs.create_new("a").unwrap();
        file.write_all_at(b"123", 0).unwrap();
        file.sync_data().unwrap();
        file.write_all_at(b"456789", 3).unwrap();
        assert_eq!((disk.free(), content(&file)), (0, b"123456789".to_vec()));
        assert!(is_no_space(&file.sync_data().unwrap_err()));
        assert!(is_no_space(&file.sync_all().unwrap_err()));
        // It is enough to cut off what has no space, or to get some.
        file.set_len(6).unwrap();
        assert!(is_no_space(&file.sync_all().unwrap_err()));
        file.set_len(4).unwrap();
        file.sync_all().unwrap();
        file.write_all_at(b"567", 4).unwrap();
        disk.set_free(5);
        file.sync_data().unwrap();
        assert_eq!((disk.free(), content(&file)), (2, b"1234567".to_vec()));
    }

    #[test]
    fn directories_and_clones_share_the_disk() {
        let inner = InMemoryFs::new();
        let old = inner.subdir("s").unwrap().create_new("a").unwrap();
        old.write_all_at(b"1234", 0).unwrap();
        let (fs, disk) = LimitedFs::new(inner, 10);

        // Files that were there before are part of the disk, but not of the 10 bytes.
        let dir = fs.clone().subdir("s").unwrap();
        dir.open("a").unwrap().write_all_at(b"123456", 0).unwrap();
        assert_eq!(disk.free(), 8);
        // This one has the same name, but is another one.
        fs.create_new("a").unwrap().write_all_at(b"1", 0).unwrap();
        assert_eq!(disk.free(), 7);
        disk.set_free(0);
        assert!(is_no_space(&fs.subdir("t").unwrap_err()));
        fs.subdir("s").unwrap().remove("a").unwrap();
        assert_eq!(disk.free(), 6);
        fs.subdir("t").unwrap();
        disk.set_free(0);
        fs.subdir("t").unwrap();
    }
}
