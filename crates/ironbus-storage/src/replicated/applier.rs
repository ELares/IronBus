// SPDX-License-Identifier: MIT OR Apache-2.0
//! Makes the changes that the nodes have agreed on in the files of one of them.

use super::entry::{Change, Changes};
use crate::check::Part;
use crate::fs::Filesystem;
use crate::io::RandomAccessFile as _;
use crate::layout::{mark_unfinished_copy, LAYOUT_MARKER_FILE};
use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::Arc;

/// How many files stay open for later changes.
const MOST_OPEN_FILES: usize = 256;

/// Makes the changes that the nodes have agreed on in the files of one of them. Nothing else may change these, apart from
/// [`Applier::repair`].
///
/// The changes need no sync of their own, because whoever has the entries can make them again. After a crash, all entries since the
/// last sync of the files ([`Applier::take_changed`]) have to be applied once more, from the first to the last one. It does not
/// matter which of their changes are on the disk already. In the end, each byte is what the last change has made of it.
pub struct Applier<F: Filesystem> {
    root: F,
    /// The directories with their paths, except for `root`.
    dirs: HashMap<String, F>,
    files: HashMap<String, Arc<F::File>>,
    changed_files: HashSet<String>,
    changed_dirs: HashSet<String>,
}

/// The directory of what is at `path`, and its name there.
pub(super) fn split(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

/// The directory at `path` below `root`, if it is there. This creates none.
///
/// # Errors
/// [`io::ErrorKind::InvalidInput`] if this is no path to a directory below it, or another IO error.
pub fn dir_at<F: Filesystem + Clone>(root: &F, path: &str) -> io::Result<Option<F>> {
    let mut dir = root.clone();
    for name in path.split('/').filter(|_| !path.is_empty()) {
        let Some(next) = dir.existing_subdir(name)? else {
            return Ok(None);
        };
        dir = next;
    }
    Ok(Some(dir))
}

/// No error if there is nothing to remove.
fn is_gone(removed: io::Result<()>) -> io::Result<()> {
    match removed {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

/// Removes everything that is in `dir`, and calls `step` after each file.
fn clear<F: Filesystem>(dir: &F, step: &mut dyn FnMut() -> io::Result<()>) -> io::Result<()> {
    for name in dir.list()? {
        dir.remove(&name)?;
        step()?;
    }
    for name in dir.list_subdirs()? {
        clear(&dir.subdir(&name)?, step)?;
        dir.remove_subdir(&name)?;
    }
    Ok(())
}

impl<F: Filesystem + Clone> Applier<F> {
    /// The files that all nodes have are in `root`.
    pub fn new(root: F) -> Applier<F> {
        Applier {
            root,
            dirs: HashMap::new(),
            files: HashMap::new(),
            changed_files: HashSet::new(),
            changed_dirs: HashSet::new(),
        }
    }

    /// Makes the changes of the next `entry`. Returns the files that are new, in the order in which they were created.
    ///
    /// # Errors
    /// An IO error, or [`io::ErrorKind::InvalidData`] if the entry is damaged or comes from another version. The files are not
    /// what they should be then, and no later entry can be applied before this one.
    pub fn apply(&mut self, entry: &[u8]) -> io::Result<Vec<Arc<F::File>>> {
        let mut created = Vec::new();
        for change in Changes::of(entry)? {
            let (path, change) = change?;
            match change {
                Change::Create => created.push(self.create(path)?),
                Change::Remove => {
                    self.files.remove(path);
                    let (dir, name) = split(path);
                    is_gone(self.dir(dir)?.remove(name))?;
                    self.has_changed(dir);
                }
                Change::MakeDir => drop(self.dir(path)?),
                Change::RemoveDir => self.remove_dir(path, &mut || Ok(()))?,
                Change::Write(offset, bytes) => self.file(path)?.write_all_at(bytes, offset)?,
                Change::SetLen(len) => self.file(path)?.set_len(len)?,
                Change::Reserve(len) => {
                    let file = self.file(path)?;
                    // Without the space, a later change can fail. This one only has to make the file as long as on the other nodes.
                    let _ = file.preallocate(len);
                    if file.len()? < len {
                        file.set_len(len)?;
                    }
                }
            }
        }
        Ok(created)
    }

    /// The directory at `path`. Creates it if it is not there, and those that it is in.
    fn dir(&mut self, path: &str) -> io::Result<F> {
        if path.is_empty() {
            return Ok(self.root.clone());
        }
        if let Some(dir) = self.dirs.get(path) {
            return Ok(dir.clone());
        }
        let (parent, name) = split(path);
        let dir = self.dir(parent)?.subdir(name)?;
        self.has_changed(parent);
        self.dirs.insert(path.to_owned(), dir.clone());
        Ok(dir)
    }

    fn create(&mut self, path: &str) -> io::Result<Arc<F::File>> {
        let (dir, name) = split(path);
        let parent = self.dir(dir)?;
        let file = match parent.create_new(name) {
            // From before a crash.
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                let file = parent.open(name)?;
                file.set_len(0)?;
                file
            }
            created => created?,
        };
        self.has_changed(dir);
        Ok(self.keep(path, file))
    }

    /// The file at `path`, which is about to change.
    fn file(&mut self, path: &str) -> io::Result<Arc<F::File>> {
        if let Some(file) = self.files.get(path) {
            let file = Arc::clone(file);
            self.note_file(path);
            return Ok(file);
        }
        let (dir, name) = split(path);
        match self.dir(dir)?.open(name) {
            Ok(file) => Ok(self.keep(path, file)),
            // A later change has removed it already, before a crash.
            Err(error) if error.kind() == io::ErrorKind::NotFound => self.create(path),
            Err(error) => Err(error),
        }
    }

    fn keep(&mut self, path: &str, file: F::File) -> Arc<F::File> {
        if self.files.len() >= MOST_OPEN_FILES {
            self.files.clear();
        }
        let file = Arc::new(file);
        self.files.insert(path.to_owned(), Arc::clone(&file));
        self.note_file(path);
        file
    }

    fn note_file(&mut self, path: &str) {
        if !self.changed_files.contains(path) {
            self.changed_files.insert(path.to_owned());
        }
    }

    /// Something was created or removed in the directory at `path`.
    fn has_changed(&mut self, path: &str) {
        if !self.changed_dirs.contains(path) {
            self.changed_dirs.insert(path.to_owned());
        }
    }

    /// Puts the `good` bytes of another node into the file at `path`, where [`LogCheck`](crate::check::LogCheck) has found damage in this
    /// `part`. If there is something else now, all files stay as they are. The file could have been removed since, for example, and there
    /// is a new one with its name. Returns whether the good bytes are there.
    ///
    /// This is no change on which the nodes have agreed: the others have these bytes already.
    ///
    /// # Errors
    /// An IO error.
    pub fn repair(&mut self, path: &str, part: &Part, good: &[u8]) -> io::Result<bool> {
        let (dir, name) = split(path);
        // `file` would create it.
        let is_there = dir_at(&self.root, dir)?.map(|dir| dir.exists(name));
        if !is_there.unwrap_or(Ok(false))? {
            return Ok(false);
        }
        let file = self.file(path)?;
        let Some(damaged) = part.damaged_bytes(&*file, good.len())? else {
            return Ok(false);
        };
        // Most of it can be space that nobody has used yet.
        if !damaged.starts_with(good) {
            file.write_all_at(good, part.start)?;
        }
        Ok(true)
    }

    /// Removes a directory. The broker has removed all that was in it. What is there all the same, comes from later changes, before a
    /// crash. They will be made again.
    fn remove_dir(
        &mut self,
        path: &str,
        step: &mut dyn FnMut() -> io::Result<()>,
    ) -> io::Result<()> {
        let is_in_it = |other: &str| {
            let rest = other.strip_prefix(path);
            rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
        };
        self.files.retain(|file, _| !is_in_it(file));
        self.changed_files.retain(|file| !is_in_it(file));
        self.changed_dirs.retain(|dir| !is_in_it(dir));
        self.dirs.retain(|dir, _| !is_in_it(dir));
        let (parent, name) = split(path);
        let dir = self.dir(parent)?;
        if dir.subdir_exists(name)? {
            clear(&dir.subdir(name)?, step)?;
        }
        is_gone(dir.remove_subdir(name))?;
        self.has_changed(parent);
        Ok(())
    }

    /// Removes everything, because [`AllFiles`](super::AllFiles) of another node come instead. Until [`Applier::end_copy`], the
    /// directory is marked as [`UNFINISHED_COPY`](crate::layout::UNFINISHED_COPY).
    ///
    /// This calls `step` after each file, and ends if that returns an error.
    ///
    /// # Errors
    /// The error of `step`, or an IO error. Then a part of the files is gone.
    pub fn remove_all(&mut self, step: &mut dyn FnMut() -> io::Result<()>) -> io::Result<()> {
        *self = Applier::new(self.root.clone());
        mark_unfinished_copy(&self.root).map_err(io::Error::other)?;
        self.has_changed("");
        for name in self.root.list()? {
            if name != LAYOUT_MARKER_FILE {
                self.root.remove(&name)?;
                step()?;
            }
        }
        for name in self.root.list_subdirs()? {
            self.remove_dir(&name, step)?;
        }
        Ok(())
    }

    /// Ends a copy with the [`AllFiles::marker`](super::AllFiles::marker). All files are on the disk before it gets there, so that nobody
    /// takes them for complete too early, also not after a crash.
    ///
    /// # Errors
    /// An IO error. Then the copy is not complete.
    pub fn end_copy(&mut self, marker: &[u8]) -> io::Result<()> {
        self.take_changed().sync()?;
        self.apply(marker)?;
        self.take_changed().sync()
    }

    /// What has changed since the last call. After a [`Changed::sync`] of it, no entry up to now is needed any more.
    #[must_use]
    pub fn take_changed(&mut self) -> Changed<F> {
        let mut changed = Changed {
            files: Vec::new(),
            dirs: Vec::new(),
        };
        let dir_of = |path: &str| match path {
            "" => Some(&self.root),
            path => self.dirs.get(path),
        };
        for path in self.changed_files.drain() {
            let (dir, name) = split(&path);
            if let Some(dir) = dir_of(dir) {
                changed.files.push((dir.clone(), name.to_owned()));
            }
        }
        let dirs = self.changed_dirs.drain();
        changed.dirs = dirs.filter_map(|dir| dir_of(&dir).cloned()).collect();
        changed
    }
}

/// Files and directories that have changed, see [`Applier::take_changed`].
pub struct Changed<F> {
    files: Vec<(F, String)>,
    dirs: Vec<F>,
}

impl<F: Filesystem> Changed<F> {
    /// Makes sure that all changes up to [`Applier::take_changed`] are on the disk. More of them can be made meanwhile.
    ///
    /// # Errors
    /// An IO error. Then nobody knows what is on the disk, and a later sync does not say it either. So the node has to stop.
    pub fn sync(self) -> io::Result<()> {
        for (dir, name) in self.files {
            is_gone(dir.open(&name).and_then(|file| file.sync_all()))?;
        }
        for dir in self.dirs {
            is_gone(dir.sync_dir())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
