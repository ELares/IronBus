// SPDX-License-Identifier: MIT OR Apache-2.0
//! Files with changes that only exist in memory.

use super::files::{check_name, lock, not_found};
use crate::fs::Filesystem;
use crate::io::RandomAccessFile;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Mutex};

/// Whatever changes in a file, at least so much of it is in memory then.
const PAGE_BYTES: usize = if cfg!(test) { 256 } else { 4096 };

/// The files of a directory with changes that only exist in memory. The directory stays as it is, so it can also be one that nobody may
/// change.
///
/// With the changes that a node has in its log ([`Applier`](super::Applier)), somebody who only looks at its files sees what a broker
/// would see that starts on them, and the node does not notice.
///
/// Nobody else may change the directory meanwhile. A sync does nothing.
pub struct Overlay<F: Filesystem> {
    dir: Arc<Dir<F>>,
}

/// The same directory.
impl<F: Filesystem> Clone for Overlay<F> {
    fn clone(&self) -> Overlay<F> {
        Overlay {
            dir: Arc::clone(&self.dir),
        }
    }
}

struct Dir<F: Filesystem> {
    /// The directory without the changes. A new one does not exist.
    below: Option<F>,
    files: Mutex<Changes<SharedContent>>,
    dirs: Mutex<Changes<Overlay<F>>>,
}

/// What was opened or created here, with its name, and `None` for what was removed. For all other names, the directory below counts.
type Changes<T> = BTreeMap<String, Option<T>>;

type SharedContent = Arc<Mutex<Content>>;

/// How a file differs from the one below.
#[derive(Default)]
struct Content {
    len: u64,
    /// The file below counts up to here. After that, there are zeros where there is no page.
    below_len: u64,
    /// The parts that have changed, with their numbers. Nothing of the file below counts there.
    pages: BTreeMap<u64, Box<[u8; PAGE_BYTES]>>,
}

impl<F: Filesystem> Overlay<F> {
    /// What is in the directory `below`, or an empty directory. Nothing has changed yet.
    pub fn new(below: Option<F>) -> Overlay<F> {
        Overlay {
            dir: Arc::new(Dir {
                below,
                files: Mutex::default(),
                dirs: Mutex::default(),
            }),
        }
    }
}

impl<F: Filesystem> Dir<F> {
    /// Whether `name` is there. `is_below` answers that for the directory below.
    fn has<T>(
        &self,
        changes: &Changes<T>,
        name: &str,
        is_below: fn(&F, &str) -> io::Result<bool>,
    ) -> io::Result<bool> {
        match (changes.get(name), &self.below) {
            (Some(change), _) => Ok(change.is_some()),
            (None, Some(below)) => is_below(below, name),
            (None, None) => Ok(false),
        }
    }

    /// All names, in their order. `list` returns those of the directory below.
    fn names<T>(
        &self,
        changes: &Changes<T>,
        list: fn(&F) -> io::Result<Vec<String>>,
    ) -> io::Result<Vec<String>> {
        let below = self.below.as_ref().map(list).transpose()?;
        let mut names = BTreeSet::from_iter(below.unwrap_or_default());
        for (name, change) in changes {
            if change.is_some() {
                names.insert(name.clone());
            } else {
                names.remove(name);
            }
        }
        Ok(names.into_iter().collect())
    }
}

impl<F: Filesystem> Filesystem for Overlay<F> {
    type File = OverlayFile<F::File>;

    fn open(&self, name: &str) -> io::Result<Self::File> {
        let below = || {
            let dir = self.dir.below.as_ref();
            dir.ok_or_else(not_found)?.open(name)
        };
        let mut files = lock(&self.dir.files);
        let (below, content) = match files.get(name) {
            Some(None) => return Err(not_found()),
            Some(Some(content)) => {
                let counts = lock(content).below_len > 0;
                (counts.then(below).transpose()?, Arc::clone(content))
            }
            None => {
                let file = below()?;
                let len = file.len()?;
                let content = SharedContent::new(Mutex::new(Content {
                    len,
                    below_len: len,
                    pages: BTreeMap::new(),
                }));
                files.insert(name.to_owned(), Some(Arc::clone(&content)));
                (Some(file), content)
            }
        };
        Ok(OverlayFile { below, content })
    }

    fn create_new(&self, name: &str) -> io::Result<Self::File> {
        check_name(name)?;
        let mut files = lock(&self.dir.files);
        if self.dir.has(&files, name, F::exists)? {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let content = SharedContent::default();
        files.insert(name.to_owned(), Some(Arc::clone(&content)));
        Ok(OverlayFile {
            below: None,
            content,
        })
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut files = lock(&self.dir.files);
        if !self.dir.has(&files, name, F::exists)? {
            return Err(not_found());
        }
        files.insert(name.to_owned(), None);
        Ok(())
    }

    fn list(&self) -> io::Result<Vec<String>> {
        self.dir.names(&lock(&self.dir.files), F::list)
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.dir.has(&lock(&self.dir.files), name, F::exists)
    }

    fn sync_dir(&self) -> io::Result<()> {
        Ok(())
    }

    fn subdir(&self, name: &str) -> io::Result<Overlay<F>> {
        check_name(name)?;
        let mut dirs = lock(&self.dir.dirs);
        let below = match (dirs.get(name), &self.dir.below) {
            (Some(Some(dir)), _) => return Ok(dir.clone()),
            (None, Some(below)) => below.existing_subdir(name)?,
            // What was in one that was removed does not come back.
            (Some(None), _) | (None, None) => None,
        };
        let dir = Overlay::new(below);
        dirs.insert(name.to_owned(), Some(dir.clone()));
        Ok(dir)
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        self.dir.has(&lock(&self.dir.dirs), name, F::subdir_exists)
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        self.dir.names(&lock(&self.dir.dirs), F::list_subdirs)
    }

    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        let dir = self.existing_subdir(name)?.ok_or_else(not_found)?;
        if !(dir.list()?.is_empty() && dir.list_subdirs()?.is_empty()) {
            return Err(io::Error::other("the subdirectory is not empty"));
        }
        lock(&self.dir.dirs).insert(name.to_owned(), None);
        Ok(())
    }

    fn sync_is_real_barrier(&self) -> bool {
        false
    }

    fn location(&self) -> String {
        let below = self.dir.below.as_ref();
        below.map_or_else(|| "memory".to_owned(), F::location)
    }
}

/// A file of an [`Overlay`].
pub struct OverlayFile<B> {
    /// The file without the changes. It can be missing if nothing of it counts any more.
    below: Option<B>,
    content: SharedContent,
}

/// `len`, but at most `most`.
fn at_most(len: u64, most: usize) -> usize {
    usize::try_from(len).map_or(most, |len| len.min(most))
}

/// The number of the page with the byte at `offset`, and where it is in there.
fn place(offset: u64) -> (u64, usize) {
    let page_bytes = PAGE_BYTES as u64;
    (
        offset / page_bytes,
        at_most(offset % page_bytes, PAGE_BYTES),
    )
}

/// Where a page begins.
fn start_of(page: u64) -> u64 {
    page * PAGE_BYTES as u64
}

impl<B: RandomAccessFile> OverlayFile<B> {
    /// Fills `bytes` with what is there without the pages.
    fn read_below(&self, below_len: u64, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        let len = at_most(below_len.saturating_sub(offset), bytes.len());
        let (bytes, zeros) = bytes.split_at_mut(len);
        zeros.fill(0);
        match &self.below {
            Some(below) if !bytes.is_empty() => below.read_exact_at(bytes, offset),
            _ => Ok(()),
        }
    }
}

impl<B: RandomAccessFile> RandomAccessFile for OverlayFile<B> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let content = lock(&self.content);
        let len = at_most(content.len.saturating_sub(offset), buf.len());
        let (mut rest, mut offset) = (&mut buf[..len], offset);
        while !rest.is_empty() {
            let (number, at) = place(offset);
            let (bytes, others) = if let Some(page) = content.pages.get(&number) {
                let count = rest.len().min(PAGE_BYTES - at);
                let (bytes, others) = rest.split_at_mut(count);
                bytes.copy_from_slice(&page[at..at + count]);
                (bytes, others)
            } else {
                let next = content.pages.range(number..).next();
                let until = next.map_or(u64::MAX, |(number, _)| start_of(*number));
                let count = at_most(until - offset, rest.len());
                let (bytes, others) = rest.split_at_mut(count);
                self.read_below(content.below_len, bytes, offset)?;
                (bytes, others)
            };
            offset += bytes.len() as u64;
            rest = others;
        }
        Ok(len)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let end = offset.checked_add(buf.len() as u64);
        let end = end.ok_or(io::ErrorKind::InvalidInput)?;
        let mut content = lock(&self.content);
        let below_len = content.below_len;
        let (mut rest, mut offset) = (buf, offset);
        while !rest.is_empty() {
            let (number, at) = place(offset);
            let page = match content.pages.entry(number) {
                Entry::Occupied(page) => page.into_mut(),
                Entry::Vacant(place) => {
                    let mut page = Box::new([0; PAGE_BYTES]);
                    self.read_below(below_len, &mut page[..], start_of(number))?;
                    place.insert(page)
                }
            };
            let (bytes, others) = rest.split_at(rest.len().min(PAGE_BYTES - at));
            page[at..at + bytes.len()].copy_from_slice(bytes);
            offset += bytes.len() as u64;
            rest = others;
        }
        content.len = content.len.max(end);
        Ok(())
    }

    fn sync_data(&self) -> io::Result<()> {
        Ok(())
    }

    fn sync_all(&self) -> io::Result<()> {
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(lock(&self.content).len)
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        let mut content = lock(&self.content);
        if len < content.len {
            // What was cut off does not come back when the file gets longer again.
            content.below_len = content.below_len.min(len);
            let (last, at) = place(len);
            content.pages.split_off(&(last + 1));
            if let Some(page) = content.pages.get_mut(&last) {
                page[at..].fill(0);
            }
        }
        content.len = len;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
