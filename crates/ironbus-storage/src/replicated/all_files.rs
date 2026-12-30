// SPDX-License-Identifier: MIT OR Apache-2.0
//! Reads the files of a node for another one that needs all of them.

use super::applier::split;
use super::entry::{Change, Draft};
use super::files::join;
use crate::fs::Filesystem;
use crate::io::RandomAccessFile as _;
use crate::layout::LAYOUT_MARKER_FILE;
use std::io;

/// How many steps are for one part. A small file takes three of them: it is opened, read, and read to its end. The other node needs a
/// sync for each file, and nobody should have to wait long for a sign of life.
const MOST_STEPS: usize = 200;

/// What is still to be read, each with its path.
enum Next<F: Filesystem> {
    /// What is in this directory.
    Dir(F, String),
    /// A directory in that one.
    Subdir(F, String),
    /// A file in that directory.
    File(F, String),
    /// What is in this file from this offset on.
    Rest(F::File, String, u64),
}

/// All files of a node, in parts. Each part is an entry, so that an [`Applier`](super::Applier) can make the same files on another
/// node, after [`Applier::remove_all`](super::Applier::remove_all). At the end comes the [`AllFiles::marker`].
///
/// The node can go on changing its files meanwhile. So each byte is as it was at some moment since the beginning of this, and nobody
/// knows at which one. That is enough: whoever applies all entries since the beginning after that, in their order, has the same files
/// as this node in the end. It does not matter which of their changes are there already.
pub struct AllFiles<F: Filesystem> {
    root: F,
    /// The next one is at the end.
    todo: Vec<Next<F>>,
    part: Draft,
    buffer: Vec<u8>,
}

impl<F: Filesystem + Clone> AllFiles<F> {
    /// The files in `root`. A part has about `part_bytes` bytes, and at most twice as many, apart from the paths. If the files are small,
    /// it has fewer.
    pub fn new(root: F, part_bytes: usize) -> AllFiles<F> {
        AllFiles {
            todo: vec![Next::Dir(root.clone(), String::new())],
            root,
            part: Draft::new(),
            buffer: vec![0; part_bytes.max(1)],
        }
    }

    /// The last part, for [`Applier::end_copy`](super::Applier::end_copy). Without it, the other node does not take its files for
    /// complete. So it must only get this one if it has all others.
    ///
    /// # Errors
    /// An IO error.
    pub fn marker(mut self) -> io::Result<Vec<u8>> {
        self.part = Draft::new();
        self.todo = vec![Next::File(self.root.clone(), LAYOUT_MARKER_FILE.to_owned())];
        while let Some(next) = self.todo.pop() {
            self.read(next)?;
        }
        Ok(self.part.finish())
    }

    fn read(&mut self, next: Next<F>) -> io::Result<()> {
        match next {
            Next::Dir(dir, path) => {
                for name in or_gone(dir.list_subdirs())? {
                    let path = join(&path, &name);
                    self.todo.push(Next::Subdir(dir.clone(), path));
                }
                for name in or_gone(dir.list())? {
                    let path = join(&path, &name);
                    if path != LAYOUT_MARKER_FILE {
                        self.todo.push(Next::File(dir.clone(), path));
                    }
                }
            }
            Next::Subdir(parent, path) => {
                if let Some(dir) = parent.existing_subdir(split(&path).1)? {
                    self.part.push(&path, Change::MakeDir);
                    self.todo.push(Next::Dir(dir, path));
                }
            }
            Next::File(dir, path) => match dir.open(split(&path).1) {
                Ok(file) => {
                    self.part.push(&path, Change::Create);
                    self.todo.push(Next::Rest(file, path, 0));
                }
                // The node has removed it meanwhile. The marker may never have been there.
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    self.part.push(&path, Change::Remove);
                }
                Err(error) => return Err(error),
            },
            Next::Rest(file, path, offset) => {
                let len = file.read_at(&mut self.buffer, offset)?;
                let bytes = &self.buffer[..len];
                let end = offset + len as u64;
                if len > 0 {
                    // Files often end with zeros, where there is space for more.
                    let is_empty = bytes.iter().all(|byte| *byte == 0);
                    let change = if is_empty {
                        Change::Reserve(end)
                    } else {
                        Change::Write(offset, bytes)
                    };
                    self.part.push(&path, change);
                    self.todo.push(Next::Rest(file, path, end));
                }
            }
        }
        Ok(())
    }
}

/// How many bytes all files in `dir` have, also those in its directories. They can change meanwhile.
///
/// # Errors
/// An IO error.
pub fn bytes_of_all_files<F: Filesystem>(dir: &F) -> io::Result<u64> {
    let mut bytes = 0;
    for name in or_gone(dir.list())? {
        match dir.open(&name).and_then(|file| file.len()) {
            Ok(len) => bytes += len,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    for name in or_gone(dir.list_subdirs())? {
        if let Some(dir) = dir.existing_subdir(&name)? {
            bytes += bytes_of_all_files(&dir)?;
        }
    }
    Ok(bytes)
}

/// Nothing if the node has removed the directory meanwhile.
fn or_gone(names: io::Result<Vec<String>>) -> io::Result<Vec<String>> {
    match names {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        names => names,
    }
}

/// After an error, there is nothing more.
impl<F: Filesystem + Clone> Iterator for AllFiles<F> {
    type Item = io::Result<Vec<u8>>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut steps = 0;
        // It must not end before everything was read, however small the parts are.
        while self.part.is_empty() || (self.part.len() < self.buffer.len() && steps < MOST_STEPS) {
            let Some(next) = self.todo.pop() else {
                break;
            };
            steps += 1;
            if let Err(error) = self.read(next) {
                self.todo.clear();
                self.part = Draft::new();
                return Some(Err(error));
            }
        }
        let part = std::mem::replace(&mut self.part, Draft::new());
        (!part.is_empty()).then(|| Ok(part.finish()))
    }
}

#[cfg(test)]
mod tests;
