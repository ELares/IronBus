// SPDX-License-Identifier: MIT OR Apache-2.0
//! One [`Filesystem`] for all places where a broker can have its files.
//!
//! Whatever works on a file system is generic over it, so the compiler makes a copy of the whole engine for each kind. That is right for
//! tests. But a program that can have its files on a disk, in memory and in a cluster would have the engine three times. With an
//! [`AnyPlace`], it has it once, and each call to a file finds out where that is.

use std::io;

use crate::fs::{EphemeralFs, Filesystem};
use crate::io::{DiskSpace, RandomAccessFile, Reservation};
use crate::replicated::{ReplicatedFile, ReplicatedFs};

/// A directory of a broker, in one of the places where that can be. `D` is the kind of the disk.
#[derive(Clone)]
pub enum AnyPlace<D: Filesystem> {
    /// On the disk of this computer.
    Disk(D),
    /// In memory. Everything is gone when the broker ends.
    Memory(EphemeralFs),
    /// On the disks of all nodes of a cluster.
    Cluster(ReplicatedFs<D>),
}

/// A file of an [`AnyPlace`].
pub enum AnyFile<D: Filesystem> {
    /// See [`AnyPlace::Disk`].
    Disk(D::File),
    /// See [`AnyPlace::Memory`].
    Memory(<EphemeralFs as Filesystem>::File),
    /// See [`AnyPlace::Cluster`].
    Cluster(ReplicatedFile<D>),
}

/// Does the same in each place.
macro_rules! in_any_place {
    ($here:expr, $it:ident => $call:expr) => {
        match $here {
            Self::Disk($it) => $call,
            Self::Memory($it) => $call,
            Self::Cluster($it) => $call,
        }
    };
}

/// The same for what returns a file or a directory, which belongs to the same place.
macro_rules! from_any_place {
    ($here:expr, $it:ident => $call:expr, $kind:ident) => {
        Ok(match $here {
            Self::Disk($it) => $kind::Disk($call),
            Self::Memory($it) => $kind::Memory($call),
            Self::Cluster($it) => $kind::Cluster($call),
        })
    };
}

impl<D: Filesystem + Clone + 'static> Filesystem for AnyPlace<D> {
    type File = AnyFile<D>;

    fn open(&self, name: &str) -> io::Result<AnyFile<D>> {
        from_any_place!(self, dir => dir.open(name)?, AnyFile)
    }

    fn create_new(&self, name: &str) -> io::Result<AnyFile<D>> {
        from_any_place!(self, dir => dir.create_new(name)?, AnyFile)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        in_any_place!(self, dir => dir.remove(name))
    }

    fn list(&self) -> io::Result<Vec<String>> {
        in_any_place!(self, dir => dir.list())
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        in_any_place!(self, dir => dir.exists(name))
    }

    fn sync_dir(&self) -> io::Result<()> {
        in_any_place!(self, dir => dir.sync_dir())
    }

    fn subdir(&self, name: &str) -> io::Result<Self> {
        from_any_place!(self, dir => dir.subdir(name)?, AnyPlace)
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        in_any_place!(self, dir => dir.subdir_exists(name))
    }

    fn existing_subdir(&self, name: &str) -> io::Result<Option<Self>> {
        Ok(match self {
            Self::Disk(dir) => dir.existing_subdir(name)?.map(Self::Disk),
            Self::Memory(dir) => dir.existing_subdir(name)?.map(Self::Memory),
            Self::Cluster(dir) => dir.existing_subdir(name)?.map(Self::Cluster),
        })
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        in_any_place!(self, dir => dir.list_subdirs())
    }

    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        in_any_place!(self, dir => dir.remove_subdir(name))
    }

    fn sync_is_real_barrier(&self) -> bool {
        in_any_place!(self, dir => dir.sync_is_real_barrier())
    }

    fn is_ephemeral(&self) -> bool {
        in_any_place!(self, dir => dir.is_ephemeral())
    }

    fn bytes_written(&self) -> u64 {
        in_any_place!(self, dir => dir.bytes_written())
    }

    fn must_be_whole(&self) -> bool {
        in_any_place!(self, dir => dir.must_be_whole())
    }

    fn found_damage(&self, what: &str) {
        in_any_place!(self, dir => dir.found_damage(what));
    }

    fn location(&self) -> String {
        in_any_place!(self, dir => dir.location())
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        in_any_place!(self, dir => dir.disk_space())
    }

    fn await_space(&self, free: u64) {
        in_any_place!(self, dir => dir.await_space(free));
    }
}

impl<D: Filesystem + Clone + 'static> RandomAccessFile for AnyFile<D> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        in_any_place!(self, file => file.read_at(buf, offset))
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        in_any_place!(self, file => file.read_exact_at(buf, offset))
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        in_any_place!(self, file => file.write_all_at(buf, offset))
    }

    fn sync_data(&self) -> io::Result<()> {
        in_any_place!(self, file => file.sync_data())
    }

    fn sync_all(&self) -> io::Result<()> {
        in_any_place!(self, file => file.sync_all())
    }

    fn len(&self) -> io::Result<u64> {
        in_any_place!(self, file => file.len())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        in_any_place!(self, file => file.set_len(len))
    }

    fn is_empty(&self) -> io::Result<bool> {
        in_any_place!(self, file => file.is_empty())
    }

    fn preallocate(&self, len: u64) -> io::Result<Reservation> {
        in_any_place!(self, file => file.preallocate(len))
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        in_any_place!(self, file => file.disk_space())
    }

    fn forget_cached(&self) {
        in_any_place!(self, file => file.forget_cached());
    }

    #[cfg(unix)]
    fn splice_fd(&self) -> Option<std::os::fd::BorrowedFd<'_>> {
        in_any_place!(self, file => file.splice_fd())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    /// The names of the functions in the block of `source` that begins with this line.
    fn functions(source: &str, first_line: &str) -> BTreeSet<String> {
        let mut lines = source.lines().skip_while(|line| *line != first_line);
        assert!(lines.next().is_some(), "{first_line}");
        let block = lines.take_while(|line| *line != "}");
        let names = block.filter_map(|line| line.strip_prefix("    fn "));
        let names = names.map(|rest| rest.split(['(', '<']).next().unwrap().to_owned());
        names.collect()
    }

    /// Nobody would notice a function that is not passed on, if the trait has a default for it.
    #[test]
    fn everything_is_passed_on() {
        let here = include_str!("any_place.rs");
        for (source, of_the_trait, of_the_place) in [
            (
                include_str!("fs.rs"),
                "pub trait Filesystem: Send + Sync {",
                "impl<D: Filesystem + Clone + 'static> Filesystem for AnyPlace<D> {",
            ),
            (
                include_str!("io.rs"),
                "pub trait RandomAccessFile: Send + Sync {",
                "impl<D: Filesystem + Clone + 'static> RandomAccessFile for AnyFile<D> {",
            ),
        ] {
            let all = functions(source, of_the_trait);
            assert!(all.len() > 10, "{all:?}");
            assert_eq!(functions(here, of_the_place), all);
        }
    }
}
