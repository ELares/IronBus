// SPDX-License-Identifier: MIT OR Apache-2.0
//! The file of the segment that takes the messages. Two threads can sync it (#1040).
//!
//! The thread that owns the log syncs the segment when it is full. At this moment, another thread may still sync the messages
//! before that. If the disk cannot store some of them, Linux reports this only once for each open file, so only to one of the
//! two. The other sync would report success, and the producers would hear that their messages are stored.
//!
//! So a sync waits for the end of the one before it. And after one has failed, all later ones of this file fail, too.

use crate::io::{DiskSpace, RandomAccessFile, Reservation};
use std::io;
use std::sync::{Mutex, PoisonError};

/// A file that more than one thread can sync (see the [module](self)).
#[derive(Debug)]
pub struct SharedFile<F> {
    file: F,
    /// Why a sync has failed, once that has happened. Whoever syncs holds this.
    failure: Mutex<Option<String>>,
}

impl<F> SharedFile<F> {
    pub(crate) fn new(file: F) -> SharedFile<F> {
        let failure = Mutex::new(None);
        SharedFile { file, failure }
    }

    fn sync(&self, sync: impl FnOnce(&F) -> io::Result<()>) -> io::Result<()> {
        let mut failure = self.failure.lock().unwrap_or_else(|error| {
            // Nobody knows whether that sync worked.
            let mut failure = PoisonError::into_inner(error);
            failure.get_or_insert_with(|| "its thread has ended with a panic".to_string());
            failure
        });
        if let Some(reason) = &*failure {
            let error = format!("an earlier sync of the same file has failed: {reason}");
            return Err(io::Error::other(error));
        }
        let synced = sync(&self.file);
        *failure = synced.as_ref().err().map(ToString::to_string);
        synced
    }
}

impl<F: RandomAccessFile> RandomAccessFile for SharedFile<F> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.file.read_at(buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.file.write_all_at(buf, offset)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.sync(F::sync_data)
    }

    fn sync_all(&self) -> io::Result<()> {
        self.sync(F::sync_all)
    }

    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn preallocate(&self, len: u64) -> io::Result<Reservation> {
        self.file.preallocate(len)
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        self.file.disk_space()
    }

    fn forget_cached(&self) {
        self.file.forget_cached();
    }

    #[cfg(unix)]
    fn splice_fd(&self) -> Option<std::os::fd::BorrowedFd<'_>> {
        self.file.splice_fd()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::{FaultControl, FaultFs};
    use crate::fs::{Filesystem, InMemoryFs};
    use std::time::Duration;

    fn file() -> (
        SharedFile<<FaultFs<InMemoryFs> as Filesystem>::File>,
        FaultControl,
    ) {
        let (fs, control) = FaultFs::new(InMemoryFs::new());
        (SharedFile::new(fs.create_new("f").unwrap()), control)
    }

    #[test]
    fn after_a_failed_sync_all_others_fail_too() {
        for broken in [1, 2] {
            let (file, control) = file();
            for _ in 0..3 {
                file.sync_data().unwrap();
                file.sync_all().unwrap();
            }
            control.fail_sync_on(broken);
            let results = [file.sync_all(), file.sync_data(), file.sync_all()];
            let errors = results.map(|result| result.err().map(|error| error.to_string()));
            let first = Some("injected fault: fsync failed".to_string());
            let later = "an earlier sync of the same file has failed: injected fault: fsync failed";
            let later = Some(later.to_string());
            let expected = if broken == 1 {
                [first, later.clone(), later]
            } else {
                [None, first, later]
            };
            assert_eq!(errors, expected);
            // The disk is not asked again after that.
            assert_eq!(control.sync_count(), 6 + broken);
        }
    }

    #[test]
    fn a_sync_waits_for_the_one_before_it() {
        let (file, control) = file();
        control.arm_sync_rendezvous(2);
        std::thread::scope(|scope| {
            let syncs = [
                scope.spawn(|| file.sync_data()),
                scope.spawn(|| file.sync_all()),
            ];
            // They never run at the same time.
            assert!(!control.wait_for_rendezvous_or_release(Duration::from_millis(50)));
            for sync in syncs {
                sync.join().unwrap().unwrap();
            }
        });
        assert_eq!(control.sync_count(), 2);
    }
}
