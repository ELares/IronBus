// SPDX-License-Identifier: MIT OR Apache-2.0
//! Work that takes long, so that a thread of its own does it while the log takes messages.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// After so many bytes, the work rests for as long as they have taken. So it takes at most half of the time of one
/// processor and of the disk.
const BYTES_BEFORE_REST: u64 = 256 * 1024;

/// It does not rest longer than this, however slow the disk is.
const LONGEST_REST: Duration = Duration::from_secs(1);

const STACK_BYTES: usize = 512 * 1024;

/// Whether a compaction in the background is going on in this process.
static IS_BUSY: AtomicBool = AtomicBool::new(false);

/// The permission to do something in the background for a while. There is only one, because each compaction needs memory for
/// the keys.
#[derive(Debug)]
pub(crate) struct Permit(());

impl Permit {
    /// `None` if somebody else has it.
    pub(crate) fn take() -> Option<Permit> {
        let was_busy = IS_BUSY.swap(true, Ordering::Acquire);
        (!was_busy).then_some(Permit(()))
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        IS_BUSY.store(false, Ordering::Release);
    }
}

/// Some work that has a result.
#[derive(Debug)]
pub(crate) struct Task<T> {
    state: State<T>,
    /// Tells the thread that nobody wants the result any more.
    stop: Arc<AtomicBool>,
}

#[derive(Debug)]
enum State<T> {
    Done(T),
    Running(JoinHandle<T>),
    Taken,
}

impl<T: Send + 'static> Task<T> {
    /// Does the work now, or lets a thread do it if it is to be done in the background.
    ///
    /// # Errors
    /// An IO error if there cannot be another thread.
    pub(crate) fn start(
        in_background: bool,
        work: impl FnOnce(&mut Pace) -> T + Send + 'static,
    ) -> io::Result<Task<T>> {
        let stop = Arc::new(AtomicBool::new(false));
        let state = if in_background {
            let mut pace = Pace {
                bytes: 0,
                background: Some((Arc::clone(&stop), Instant::now())),
            };
            let thread = thread::Builder::new()
                .name("ironbus-compact".to_string())
                .stack_size(STACK_BYTES);
            State::Running(thread.spawn(move || work(&mut pace))?)
        } else {
            State::Done(work(&mut Pace::unhurried()))
        };
        Ok(Task { state, stop })
    }

    /// Whether [`Task::finish`] returns at once.
    pub(crate) fn is_done(&self) -> bool {
        match &self.state {
            State::Running(thread) => thread.is_finished(),
            State::Done(_) | State::Taken => true,
        }
    }

    /// The result. This waits for it if the work is not done yet.
    ///
    /// # Errors
    /// An IO error if the thread has panicked.
    pub(crate) fn finish(mut self) -> io::Result<T> {
        match std::mem::replace(&mut self.state, State::Taken) {
            State::Done(result) => Ok(result),
            State::Running(thread) => thread
                .join()
                .map_err(|_| io::Error::other("a thread in the background has panicked")),
            State::Taken => Err(io::Error::other("the result was taken before")),
        }
    }
}

impl<T> Drop for Task<T> {
    /// Ends the work, and waits until it has: after this, it touches no file any more.
    fn drop(&mut self) {
        if let State::Running(thread) = std::mem::replace(&mut self.state, State::Taken) {
            self.stop.store(true, Ordering::Relaxed);
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

/// Keeps work in the background from taking too much of the computer, and ends it early if it has to.
#[derive(Debug)]
pub(crate) struct Pace {
    /// How many bytes have been read since the last rest.
    bytes: u64,
    /// Whether to stop, and when the last rest was over. `None` if somebody waits for the result.
    background: Option<(Arc<AtomicBool>, Instant)>,
}

impl Pace {
    /// For work that somebody waits for.
    pub(crate) fn unhurried() -> Pace {
        Pace {
            bytes: 0,
            background: None,
        }
    }

    /// The work must call this after it has read so many bytes.
    ///
    /// # Errors
    /// An IO error if the work is to end.
    pub(crate) fn has_read(&mut self, bytes: u64) -> io::Result<()> {
        let Some((stop, rested_at)) = &mut self.background else {
            return Ok(());
        };
        self.bytes += bytes;
        if self.bytes < BYTES_BEFORE_REST {
            return Ok(());
        }
        self.bytes = 0;
        // The thread that wants the end of the work also ends the rest.
        if !stop.load(Ordering::Relaxed) {
            thread::park_timeout(rested_at.elapsed().min(LONGEST_REST));
        }
        *rested_at = Instant::now();
        if stop.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }
}
