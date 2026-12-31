// SPDX-License-Identifier: MIT OR Apache-2.0
//! Looks for damage in the messages on the disk of a broker that is not in a cluster (#1451).
//!
//! A broker reads its messages when it starts. After that, it only reads what consumers want, and it can run for years. So if its disk
//! loses something, it can be that nobody notices before the next start. That one goes on without the stream then, or is refused, and there
//! may be no backup any more from before the damage. So a thread reads all messages once a day, slowly, and says what is damaged.
//!
//! It changes nothing. What is gone is gone, and only the operator knows whether there is a good copy. The nodes of a cluster have one,
//! so they do this on their own and also repair what they find (`replicated/cluster/repair.rs`).

use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use ironbus_core::clock::Clock;
use ironbus_storage::check::{Damage, LogCheck, Step};
use ironbus_storage::fs::Filesystem;
use ironbus_storage::naming::segment_file_name;
use ironbus_storage::offline::find_logs;
use ironbus_storage::segment::StorageError;

/// How often a broker looks at all of its messages.
pub const CHECK_TIME: Duration = Duration::from_secs(24 * 60 * 60);

/// How many bytes a check reads before it rests.
const WORK_BYTES: u64 = 1 << 20;

/// How much longer it rests than it has worked. So the disk has seven eighths of its time for others.
pub(crate) const REST: u32 = 7;

/// A check does not rest longer than for so much work, even if that has taken longer.
const MOST_WORK: Duration = Duration::from_secs(1);

/// The last message of a log should be there completely after this time.
const LOOK_AGAIN: Duration = Duration::from_secs(5);

/// What the checks have found, for the metrics and for `/readyz`.
#[derive(Debug, Default)]
pub struct CheckMetrics {
    ended: AtomicU64,
    damaged: AtomicU64,
}

impl CheckMetrics {
    #[cfg(test)]
    pub(crate) fn of(ended: u64, damaged: u64) -> CheckMetrics {
        let [ended, damaged] = [ended, damaged].map(AtomicU64::new);
        CheckMetrics { ended, damaged }
    }

    /// When the last complete check has ended, in seconds since 1970. 0 if there was none yet.
    #[must_use]
    pub fn ended(&self) -> u64 {
        self.ended.load(Ordering::Relaxed)
    }

    /// How many files are damaged, as far as the checks know.
    #[must_use]
    pub fn damaged(&self) -> u64 {
        self.damaged.load(Ordering::Relaxed)
    }
}

/// A thread that looks for damage from time to time. It stops when this is dropped.
#[derive(Debug)]
pub struct DiskCheck(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    metrics: Arc<CheckMetrics>,
    every: Duration,
    is_stopped: Mutex<bool>,
    stops: Condvar,
}

impl DiskCheck {
    /// Looks at all logs in `root` each time when so much time is over.
    ///
    /// # Errors
    /// If the system does not allow another thread.
    pub fn start<F, C>(root: F, clock: C, every: Duration) -> io::Result<DiskCheck>
    where
        F: Filesystem + Clone + Send + 'static,
        C: Clock + Send + 'static,
    {
        let shared = Arc::new(Shared::new(every));
        let at = Arc::clone(&shared);
        let thread = std::thread::Builder::new().name("ironbus-check".to_owned());
        thread.spawn(move || at.check_again_and_again(&root, &clock))?;
        Ok(DiskCheck(shared))
    }

    /// What it has found.
    #[must_use]
    pub fn metrics(&self) -> Arc<CheckMetrics> {
        Arc::clone(&self.0.metrics)
    }
}

impl Drop for DiskCheck {
    /// Does not wait for the thread. If its disk hangs, that could take for ever.
    fn drop(&mut self) {
        *lock(&self.0.is_stopped) = true;
        self.0.stops.notify_all();
    }
}

impl Shared {
    fn new(every: Duration) -> Shared {
        Shared {
            metrics: Arc::default(),
            every,
            is_stopped: Mutex::new(false),
            stops: Condvar::new(),
        }
    }

    fn check_again_and_again<F, C>(self: &Arc<Self>, root: &F, clock: &C)
    where
        F: Filesystem + Clone,
        C: Clock,
    {
        let mut damaged = BTreeSet::new();
        let (mut pause, mut last_problem) = (self.every, String::new());
        while self.wait(pause).is_ok() {
            let at = Arc::clone(self);
            let step = slowly(REST, move |time| at.wait(time));
            let result = self.check_all(root, &step, &mut damaged);
            if self.wait(Duration::ZERO).is_err() {
                return;
            }
            if let Err(error) = result {
                let problem = error.to_string();
                if problem != last_problem {
                    tracing::warn!(
                        problem,
                        "cannot look for damage in the messages on the disk"
                    );
                }
                (pause, last_problem) = (self.every / 24, problem);
            } else {
                let now = clock.now_unix_millis() / 1000;
                self.metrics.ended.store(now, Ordering::Relaxed);
                (pause, last_problem) = (self.every, String::new());
            }
        }
    }

    /// Looks at all logs in `root` once. The files with damage are in `damaged` after that.
    fn check_all<F: Filesystem + Clone>(
        &self,
        root: &F,
        step: &Step,
        damaged: &mut BTreeSet<String>,
    ) -> Result<(), StorageError> {
        let mut found = BTreeSet::new();
        let mut result = Ok(());
        for (path, dir) in find_logs(root.clone())? {
            let log = LogCheck::new(dir, Arc::clone(step));
            let checked = log.and_then(|log| self.check_log(&path, log, damaged, &mut found));
            // The other logs may be fine.
            result = result.and(checked);
        }
        result?;
        // The others were deleted.
        damaged.retain(|file| found.contains(file));
        self.count(damaged);
        Ok(())
    }

    fn check_log<F: Filesystem + Clone>(
        &self,
        path: &str,
        mut log: LogCheck<F>,
        damaged: &mut BTreeSet<String>,
        found: &mut BTreeSet<String>,
    ) -> Result<(), StorageError> {
        loop {
            let damage = log.next_damage()?;
            let Some(segment_id) = damage.first().map(|it| it.segment_id) else {
                return Ok(());
            };
            let wait = || self.wait(LOOK_AGAIN.min(self.every));
            let damage = certain_damage(&mut log, damage, wait)?;
            if damage.is_empty() {
                continue;
            }
            let file = path_of(path, segment_id);
            found.insert(file.clone());
            if damaged.insert(file.clone()) {
                self.count(damaged);
                let what: Vec<&str> = damage.iter().map(|it| it.what.as_str()).collect();
                let what = what.join(", ");
                tracing::error!(
                    file,
                    what,
                    "a file of this broker is damaged; docs/RECOVERY.md says what to do about it"
                );
            }
        }
    }

    fn count(&self, damaged: &BTreeSet<String>) {
        let count = damaged.len() as u64;
        self.metrics.damaged.store(count, Ordering::Relaxed);
    }

    /// Waits for so long. Fails as soon as this has to stop.
    fn wait(&self, time: Duration) -> io::Result<()> {
        let is_stopped = lock(&self.is_stopped);
        let result = self
            .stops
            .wait_timeout_while(is_stopped, time, |is_stopped| !*is_stopped);
        let (is_stopped, _) = result.unwrap_or_else(PoisonError::into_inner);
        if *is_stopped {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(())
    }
}

/// Lets a check take its time. After some work, `wait` gets the time to rest, which is `rest` times as long as the work has taken. It is also
/// called in between, without any time. If it fails, the check ends.
pub(crate) fn slowly(
    rest: u32,
    wait: impl Fn(Duration) -> io::Result<()> + Send + Sync + 'static,
) -> Step {
    let work = Mutex::new((Instant::now(), 0));
    Arc::new(move |bytes| {
        let (since, done) = &mut *lock(&work);
        *done += bytes;
        if *done < WORK_BYTES {
            return wait(Duration::ZERO);
        }
        wait(since.elapsed().min(MOST_WORK) * rest)?;
        (*since, *done) = (Instant::now(), 0);
        Ok(())
    })
}

/// What is certainly damaged of all this in one segment. The rest can be a message that is only half there yet, so this looks again after
/// `wait`.
pub(crate) fn certain_damage<F: Filesystem + Clone>(
    log: &mut LogCheck<F>,
    damage: Vec<Damage>,
    wait: impl FnOnce() -> io::Result<()>,
) -> Result<Vec<Damage>, StorageError> {
    let Some(last) = damage.iter().find(|it| it.can_be_unfinished()) else {
        return Ok(damage);
    };
    wait()?;
    let mut now = log.damage_in(last.segment_id)?;
    now.retain(|it| !it.can_be_unfinished() || it == last);
    Ok(now)
}

/// Where a segment is in the data directory. The root has the empty `log`.
pub(crate) fn path_of(log: &str, segment_id: u64) -> String {
    let name = segment_file_name(segment_id);
    if log.is_empty() {
        name
    } else {
        format!("{log}/{name}")
    }
}

/// A small file that is written again once a day, although nothing in it is new, could not be written.
pub(crate) fn warn_about_small_file(about: &str, error: &dyn fmt::Display) {
    tracing::warn!(
        about,
        %error,
        "a file that the broker writes again once a day could not be written"
    );
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests;
