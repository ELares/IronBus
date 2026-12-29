// SPDX-License-Identifier: MIT OR Apache-2.0
//! The dedicated fsync FLUSHER thread for the PIPELINED sync tier (#1040).
//!
//! On the pipelined tier (durability `sync` on a real-barrier backend,
//! [`crate::engine::Engine::commit_syncs_before_ack`]) the append actor no longer issues the
//! covering `fdatasync` inline: it STAGES the barrier ([`crate::engine::Engine::begin_async_commit`],
//! which drains the writer's pending bytes into the file and snapshots a ticket at the
//! dirty-at-sync-start boundary) and hands the shared active-segment fd to this thread, then
//! returns to appending. At most ONE job is ever outstanding (the request channel is bound 1 and
//! the actor's dispatch is depth-1 by construction, INV-3), so the previous fsync IS the batching
//! window: everything appended while it is in flight merges into the next ticket, dispatched the
//! instant the previous completes — self-clocking group commit, no timer.
//!
//! Ownership rules (single-writer preserved):
//! - The flusher owns ONLY the receiving half of the bounded job channel and the sending half of
//!   the unbounded completion channel, and NEVER touches `&mut` engine/log state. After each result
//!   it wakes the actor, which waits for commands.
//! - It only syncs the file that the actor writes to ([`SharedFile`]). If the actor finishes the segment meanwhile, its sync
//!   waits for this one, and fails, too, if this one has failed.
//! - Fault-injection control is automatic: the shared `Arc` IS the gated object, so a
//!   `FaultFs` sync gate / `set_fail_sync` governs the flusher's barrier exactly as it governed
//!   the inline one — the tests' interleaving control plane needs no new seam.
//!
//! This thread only has the default stream's log. Another one syncs those of all other streams, several at the same time
//! ([`spawn_named_flusher`], #1193).
//!
//! The barrier duration is measured on the WALL clock (`std::time::Instant`), off the engine's
//! deterministic clock seam: same precedent as the retired gather deadline — the sim drives the
//! `Engine` directly and never runs this thread.

use ironbus_storage::io::RandomAccessFile;
use ironbus_storage::shared_file::SharedFile;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Instant;

/// How many files are synced at the same time.
const MOST_AT_ONCE: usize = 16;

/// If a sync takes at least this long, several files are synced at the same time. For quick ones, starting the threads would
/// take longer than the syncs.
pub(crate) const SLOW_SYNC_NANOS: u64 = 200_000;

/// How the syncs of several files went.
#[derive(Debug, Default)]
pub(crate) struct Synced {
    /// Whether that of each file worked, in their order.
    pub(crate) results: Vec<io::Result<()>>,
    /// How long all of them took together.
    pub(crate) nanos: u64,
    /// How many came one after the other. The others ran at the same time.
    pub(crate) rounds: u64,
}

/// Syncs `files`. A disk can do several at the same time in about the time of one, so this does that if one takes long.
/// `sync_nanos` is how long the last one took.
pub(crate) fn sync_files<File: RandomAccessFile>(files: &[Arc<File>], sync_nanos: u64) -> Synced {
    let started = Instant::now();
    let threads = if sync_nanos < SLOW_SYNC_NANOS {
        1
    } else {
        files.len().clamp(1, MOST_AT_ONCE)
    };
    let results = if threads == 1 {
        files.iter().map(RandomAccessFile::sync_data).collect()
    } else {
        sync_at_once(files, threads)
    };
    Synced {
        results,
        nanos: nanos_since(started),
        rounds: files.len().div_ceil(threads) as u64,
    }
}

fn nanos_since(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Syncs `files` with so many threads. This one is one of them.
fn sync_at_once<File: RandomAccessFile>(
    files: &[Arc<File>],
    threads: usize,
) -> Vec<io::Result<()>> {
    let next = AtomicUsize::new(0);
    let sync_some = || {
        let mut done = Vec::new();
        loop {
            let at = next.fetch_add(1, Ordering::Relaxed);
            let Some(file) = files.get(at) else {
                return done;
            };
            done.push((at, file.sync_data()));
        }
    };
    let done = std::thread::scope(|scope| {
        let start = |_| {
            let thread = std::thread::Builder::new().name("ironbus-sync".to_string());
            // If the system does not give us a thread, the others do its part.
            thread.spawn_scoped(scope, sync_some).ok()
        };
        let helpers: Vec<_> = (1..threads).map_while(start).collect();
        let mut done = sync_some();
        for helper in helpers {
            done.extend(helper.join().unwrap_or_default());
        }
        done
    });
    // A file is only synced if a thread says so.
    let nobody = || {
        Err(io::Error::other(
            "the thread that syncs the file has failed",
        ))
    };
    let mut synced: Vec<_> = files.iter().map(|_| nobody()).collect();
    for (at, result) in done {
        synced[at] = result;
    }
    synced
}

/// One staged covering barrier for the flusher to issue (#1040): the shared active-segment fd and
/// the actor's dispatch sequence number (`done.seq` must round-trip so the actor can
/// `debug_assert` the depth-1 discipline, INV-3).
pub(crate) struct FlushJob<File> {
    /// The actor's dispatch sequence number, echoed back in [`SyncDone::seq`].
    pub(crate) seq: u64,
    /// The file of the segment that takes the messages ([`ironbus_storage::log::Log::prepare_async_sync`]). It does no harm if
    /// the segment is finished or deleted before the sync is over.
    pub(crate) file: Arc<SharedFile<File>>,
}

/// One RETURNED barrier (#1040): the echoed sequence number, the `fdatasync` result, and the
/// measured wall-clock barrier duration for the engine's fsync histograms.
pub(crate) struct SyncDone {
    /// Echo of [`FlushJob::seq`], asserted against the actor's one in-flight record (INV-3).
    pub(crate) seq: u64,
    /// The `fdatasync` result. `Err` is FATAL for the writer: the actor freezes it forever and
    /// fatal-fans every parked reply (INV-7) — a failed barrier is never retried (fsyncgate).
    pub(crate) result: std::io::Result<()>,
    /// Wall-clock duration of the barrier, in nanoseconds, for
    /// [`crate::engine::Engine::complete_async_commit`]'s histogram bookkeeping.
    pub(crate) fsync_nanos: u64,
}

/// Spawns the `ironbus-fsync-flusher` thread (#1040). It loops `recv -> sync_data -> send` until
/// the actor drops the job sender (every `run_actor` return path) or the actor is gone entirely
/// (the completion receiver dropped), then exits. The completion channel is UNBOUNDED, so the send
/// NEVER blocks: the flusher can never wedge behind a slow actor, and the actor can never miss a
/// completion. It calls `wake` after each result.
///
/// # Panics
/// Panics if the OS refuses to spawn the thread — a STARTUP step (the flusher is spawned once,
/// when the pipelined actor branch starts, before any command is processed), exactly the
/// [`crate::actor::spawn_actor`] precedent; the no-panic bar is for the library hot paths, which
/// never spawn.
pub(crate) fn spawn_flusher<File>(
    req_rx: Receiver<FlushJob<File>>,
    done_tx: Sender<SyncDone>,
    wake: impl Fn() + Send + 'static,
) -> JoinHandle<()>
where
    File: RandomAccessFile + 'static,
{
    let sync = |FlushJob { seq, file }: FlushJob<File>| {
        let started = Instant::now();
        let result = file.sync_data();
        SyncDone {
            seq,
            result,
            fsync_nanos: nanos_since(started),
        }
    };
    spawn("ironbus-fsync-flusher", req_rx, done_tx, wake, sync)
}

/// The files to sync, and how long one of them took the last time.
pub(crate) type NamedFlushJob<File> = (Vec<Arc<SharedFile<File>>>, u64);

/// Starts the thread that syncs the logs of named streams (#1193). It works as [`spawn_flusher`]'s.
pub(crate) fn spawn_named_flusher<File>(
    jobs: Receiver<NamedFlushJob<File>>,
    done: Sender<Synced>,
    wake: impl Fn() + Send + 'static,
) -> JoinHandle<()>
where
    File: RandomAccessFile + 'static,
{
    let sync = |(files, sync_nanos): NamedFlushJob<File>| sync_files(&files, sync_nanos);
    spawn("ironbus-named-flusher", jobs, done, wake, sync)
}

/// Starts a thread that does one job after the other. When one is done, it sends the result, and then calls `wake`.
fn spawn<Job: Send + 'static, Done: Send + 'static>(
    name: &str,
    jobs: Receiver<Job>,
    done_tx: Sender<Done>,
    wake: impl Fn() + Send + 'static,
    work: impl Fn(Job) -> Done + Send + 'static,
) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name(name.to_string())
        .spawn(move || {
            while let Ok(job) = jobs.recv() {
                if done_tx.send(work(job)).is_err() {
                    // The actor is gone (completion receiver dropped): nothing left to serve.
                    break;
                }
                wake();
            }
            // The actor dropped the job sender (clean exit) or the completion channel is gone:
            // the thread ends here and the actor's `join` reaps it.
        })
        .expect("the system starts a thread for syncs")
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_storage::fault::{FaultControl, FaultFs};
    use ironbus_storage::fs::{Filesystem, InMemoryFs};
    use std::time::Duration;

    const CONTENT: &[u8; 7] = b"content";

    fn name(number: usize) -> String {
        format!("{number:03}")
    }

    /// `count` files with a content that is not on the disk yet.
    fn files(count: usize) -> (Vec<Arc<impl RandomAccessFile>>, FaultControl, InMemoryFs) {
        let disk = InMemoryFs::new();
        let (fs, control) = FaultFs::new(disk.clone());
        let file = |number| {
            let file = fs.create_new(&name(number)).unwrap();
            file.write_all_at(CONTENT, 0).unwrap();
            Arc::new(file)
        };
        let files = (0..count).map(file).collect();
        fs.sync_dir().unwrap();
        (files, control, disk)
    }

    #[test]
    fn each_file_has_a_result_of_its_own() {
        for count in [0, 1, 5, MOST_AT_ONCE, 2 * MOST_AT_ONCE + 3] {
            for (sync_nanos, at_once) in [(0, 1), (SLOW_SYNC_NANOS, MOST_AT_ONCE)] {
                for broken in [0, 1, count / 2, count] {
                    let (files, control, disk) = files(count);
                    control.fail_change_on(broken as u64);
                    let result = sync_files(&files, sync_nanos);
                    let synced: Vec<_> = result.results.iter().map(Result::is_ok).collect();
                    let failures = synced.iter().filter(|synced| !**synced).count();
                    assert_eq!(failures, usize::from((1..=count).contains(&broken)));
                    assert_eq!(result.rounds, count.div_ceil(at_once) as u64);
                    // What is there after a power loss is what was synced.
                    disk.simulate_power_loss();
                    let is_there = |number| {
                        let mut content = [0; CONTENT.len()];
                        let file = disk.open(&name(number)).unwrap();
                        file.read_exact_at(&mut content, 0).is_ok() && content == *CONTENT
                    };
                    let expected: Vec<_> = (0..count).map(is_there).collect();
                    assert_eq!(synced, expected);
                }
            }
        }
    }

    /// For quick syncs, it would take longer to start the threads.
    #[test]
    fn only_slow_syncs_run_at_the_same_time() {
        let slow = (SLOW_SYNC_NANOS, true, Duration::from_secs(20));
        let quick = (SLOW_SYNC_NANOS - 1, false, Duration::from_millis(100));
        for (sync_nanos, together, patience) in [slow, quick] {
            let (files, control, _) = files(4);
            control.arm_sync_rendezvous(4);
            std::thread::scope(|scope| {
                let syncs = scope.spawn(|| sync_files(&files, sync_nanos));
                assert_eq!(control.wait_for_rendezvous_or_release(patience), together);
                let synced = syncs.join().unwrap();
                assert!(synced.results.iter().all(Result::is_ok));
            });
        }
    }
}
