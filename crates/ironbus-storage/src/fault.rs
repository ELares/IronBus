// SPDX-License-Identifier: MIT OR Apache-2.0
//! A deterministic fault-injecting wrapper over the storage seams, for testing the recovery
//! and freeze paths a healthy filesystem never exercises. Wrap an
//! [`InMemoryFs`](crate::fs::InMemoryFs) (or any [`Filesystem`]) in a [`FaultFs`], then arm a
//! fault through the shared [`FaultControl`]; the next matching operation fails deterministically
//! (no ambient randomness). It injects fsync failures (the fsyncgate / EIO mode), clean write
//! failures, one-shot torn (partial) writes, one-shot CHECKSUM FLIPS (#118: a covering write
//! succeeds but persists a bit-flipped byte, so a complete-but-corrupt record reaches the disk and a
//! later recovery reports the checksum mismatch, promoting the prior static bit-flip corpus to an
//! arming injector), short reads (a `read_at` returning fewer bytes than
//! asked while data remains), read errors (an injected `read_at` IO error), and a `sync_dir`
//! (directory-publish) failure: the rename-boundary analogue for IronBus, which uses no `rename`,
//! whose atomic-publish point is the `sync_dir` that makes a new segment's directory entry durable
//! (the seal / roll publish). A SEEDED fault scheduler that drives these same primitives from one
//! PRNG (so a whole crash workload is a pure function of one `u64` seed, replayable from the printed
//! seed) is the additive companion in [`sim`](crate::sim) (#384); this arming model stays for the
//! explicit, boundary-pinning tests. Page-cache reorder/drop of the unsynced tail (the power-loss
//! model where
//! only fsync'd bytes are guaranteed durable, #164) is modeled on the disk itself by
//! [`InMemoryFs::simulate_power_loss_reorder`](crate::fs::InMemoryFs::simulate_power_loss_reorder).

use crate::fs::Filesystem;
use crate::io::{DiskSpace, RandomAccessFile, Reservation};
use std::collections::BTreeMap;
use std::io;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

/// A shared handle for arming and disarming injected faults. Cloning shares the same state,
/// so a test can keep a handle while the [`FaultFs`] is moved into the engine under test.
#[derive(Clone, Debug, Default)]
pub struct FaultControl {
    fail_sync: Arc<AtomicBool>,
    fail_write: Arc<AtomicBool>,
    fail_read: Arc<AtomicBool>,
    torn_write_armed: Arc<AtomicBool>,
    torn_write_prefix: Arc<AtomicU64>,
    /// A one-shot CHECKSUM-FLIP injector (#118): while armed, the NEXT `write_all_at` whose byte
    /// range covers `checksum_flip_offset` persists the buffer with the byte at that absolute file
    /// offset XOR'd by one bit, then disarms. Unlike the torn write (which truncates), the write
    /// SUCCEEDS in full, so a complete-but-corrupt record reaches the disk: its body/trailer (or
    /// header) checksum no longer matches its bytes, so a later recovery DETECTS the corruption and
    /// reports it (a `CorruptRecordBody`/`CorruptRecordHeader` loss event), the durability-claim test
    /// vector the prior static bit-flip corpus could only model offline. It is the arming companion
    /// to `arm_torn_write` and `set_fail_sync`.
    checksum_flip_armed: Arc<AtomicBool>,
    /// The absolute file byte offset whose byte the armed checksum flip XORs by one bit. Meaningful
    /// only while `checksum_flip_armed` is set.
    checksum_flip_offset: Arc<AtomicU64>,
    /// A monotonic count of checksum flips that actually FIRED (a covering write persisted a flipped
    /// byte), so a test can assert the corruption was genuinely injected (no false pass where the
    /// armed offset was never written).
    checksum_flip_count: Arc<AtomicU64>,
    /// While non-zero, every `read_at` returns at most this many bytes (a short read). Zero
    /// disables it. The model never returns zero bytes while data remains (that would be a
    /// spurious EOF, not a short read), so the limit must be at least 1 to take effect.
    short_read_limit: Arc<AtomicU64>,
    /// A sync gate (#177): while CLOSED, every `sync_data`/`sync_all` BLOCKS until the gate is
    /// opened, modelling a stalled or degraded disk whose `fdatasync` hangs. Distinct from
    /// `fail_sync` (which returns an error): the gate STALLS the syncing thread without erroring, so
    /// a test can prove a stalled produce fsync on one producer does not block other connections'
    /// pings/acks (the actor + group-commit head-of-line removal), then release it and watch the
    /// produce complete. A waiter on the gate uses a condvar (no wall-clock sleep), so the test is
    /// deterministic.
    sync_gate: Arc<SyncGate>,
    /// A monotonic count of every `sync_data`/`sync_all` that ran (whether or not it was gated or
    /// failed), so a test can assert a batch of concurrent produces issued exactly ONE `fdatasync`
    /// (group commit), not N.
    sync_count: Arc<AtomicU64>,
    /// While armed, every `sync_dir` returns an injected IO error WITHOUT publishing the directory
    /// change. IronBus uses NO `rename`; its atomic-publish boundary is the `sync_dir` that makes a
    /// freshly created segment's directory entry durable (the seal / roll publish), the analogue of
    /// an atomic-swap rename. Failing it deterministically stops the process at that boundary so a
    /// test can assert recovery yields a consistent prefix BEFORE the publish is durable (#55).
    fail_sync_dir: Arc<AtomicBool>,
    /// A monotonic count of every `sync_dir` that ran (whether or not it failed), so a test can
    /// assert the directory-publish boundary was actually reached (no false pass).
    sync_dir_count: Arc<AtomicU64>,
    /// While non-zero, every `sync_dir` whose 1-based ordinal is AT OR ABOVE this threshold fails
    /// (the first `threshold - 1` succeed). `0` disables it. This lets a test commit one
    /// directory-publish boundary (the compaction commit point, #337) and then crash on a LATER one
    /// (a retire dir-fsync), so the crash window is precisely between the compacted-segment commit
    /// and the originals being durably removed.
    fail_sync_dir_after: Arc<AtomicU64>,
    /// A monotonic count of every `open` that ran, so a test can assert that a repeated read of one
    /// sealed segment opens it ONCE (the #808 reader cache), not once per read.
    open_count: Arc<AtomicU64>,
    /// Lets one `open` fail.
    open_failure: SingleFailure,
    /// Lets one `read_at` fail.
    read_failure: SingleFailure,
    /// Lets one operation fail that changes the disk.
    change_failure: SingleFailure,
    /// Lets one sync of a file fail.
    sync_failure: SingleFailure,
    /// A condvar gate the READ path waits on while closed — the read analogue of `sync_gate` (#809).
    /// Lets a test park a fetch-serve mid-read (in a positioned `read_at`) and then prove the server lock
    /// is NOT held during the serve (off-lock fetch-serve), without a wall-clock sleep.
    read_gate: Arc<SyncGate>,
    /// While non-zero, the next this-many `create_new` calls fail with a TRANSIENT injected IO error
    /// (decrementing on each, so a count of 1 fails exactly the next call), modelling an EMFILE/short
    /// ENOSPC at a segment-roll boundary. Lets a test prove a transient create fault DEFERS the roll
    /// rather than permanently freezing the writer (#867): arm 1, drive a roll, then assert a later
    /// append succeeds once the fault has cleared. `0` disables it.
    fail_create_new: Arc<AtomicU64>,
    /// A test-only fast-path flag (#823): `true` ONLY while a sync rendezvous is armed. A disarmed
    /// sync therefore pays a single atomic load (no lock) — the common case for every other fault
    /// test — before short-circuiting the rendezvous below.
    rendezvous_armed: Arc<AtomicBool>,
    /// The condvar-backed sync rendezvous used to PROVE the group-commit fdatasync fan-out (#823)
    /// runs its K per-fd barriers CONCURRENTLY rather than serially. See [`RendezvousGate`].
    rendezvous: Arc<RendezvousGate>,
    /// A monotonic count of every `remove` (segment unlink) that ran, so a test can assert a
    /// multi-segment unlink loop genuinely reached the Nth removal (no false pass).
    remove_count: Arc<AtomicU64>,
    /// While non-zero, the `remove` whose 1-based ordinal EQUALS this threshold fails with an
    /// injected IO error WITHOUT unlinking; every other `remove` (before and after) succeeds. `0`
    /// disables it. This models a real-FS crash mid-multi-segment unlink loop firing on one specific
    /// removal, so a test can prove `truncate_to` unlinks the last segments HIGHEST-id-first: the
    /// order that leaves a contiguous, always-openable prefix at every crash point (#873).
    fail_remove_on: Arc<AtomicU64>,
    /// The name of a file that cannot be deleted, in whatever directory it is.
    undeletable: Arc<Mutex<Option<String>>>,
    /// How many bytes have been read.
    read_bytes: Arc<AtomicU64>,
    /// How many bytes the largest single read has taken.
    largest_read: Arc<AtomicU64>,
    /// How many operations that change the disk have been tried.
    change_count: Arc<AtomicU64>,
    /// While non-zero, every such operation whose 1-based ordinal is at or above this threshold fails.
    stop_at: Arc<AtomicU64>,
    /// What [`Filesystem::must_be_whole`] says.
    must_be_whole: Arc<AtomicBool>,
    /// See [`FaultControl::found_damage`].
    found_damage: Arc<Mutex<Vec<String>>>,
    is_unreadable: Arc<AtomicBool>,
    /// See [`FaultControl::set_unreadable_bytes`].
    unreadable_bytes: Arc<Mutex<Option<BadBytes>>>,
    /// See [`FaultControl::set_cached`].
    cached: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
}

/// The name of a file, and the bytes of it that the disk cannot read.
type BadBytes = (String, Range<u64>);

/// Lets one call out of many fail.
#[derive(Clone, Debug, Default)]
struct SingleFailure {
    /// How many calls there still are until the one that fails, itself included. After that, and if none is to
    /// fail, it is not positive.
    calls_left: Arc<AtomicI64>,
}

impl SingleFailure {
    fn arm(&self, ordinal: u64) {
        let calls = i64::try_from(ordinal).unwrap_or(i64::MAX);
        self.calls_left.store(calls, Ordering::SeqCst);
    }

    fn is_armed(&self) -> bool {
        self.calls_left.load(Ordering::SeqCst) > 0
    }

    /// Counts a call, and says whether it is the one that fails.
    fn is_now(&self) -> bool {
        self.calls_left.fetch_sub(1, Ordering::SeqCst) == 1
    }
}

/// A condvar-backed gate the sync path waits on while closed (#177): `open` starts open (syncs pass),
/// `close` makes the next sync block until `open` is called again. A blocked sync also signals it has
/// ENTERED the gate (so a test can wait for the producer to be parked mid-fsync before proving other
/// connections still make progress), all without a wall-clock sleep.
#[derive(Debug)]
struct SyncGate {
    /// `(open, entered_count)`: `open` is whether a waiting sync may proceed; `entered_count` counts
    /// how many syncs have reached the gate while it was closed (for a test to await arrival).
    state: Mutex<(bool, u64)>,
    cv: Condvar,
}

impl Default for SyncGate {
    fn default() -> Self {
        SyncGate {
            state: Mutex::new((true, 0)),
            cv: Condvar::new(),
        }
    }
}

/// A test-only rendezvous latch (#823) that PROVES the group-commit fdatasync fan-out runs its `K`
/// per-fd barriers CONCURRENTLY rather than serially. While armed (`width > 0`), every
/// `sync_data`/`sync_all` entry JOINS the rendezvous: it bumps `entered`, wakes waiters, and BLOCKS
/// until either `entered` reaches `width` (all `width` barriers are inside their `fdatasync` AT THE
/// SAME TIME — the overlap #823 promises, which latches the sticky `reached` proof) or `release` is
/// set (the test's bounded deadline elapsed, so a SERIALIZED fan-out — which can never get more than
/// one barrier inside at once — drains instead of hanging forever). Everything is condvar-based; the
/// syncing threads never wall-clock-sleep, so the check is deterministic.
#[derive(Debug, Default)]
struct RendezvousGate {
    state: Mutex<RendezvousState>,
    cv: Condvar,
}

/// The mutable state behind a [`RendezvousGate`].
#[derive(Debug, Default)]
struct RendezvousState {
    /// The rendezvous width: how many barriers must be inside a `fdatasync` at once before the group
    /// is released. `0` disarms the rendezvous (entries pass straight through).
    width: usize,
    /// How many syncs are CURRENTLY inside the rendezvous (bumped on entry, dropped on exit). A
    /// serial fan-out never gets this above 1, because the sole in-flight barrier holds the shared
    /// work-queue lock and no sibling can even reach its `sync_data`.
    entered: usize,
    /// Sticky proof that `entered` reached `width` at least once — i.e. the barriers genuinely
    /// overlapped. This is the assertion the overlap test reads.
    reached: bool,
    /// Force-drain: once the test's deadline sets this, every parked (or subsequently entering) sync
    /// passes straight through, so a serialized fan-out RETURNS instead of hanging the test forever.
    release: bool,
}

impl FaultControl {
    /// Lets only the first `changes` operations succeed that change the disk, and none after them, as if the
    /// process had been killed there.
    pub fn stop_after(&self, changes: u64) {
        self.stop_at.store(changes + 1, Ordering::SeqCst);
    }

    /// Sets what [`Filesystem::must_be_whole`] says from now on, unless the wrapped files must be whole anyway.
    pub fn set_must_be_whole(&self, must_be_whole: bool) {
        self.must_be_whole.store(must_be_whole, Ordering::SeqCst);
    }

    /// What was given to [`Filesystem::found_damage`] so far, whether the files had to be whole or not.
    #[must_use]
    pub fn found_damage(&self) -> Vec<String> {
        let found = self.found_damage.lock();
        found.unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// How many operations that change the disk have been tried so far.
    #[must_use]
    pub fn change_count(&self) -> u64 {
        self.change_count.load(Ordering::SeqCst)
    }

    /// Counts an operation that changes the disk, and fails if that is to be prevented.
    fn change(&self) -> io::Result<()> {
        let ordinal = self.change_count.fetch_add(1, Ordering::SeqCst) + 1;
        let stop_at = self.stop_at.load(Ordering::SeqCst);
        if stop_at != 0 && ordinal >= stop_at {
            return Err(io::Error::other("injected fault: the process has stopped"));
        }
        if self.change_failure.is_now() {
            return Err(io::Error::other("injected fault: a change failed"));
        }
        Ok(())
    }

    /// Arms (or disarms) sync failure: while armed, every `sync_data` and `sync_all` on any
    /// file of the owning [`FaultFs`] returns an injected IO error instead of flushing.
    pub fn set_fail_sync(&self, fail: bool) {
        self.fail_sync.store(fail, Ordering::SeqCst);
    }

    /// Arms (or disarms) write failure: while armed, every `write_all_at` returns an injected
    /// IO error WITHOUT writing any bytes, modelling a write that fails cleanly.
    pub fn set_fail_write(&self, fail: bool) {
        self.fail_write.store(fail, Ordering::SeqCst);
    }

    /// Arms (or disarms) read failure: while armed, every `read_at` returns an injected IO error
    /// instead of reading, modelling a read that hits a bad block.
    pub fn set_fail_read(&self, fail: bool) {
        self.fail_read.store(fail, Ordering::SeqCst);
    }

    /// While this is set, every read gets the error of a disk that cannot read a sector any more.
    pub fn set_unreadable(&self, is_unreadable: bool) {
        self.is_unreadable.store(is_unreadable, Ordering::SeqCst);
    }

    /// The disk cannot read these bytes any more in a file with this name, whatever directory it is in. This ends when somebody writes over
    /// all of them.
    pub fn set_unreadable_bytes(&self, name: &str, bytes: Range<u64>) {
        *self.unreadable_bytes() = Some((name.to_owned(), bytes));
    }

    /// The system still has this content of a file with this name in its memory, whatever the disk has made of it. So everybody reads that,
    /// until somebody calls [`RandomAccessFile::forget_cached`]. What is written meanwhile only goes to the disk.
    pub fn set_cached(&self, name: &str, content: Vec<u8>) {
        self.cached().insert(name.to_owned(), content);
    }

    fn cached(&self) -> MutexGuard<'_, BTreeMap<String, Vec<u8>>> {
        self.cached.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn unreadable_bytes(&self) -> MutexGuard<'_, Option<BadBytes>> {
        let bytes = self.unreadable_bytes.lock();
        bytes.unwrap_or_else(PoisonError::into_inner)
    }

    /// Fails if the disk cannot do this with some of these bytes, see [`FaultControl::set_unreadable_bytes`].
    fn check_bytes(&self, name: &str, bytes: &Range<u64>, is_write: bool) -> io::Result<()> {
        let mut unreadable = self.unreadable_bytes();
        let is_hit =
            |(file, bad): &BadBytes| file == name && bad.start < bytes.end && bytes.start < bad.end;
        let Some((_, bad)) = unreadable.as_ref().filter(|it| is_hit(it)) else {
            return Ok(());
        };
        if is_write && bytes.start <= bad.start && bad.end <= bytes.end {
            *unreadable = None;
            return Ok(());
        }
        Err(io::Error::from_raw_os_error(5))
    }

    /// Arms (or disarms) directory-publish failure: while armed, every `sync_dir` returns an
    /// injected IO error WITHOUT making the directory change durable. This is the rename-boundary
    /// analogue for IronBus, which uses no `rename`: the `sync_dir` that publishes a new segment's
    /// directory entry (the seal / atomic-swap publish point) is the boundary, and failing it stops
    /// the process there so a test can prove recovery yields a consistent prefix before the publish
    /// committed (#55).
    pub fn set_fail_sync_dir(&self, fail: bool) {
        self.fail_sync_dir.store(fail, Ordering::SeqCst);
    }

    /// The number of `sync_dir` calls that have run, so a test can assert the directory-publish
    /// (rename-analogue) boundary was actually reached and a crash injected there is not a false
    /// pass (the boundary was genuinely crossed).
    #[must_use]
    pub fn sync_dir_count(&self) -> u64 {
        self.sync_dir_count.load(Ordering::SeqCst)
    }

    /// Arms a THRESHOLD `sync_dir` failure (#337): once `threshold` is non-zero, the `threshold`-th
    /// `sync_dir` and every one after it fails, while the first `threshold - 1` succeed. Used to
    /// crash a compaction precisely AFTER the commit-point dir-fsync but DURING the retire dir-fsync,
    /// so a test can prove the durable compacted segment wins and the still-present originals are
    /// dropped, with no record lost or doubled. `0` disables it. Counts the CURRENT `sync_dir_count`
    /// as the baseline, so call it just before the pass.
    pub fn fail_sync_dir_after(&self, threshold: u64) {
        self.fail_sync_dir_after.store(threshold, Ordering::SeqCst);
    }

    fn sync_dir_should_fail(&self) -> bool {
        if self.fail_sync_dir.load(Ordering::SeqCst) {
            return true;
        }
        let threshold = self.fail_sync_dir_after.load(Ordering::SeqCst);
        threshold != 0 && self.sync_dir_count.load(Ordering::SeqCst) >= threshold
    }

    /// Arms a single-shot `remove` (segment unlink) failure on the `ordinal`-th removal (#873): the
    /// `ordinal`-th `remove` since arming fails WITHOUT unlinking, while every removal before and
    /// after it succeeds. Used to crash a `truncate_to` (or `reap`) mid-multi-segment unlink loop on
    /// one exact segment, so a test can prove the surviving segments are always a contiguous,
    /// openable prefix. `0` disables it. Counts the CURRENT `remove_count` as the baseline, so call
    /// it just before the pass under test.
    pub fn fail_remove_on(&self, ordinal: u64) {
        let base = self.remove_count.load(Ordering::SeqCst);
        // Store the ABSOLUTE ordinal (baseline + relative), so the check below is a plain equality
        // against the running count regardless of how many removals ran before arming.
        self.fail_remove_on.store(
            if ordinal == 0 { 0 } else { base + ordinal },
            Ordering::SeqCst,
        );
    }

    /// The number of `remove` (unlink) calls that have run, so a test can assert the unlink loop
    /// genuinely reached the Nth removal and a crash injected there is not a false pass.
    #[must_use]
    pub fn remove_count(&self) -> u64 {
        self.remove_count.load(Ordering::SeqCst)
    }

    /// Lets every `remove` of a file called `name` fail, as if another program held it. `None` ends that.
    pub fn set_undeletable(&self, name: Option<&str>) {
        let mut undeletable = self
            .undeletable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *undeletable = name.map(str::to_string);
    }

    fn is_undeletable(&self, name: &str) -> bool {
        let undeletable = self
            .undeletable
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        undeletable.as_deref() == Some(name)
    }

    fn remove_should_fail(&self) -> bool {
        let target = self.fail_remove_on.load(Ordering::SeqCst);
        // `remove_count` is bumped BEFORE this check (see the `remove` impl), so equality fires on
        // exactly the target ordinal's own call.
        target != 0 && self.remove_count.load(Ordering::SeqCst) == target
    }

    /// Arms a TRANSIENT `create_new` failure (#867): the next `count` calls to `create_new` fail with
    /// an injected IO error, then it self-clears. Models a momentary EMFILE / short ENOSPC at a
    /// segment-roll boundary so a test can prove the roll DEFERS (the writer stays resumable) instead
    /// of permanently freezing. `0` disables it.
    pub fn fail_create_new(&self, count: u64) {
        self.fail_create_new.store(count, Ordering::SeqCst);
    }

    /// `true` (consuming one armed failure) if this `create_new` should fail. A no-op returning
    /// `false` once the armed count is exhausted.
    fn create_new_should_fail(&self) -> bool {
        loop {
            let n = self.fail_create_new.load(Ordering::SeqCst);
            if n == 0 {
                return false;
            }
            if self
                .fail_create_new
                .compare_exchange(n, n - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return true;
            }
        }
    }

    fn record_sync_dir(&self) {
        self.sync_dir_count.fetch_add(1, Ordering::SeqCst);
    }

    /// A monotonic count of every `open` that has run, so a test can assert the #808 reader cache opens a
    /// sealed segment ONCE across many reads (and re-opens after a roll/reap drops the old snapshot).
    #[must_use]
    pub fn open_count(&self) -> u64 {
        self.open_count.load(Ordering::SeqCst)
    }

    /// How many bytes have been read from all files so far.
    #[must_use]
    pub fn read_bytes(&self) -> u64 {
        self.read_bytes.load(Ordering::SeqCst)
    }

    /// How many bytes the largest single read has taken since this was called last.
    #[must_use]
    pub fn take_largest_read(&self) -> u64 {
        self.largest_read.swap(0, Ordering::SeqCst)
    }

    fn record_open(&self) {
        self.open_count.fetch_add(1, Ordering::SeqCst);
    }

    /// Lets the `ordinal`-th `open` of an existing file from now on fail once, as if there were no file handle
    /// left for it. `0` disables it.
    pub fn fail_open_on(&self, ordinal: u64) {
        self.open_failure.arm(ordinal);
    }

    /// Lets the `ordinal`-th `read_at` from now on fail once. `0` disables it.
    pub fn fail_read_on(&self, ordinal: u64) {
        self.read_failure.arm(ordinal);
    }

    /// Lets the `ordinal`-th operation from now on fail once, without any effect, out of those that change the
    /// disk. `0` disables it.
    pub fn fail_change_on(&self, ordinal: u64) {
        self.change_failure.arm(ordinal);
    }

    /// Lets the `ordinal`-th sync of a file from now on fail once. `0` disables it. One that waits at the gate counts when it
    /// goes on.
    pub fn fail_sync_on(&self, ordinal: u64) {
        self.sync_failure.arm(ordinal);
    }

    /// Whether the failure that [`fail_open_on`](FaultControl::fail_open_on),
    /// [`fail_read_on`](FaultControl::fail_read_on) or [`fail_change_on`](FaultControl::fail_change_on) has
    /// asked for is still to come.
    #[must_use]
    pub fn is_failure_pending(&self) -> bool {
        self.open_failure.is_armed()
            || self.read_failure.is_armed()
            || self.change_failure.is_armed()
            || self.sync_failure.is_armed()
    }

    /// Arms (or disarms) short reads: while `limit` is non-zero, every `read_at` returns at most
    /// `limit` bytes even when more are available, so a caller that does not loop over a partial
    /// read is exposed. `0` disables it. A short read never returns zero bytes while data remains
    /// (that would be a spurious EOF), so a `limit` of `0` simply means "off".
    pub fn set_short_read(&self, limit: u64) {
        self.short_read_limit.store(limit, Ordering::SeqCst);
    }

    /// Arms a one-shot torn write: the NEXT `write_all_at` persists only the first
    /// `prefix_len` bytes of its buffer (clamped to the buffer length), then returns an
    /// injected IO error, modelling a write interrupted mid-record by a crash. It fires once
    /// and disarms; the partial bytes remain on disk for recovery to find and truncate.
    pub fn arm_torn_write(&self, prefix_len: u64) {
        self.torn_write_prefix.store(prefix_len, Ordering::SeqCst);
        self.torn_write_armed.store(true, Ordering::SeqCst);
    }

    /// Arms a one-shot CHECKSUM FLIP at the given ABSOLUTE file byte offset (#118): the NEXT
    /// `write_all_at` whose byte range `[offset, offset + len)` COVERS `flip_offset` persists its
    /// buffer with the single byte at `flip_offset` XOR'd by `0x01` (one bit), then disarms. The
    /// write SUCCEEDS (no error), so a complete-but-corrupt record lands on disk; on a later
    /// recovery its checksum mismatch is detected and reported as a corruption loss event, the
    /// power-loss / bit-rot test vector. If the armed offset is never written, the flip never fires
    /// (and `checksum_flip_count` stays zero, so a test can prove it did not silently miss).
    pub fn arm_checksum_flip(&self, flip_offset: u64) {
        self.checksum_flip_offset
            .store(flip_offset, Ordering::SeqCst);
        self.checksum_flip_armed.store(true, Ordering::SeqCst);
    }

    /// The number of checksum flips that have FIRED (a covering write persisted a flipped byte), so
    /// a test can assert the corruption was genuinely injected rather than silently missed.
    #[must_use]
    pub fn checksum_flip_count(&self) -> u64 {
        self.checksum_flip_count.load(Ordering::SeqCst)
    }

    /// If a checksum flip is armed AND its offset falls within `[write_offset, write_offset + len)`,
    /// consume it (one-shot), record that it fired, and return the IN-BUFFER index of the byte to
    /// flip. Returns `None` when no flip is armed or the armed offset is outside this write (so the
    /// next covering write takes it instead).
    fn take_checksum_flip(&self, write_offset: u64, len: usize) -> Option<usize> {
        if !self.checksum_flip_armed.load(Ordering::SeqCst) {
            return None;
        }
        let flip = self.checksum_flip_offset.load(Ordering::SeqCst);
        let end = write_offset.saturating_add(len as u64);
        if flip < write_offset || flip >= end {
            // The armed offset is not in this write; leave it armed for a covering write.
            return None;
        }
        // Disarm (one-shot) and count the fired flip.
        self.checksum_flip_armed.store(false, Ordering::SeqCst);
        self.checksum_flip_count.fetch_add(1, Ordering::SeqCst);
        usize::try_from(flip - write_offset).ok()
    }

    /// Closes the sync gate (#177): the NEXT `sync_data`/`sync_all` blocks until [`open_sync_gate`]
    /// is called, modelling a stalled disk whose `fdatasync` hangs. Already-passed syncs are
    /// unaffected; only syncs that reach the gate while it is closed park.
    ///
    /// [`open_sync_gate`]: FaultControl::open_sync_gate
    pub fn close_sync_gate(&self) {
        let mut state = self
            .sync_gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.0 = false;
    }

    /// Opens the sync gate, releasing any parked sync and letting later syncs pass straight through.
    pub fn open_sync_gate(&self) {
        let mut state = self
            .sync_gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.0 = true;
        self.sync_gate.cv.notify_all();
    }

    /// Blocks (on the condvar, no wall-clock sleep) until at least `n` syncs have ENTERED the closed
    /// gate, so a test can deterministically wait for a producer to be parked mid-fsync before
    /// asserting other connections still make progress. Returns immediately if already reached.
    pub fn wait_for_sync_gate_entered(&self, n: u64) {
        let mut state = self
            .sync_gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while state.1 < n {
            state = self
                .sync_gate
                .cv
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// The number of `sync_data`/`sync_all` calls that have run, so a test can assert a batch of
    /// concurrent produces issued exactly ONE `fdatasync` (group commit), not one per produce.
    #[must_use]
    pub fn sync_count(&self) -> u64 {
        self.sync_count.load(Ordering::SeqCst)
    }

    /// Arms the sync rendezvous (#823) to `width`: while armed, every `sync_data`/`sync_all` entry
    /// joins a rendezvous of `width` participants (see [`RendezvousGate`]) so the group-commit
    /// fdatasync fan-out overlap test can PROVE `width` barriers were inside their `fdatasync` at the
    /// same time. Pass `0` to disarm. Arm this ONLY immediately before the fan-out under test, so no
    /// unrelated sync (segment creation, an earlier flush) joins the rendezvous by accident.
    pub fn arm_sync_rendezvous(&self, width: usize) {
        let mut st = self
            .rendezvous
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        st.width = width;
        st.entered = 0;
        st.reached = false;
        st.release = false;
        // The fast-path flag: a disarmed sync (`width == 0`) short-circuits on one atomic load.
        self.rendezvous_armed.store(width != 0, Ordering::SeqCst);
        // Wake anything left parked from a prior group so it cannot wedge a later one.
        self.rendezvous.cv.notify_all();
    }

    /// Blocks (on the condvar, bounded by `timeout`, no busy-wait) until the armed sync rendezvous is
    /// REACHED — all `width` barriers were inside their `fdatasync` simultaneously — then force-drains
    /// the gate so any still-parked syncs proceed and the fan-out can return. Returns whether the
    /// rendezvous was reached within the deadline: `true` PROVES the barriers overlapped (a concurrent
    /// fan-out); `false` means the fan-out serialized (only ever one barrier inside at once) and the
    /// deadline elapsed. The unconditional force-drain guarantees the caller never hangs on a serial
    /// fan-out — it fails the assertion instead.
    #[must_use]
    pub fn wait_for_rendezvous_or_release(&self, timeout: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let mut st = self
            .rendezvous
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while !st.reached {
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                break;
            };
            let (guard, _timed_out) = self
                .rendezvous
                .cv
                .wait_timeout(st, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st = guard;
        }
        let reached = st.reached;
        // Force-drain unconditionally: a serial fan-out is still parked (or about to enter) and must
        // proceed so the fan-out returns and the test can join it and assert (rather than hang).
        st.release = true;
        self.rendezvous.cv.notify_all();
        reached
    }

    /// Closes the READ gate (#809): the NEXT positioned `read_at` blocks until [`open_read_gate`], so a
    /// test can park a fetch-serve mid-read. Already-passed reads are unaffected.
    ///
    /// [`open_read_gate`]: FaultControl::open_read_gate
    pub fn close_read_gate(&self) {
        let mut state = self
            .read_gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.0 = false;
    }

    /// Opens the READ gate, releasing any parked read and letting later reads pass straight through.
    pub fn open_read_gate(&self) {
        let mut state = self
            .read_gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.0 = true;
        self.read_gate.cv.notify_all();
    }

    /// Blocks (on the condvar, no wall-clock sleep) until at least `n` reads have ENTERED the closed read
    /// gate, so a test can deterministically wait for a fetch-serve to be parked mid-read.
    pub fn wait_for_read_gate_entered(&self, n: u64) {
        let mut state = self
            .read_gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while state.1 < n {
            state = self
                .read_gate
                .cv
                .wait(state)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Parks the calling read on the condvar if the read gate is closed, bumping the entered-count (and
    /// notifying waiters) so [`wait_for_read_gate_entered`] can observe the stall. No wall-clock sleep.
    ///
    /// [`wait_for_read_gate_entered`]: FaultControl::wait_for_read_gate_entered
    fn enter_read_gate(&self) {
        let mut state = self
            .read_gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.0 {
            state.1 = state.1.saturating_add(1);
            self.read_gate.cv.notify_all();
            while !state.0 {
                state = self
                    .read_gate
                    .cv
                    .wait(state)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
    }

    /// Records that a sync ran and, if the gate is closed, parks the calling thread on the condvar
    /// until the gate is opened. The entered-count is bumped (and waiters notified) when a sync
    /// parks, so [`wait_for_sync_gate_entered`] can observe the stall. No wall-clock sleep.
    ///
    /// [`wait_for_sync_gate_entered`]: FaultControl::wait_for_sync_gate_entered
    fn enter_sync_gate(&self) {
        self.sync_count.fetch_add(1, Ordering::SeqCst);
        let mut state = self
            .sync_gate
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.0 {
            // Mark arrival and wake any test waiting for the producer to be parked mid-fsync.
            state.1 = state.1.saturating_add(1);
            self.sync_gate.cv.notify_all();
            while !state.0 {
                state = self
                    .sync_gate
                    .cv
                    .wait(state)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
    }

    /// The rendezvous hook (#823) at the top of the data-sync path: if a sync rendezvous is armed,
    /// join it. Bumps `entered`, wakes waiters, and BLOCKS until `entered` reaches `width` (all
    /// barriers inside a `fdatasync` at once — latches `reached`) or the test force-releases the gate.
    /// Disarmed, it is a single atomic load and returns. A serialized fan-out never gets `entered`
    /// above 1 (the sole in-flight barrier holds the shared work-queue lock, so no sibling can reach
    /// here), so `reached` stays false and the overlap test fails.
    fn enter_sync_rendezvous(&self) {
        if !self.rendezvous_armed.load(Ordering::SeqCst) {
            return;
        }
        let mut st = self
            .rendezvous
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if st.width == 0 {
            return;
        }
        st.entered = st.entered.saturating_add(1);
        if st.entered >= st.width {
            st.reached = true;
        }
        self.rendezvous.cv.notify_all();
        while !st.reached && !st.release {
            st = self
                .rendezvous
                .cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        st.entered = st.entered.saturating_sub(1);
    }

    fn sync_should_fail(&self) -> bool {
        self.fail_sync.load(Ordering::SeqCst) || self.sync_failure.is_now()
    }

    fn write_should_fail(&self) -> bool {
        self.fail_write.load(Ordering::SeqCst)
    }

    fn read_should_fail(&self) -> bool {
        self.fail_read.load(Ordering::SeqCst) || self.read_failure.is_now()
    }

    fn short_read_limit(&self) -> u64 {
        self.short_read_limit.load(Ordering::SeqCst)
    }

    /// If a torn write is armed, consume it (one-shot) and return its byte prefix.
    fn take_torn_write(&self) -> Option<u64> {
        if self.torn_write_armed.swap(false, Ordering::SeqCst) {
            Some(self.torn_write_prefix.load(Ordering::SeqCst))
        } else {
            None
        }
    }

    /// The seeded-schedule constructor (#384): pairs a fresh [`FaultControl`] with a
    /// [`FaultSchedule`](crate::sim::FaultSchedule) whose single seeded PRNG drives every fault
    /// decision (which op class faults, and which fault), so a whole crash workload is a pure
    /// function of `seed` and replays from the printed seed alone. This is the additive,
    /// seed-driven companion to the explicit arming methods above (which the boundary-pinning tests
    /// keep using): nothing here injects a fault on its own. A caller drives the schedule
    /// ([`FaultSchedule::decide`](crate::sim::FaultSchedule::decide)) per op the recovery path
    /// performs and arms the returned [`FaultKind`](crate::sim::FaultKind) on the control via
    /// [`FaultSchedule::apply_to`](crate::sim::FaultSchedule::apply_to). The fault MECHANICS stay
    /// in this module; only the seeded CHOICE lives in [`sim`](crate::sim).
    #[must_use]
    pub fn seeded_schedule(
        seed: u64,
        probs: crate::sim::FaultProbabilities,
    ) -> (FaultControl, crate::sim::FaultSchedule) {
        (
            FaultControl::default(),
            crate::sim::FaultSchedule::new(seed, probs),
        )
    }

    /// Disarms every transient fault (sync, write, read, short-read), so a test can apply one
    /// seeded decision, exercise it, then reset before the next op or before inspecting the
    /// recovered state under a clean filesystem. The one-shot torn write and checksum flip
    /// self-disarm when they fire, so they need no reset here; the sync gate is left untouched (it
    /// is not part of the seeded schedule).
    pub fn disarm_transient_faults(&self) {
        self.set_fail_sync(false);
        self.fail_sync_on(0);
        self.set_fail_write(false);
        self.set_fail_read(false);
        self.set_short_read(0);
        self.set_fail_sync_dir(false);
        self.fail_create_new(0);
        self.fail_open_on(0);
        self.fail_read_on(0);
        // Consume any still-armed one-shot torn write so it cannot fire on a later op.
        let _ = self.take_torn_write();
    }
}

/// A [`Filesystem`] that wraps another and hands out [`FaultFile`]s sharing one
/// [`FaultControl`]. Directory operations delegate unchanged; only the files can fault.
///
/// `Clone` (when the inner fs is `Clone`) clones the inner filesystem and SHARES the one
/// [`FaultControl`] (its state is `Arc`-backed): every clone faults and counts against the same
/// control, so a [`StreamSet`](crate::streamset::StreamSet) — which clones the fs to root each
/// stream's [`Log`] — observes one consistent fault/count surface across all its streams. This is
/// what a cross-stream group-commit test needs: one `sync_count()` aggregating every stream's fd.
#[derive(Clone, Debug)]
pub struct FaultFs<F> {
    inner: F,
    control: FaultControl,
}

impl<F: Filesystem> FaultFs<F> {
    /// Wraps `inner`, returning the fault filesystem and a [`FaultControl`] to arm faults.
    #[must_use]
    pub fn new(inner: F) -> (FaultFs<F>, FaultControl) {
        let control = FaultControl::default();
        (
            FaultFs {
                inner,
                control: control.clone(),
            },
            control,
        )
    }

    /// Wraps `inner` with an EXISTING [`FaultControl`], for the seeded-schedule path where the
    /// control is created first (via [`FaultControl::seeded_schedule`]) and shared with the
    /// schedule that drives it. The returned [`FaultFs`] arms its faults from that same control.
    #[must_use]
    pub fn with_control(inner: F, control: FaultControl) -> FaultFs<F> {
        FaultFs { inner, control }
    }

    /// Consumes the fault layer and returns the wrapped filesystem, so a test can reopen the
    /// underlying disk cleanly (with no fault layer) after a faulted run, exactly as a real reopen
    /// would. The fault layer holds no state of its own beyond the shared [`FaultControl`], so
    /// nothing is lost by unwrapping it.
    #[must_use]
    pub fn into_inner(self) -> F {
        self.inner
    }

    /// Borrows the wrapped filesystem, so a test can reach through the fault layer to the
    /// underlying disk: for example to drive `simulate_power_loss` on an
    /// [`InMemoryFs`](crate::fs::InMemoryFs) after arming a fault, or to inspect its durable
    /// image. The fault layer holds no state of its own beyond the shared [`FaultControl`].
    #[must_use]
    pub fn inner(&self) -> &F {
        &self.inner
    }
}

impl<F: Filesystem> Filesystem for FaultFs<F> {
    type File = FaultFile<F::File>;

    fn open(&self, name: &str) -> io::Result<Self::File> {
        let file = self.inner.open(name)?;
        if self.control.open_failure.is_now() {
            return Err(io::Error::other("injected fault: open failed"));
        }
        // Count only a SUCCESSFUL open, so an open-count assertion measures real fd opens (#808).
        self.control.record_open();
        Ok(FaultFile {
            inner: file,
            name: name.to_owned(),
            control: self.control.clone(),
        })
    }

    fn create_new(&self, name: &str) -> io::Result<Self::File> {
        self.control.change()?;
        // A transient create fault (#867): fail BEFORE delegating, so no partial file is left behind,
        // modelling EMFILE/short-ENOSPC where the inode is never created.
        if self.control.create_new_should_fail() {
            return Err(io::Error::other(
                "injected transient create_new fault (#867)",
            ));
        }
        Ok(FaultFile {
            inner: self.inner.create_new(name)?,
            name: name.to_owned(),
            control: self.control.clone(),
        })
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.control.change()?;
        // Count the unlink BEFORE the fault check so a threshold arm fires on the exact Nth removal,
        // then, if that ordinal is armed, fail WITHOUT unlinking — the mid-loop crash point a
        // multi-segment `truncate_to`/`reap` unlink must degrade to a contiguous prefix across (#873).
        self.control.remove_count.fetch_add(1, Ordering::SeqCst);
        if self.control.remove_should_fail() || self.control.is_undeletable(name) {
            return Err(io::Error::other(
                "injected fault: remove (segment unlink) failed",
            ));
        }
        self.inner.remove(name)
    }

    fn list(&self) -> io::Result<Vec<String>> {
        self.inner.list()
    }

    fn exists(&self, name: &str) -> io::Result<bool> {
        self.inner.exists(name)
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.control.change()?;
        // Count the directory-publish boundary so a test can assert it was reached, then, if armed,
        // fail it WITHOUT publishing: the rename-analogue crash point (#55). IronBus uses no
        // `rename`; the `sync_dir` that makes a new segment's directory entry durable is its
        // atomic-publish boundary, so a fault here stops the process exactly before the publish
        // commits, and recovery must still yield a consistent prefix.
        self.control.record_sync_dir();
        if self.control.sync_dir_should_fail() {
            return Err(io::Error::other(
                "injected fault: sync_dir (directory publish) failed",
            ));
        }
        self.inner.sync_dir()
    }

    fn subdir(&self, name: &str) -> io::Result<FaultFs<F>> {
        self.control.change()?;
        // The subdirectory shares the SAME `FaultControl`, so a fault armed through the parent's
        // control also fires on the dead-letter sink under the subdir. This is what lets a test
        // inject a crash on the DLQ append between the append and the source-cursor commit (#63).
        Ok(FaultFs {
            inner: self.inner.subdir(name)?,
            control: self.control.clone(),
        })
    }

    fn subdir_exists(&self, name: &str) -> io::Result<bool> {
        self.inner.subdir_exists(name)
    }

    fn existing_subdir(&self, name: &str) -> io::Result<Option<FaultFs<F>>> {
        let dir = self.inner.existing_subdir(name)?;
        Ok(dir.map(|inner| FaultFs {
            inner,
            control: self.control.clone(),
        }))
    }

    fn list_subdirs(&self) -> io::Result<Vec<String>> {
        self.inner.list_subdirs()
    }

    fn remove_subdir(&self, name: &str) -> io::Result<()> {
        self.control.change()?;
        self.inner.remove_subdir(name)
    }

    fn must_be_whole(&self) -> bool {
        self.control.must_be_whole.load(Ordering::SeqCst) || self.inner.must_be_whole()
    }

    fn found_damage(&self, what: &str) {
        let found = self.control.found_damage.lock();
        let mut found = found.unwrap_or_else(PoisonError::into_inner);
        found.push(what.to_owned());
        self.inner.found_damage(what);
    }

    fn location(&self) -> String {
        self.inner.location()
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        self.inner.disk_space()
    }

    fn await_space(&self, free: u64) {
        self.inner.await_space(free);
    }

    fn sync_is_real_barrier(&self) -> bool {
        // Delegate: the fault layer adds test hooks, not durability — whether a sync is a real
        // barrier is decided by where the bytes actually land (#1026). A `FaultFs<InMemoryFs>` test
        // rig thus keeps the real-barrier gather behavior; a `FaultFs<EphemeralFs>` reports no-op
        // syncs exactly like the bare ephemeral backend.
        self.inner.sync_is_real_barrier()
    }
}

/// A [`RandomAccessFile`] that wraps another and injects faults while the shared
/// [`FaultControl`] is armed: a failed fsync, a clean write failure, a one-shot torn write that
/// persists a byte prefix then errors, a one-shot checksum flip that persists a bit-flipped byte
/// (the write succeeds, so a corrupt-but-complete record lands on disk), a read error, or a short
/// read that returns fewer bytes than asked. Length and truncation delegate unchanged.
#[derive(Debug)]
pub struct FaultFile<F> {
    inner: F,
    name: String,
    control: FaultControl,
}

fn injected_sync_error() -> io::Error {
    io::Error::other("injected fault: fsync failed")
}

fn injected_write_error() -> io::Error {
    io::Error::other("injected fault: write failed")
}

fn injected_read_error() -> io::Error {
    io::Error::other("injected fault: read failed")
}

impl<F: RandomAccessFile> RandomAccessFile for FaultFile<F> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        // Park here if the read gate is closed (#809) — a test stalls a fetch-serve mid-read this way.
        self.control.enter_read_gate();
        if self.control.read_should_fail() {
            return Err(injected_read_error());
        }
        if self.control.is_unreadable.load(Ordering::SeqCst) {
            return Err(io::Error::from_raw_os_error(5));
        }
        if let Some(content) = self.control.cached().get(&self.name) {
            let start = usize::try_from(offset).unwrap_or(usize::MAX);
            let left = content.get(start..).unwrap_or_default();
            let len = left.len().min(buf.len());
            buf[..len].copy_from_slice(&left[..len]);
            return Ok(len);
        }
        let bytes = offset..offset + buf.len() as u64;
        self.control.check_bytes(&self.name, &bytes, false)?;
        let limit = self.control.short_read_limit();
        if limit > 0 {
            // Cap the read to `limit` bytes: the inner read returns at most that many, so a
            // caller that does not loop over a partial read sees fewer bytes than it asked for.
            let cap = usize::try_from(limit).unwrap_or(usize::MAX).min(buf.len());
            return self.inner.read_at(&mut buf[..cap], offset);
        }
        let len = self.inner.read_at(buf, offset)?;
        let control = &self.control;
        control.read_bytes.fetch_add(len as u64, Ordering::SeqCst);
        control.largest_read.fetch_max(len as u64, Ordering::SeqCst);
        Ok(len)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.control.change()?;
        let bytes = offset..offset + buf.len() as u64;
        self.control.check_bytes(&self.name, &bytes, true)?;
        // A one-shot checksum flip (#118): if armed and this write covers the armed offset, persist
        // the buffer with the one covered byte XOR'd by a bit. The write SUCCEEDS (no error), so a
        // complete-but-corrupt record lands on disk and a later recovery detects the checksum
        // mismatch (a corruption loss event). Done BEFORE the torn/fail checks so the flip models a
        // silent on-disk corruption, not a write failure.
        if let Some(idx) = self.control.take_checksum_flip(offset, buf.len()) {
            let mut corrupted = buf.to_vec();
            // `idx` is in bounds by construction (take_checksum_flip only fires when the offset is
            // inside this write), but guard anyway so a future change can never panic here.
            if let Some(byte) = corrupted.get_mut(idx) {
                *byte ^= 0x01;
            }
            return self.inner.write_all_at(&corrupted, offset);
        }
        // A one-shot torn write: persist a prefix of the bytes, then fail, modelling a write
        // interrupted mid-record by a crash (the partial bytes survive for recovery to find).
        if let Some(prefix) = self.control.take_torn_write() {
            let n = buf.len().min(usize::try_from(prefix).unwrap_or(usize::MAX));
            self.inner.write_all_at(&buf[..n], offset)?;
            return Err(injected_write_error());
        }
        if self.control.write_should_fail() {
            return Err(injected_write_error());
        }
        self.inner.write_all_at(buf, offset)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.control.change()?;
        // Join the group-commit rendezvous FIRST (#823, top of the data-sync path): the overlap test
        // arms it so all K fan-out barriers must be inside their `fdatasync` at once to proceed —
        // disarmed (every other test) this is one atomic load and a return.
        self.control.enter_sync_rendezvous();
        // Count the sync and, if the gate is closed, park here until it opens (the stalled-disk model,
        // #177). Done BEFORE the fail check so a test can either stall a sync (gate) or fail it.
        self.control.enter_sync_gate();
        if self.control.sync_should_fail() {
            return Err(injected_sync_error());
        }
        self.inner.sync_data()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.control.change()?;
        self.control.enter_sync_rendezvous();
        self.control.enter_sync_gate();
        if self.control.sync_should_fail() {
            return Err(injected_sync_error());
        }
        self.inner.sync_all()
    }

    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.control.change()?;
        self.inner.set_len(len)
    }

    fn preallocate(&self, len: u64) -> io::Result<Reservation> {
        self.control.change()?;
        // Preallocation is a best-effort optimization with no fault arm of its own: it delegates to
        // the inner file (the in-memory backend tracks the reservation without changing bytes). A
        // full disk, which has no space to reserve, is [`LimitedFs`](crate::limited::LimitedFs).
        self.inner.preallocate(len)
    }

    fn disk_space(&self) -> Option<DiskSpace> {
        self.inner.disk_space()
    }

    fn forget_cached(&self) {
        self.control.cached().remove(&self.name);
        self.inner.forget_cached();
    }

    /// Nothing counts what the kernel reads itself, and no fault can be injected there.
    #[cfg(unix)]
    fn splice_fd(&self) -> Option<std::os::fd::BorrowedFd<'_>> {
        self.inner.splice_fd()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::InMemoryFs;

    fn faulted() -> (FaultFs<InMemoryFs>, FaultControl) {
        FaultFs::new(InMemoryFs::new())
    }

    #[test]
    fn unarmed_syncs_and_io_pass_through() {
        let (fs, _control) = faulted();
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(b"hello", 0).unwrap();
        // A round-trip read returns exactly what was written.
        let mut buf = [0u8; 5];
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), 5);
        assert_eq!(&buf, b"hello");
        // Unarmed, both syncs succeed and the length is the inner length.
        f.sync_data().unwrap();
        f.sync_all().unwrap();
        assert_eq!(f.len().unwrap(), 5);
    }

    #[test]
    fn arming_fails_both_sync_data_and_sync_all_but_not_io() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(b"x", 0).unwrap();
        control.set_fail_sync(true);
        assert!(f.sync_data().is_err(), "sync_data faults while armed");
        assert!(f.sync_all().is_err(), "sync_all faults while armed");
        // Only fsync is injected: writes and reads still go through.
        f.write_all_at(b"y", 1).unwrap();
        let mut buf = [0u8; 2];
        f.read_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"xy");
    }

    #[test]
    fn disarming_restores_passthrough() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        control.set_fail_sync(true);
        assert!(f.sync_data().is_err());
        control.set_fail_sync(false);
        // Disarmed, the syncs flow to the inner file again.
        f.sync_data().unwrap();
        f.sync_all().unwrap();
    }

    #[test]
    fn the_control_is_shared_across_files_and_clones() {
        let (fs, control) = faulted();
        let a = fs.create_new("a").unwrap();
        let b = fs.create_new("b").unwrap();
        // Arming through a clone of the handle affects every file the FaultFs handed out.
        let cloned = control.clone();
        cloned.set_fail_sync(true);
        assert!(a.sync_all().is_err());
        assert!(b.sync_all().is_err());
    }

    #[test]
    fn directory_operations_delegate_even_while_armed() {
        let (fs, control) = faulted();
        fs.create_new("one").unwrap();
        fs.create_new("two").unwrap();
        // Arming fsync faults must not touch the directory-level operations.
        control.set_fail_sync(true);
        assert!(fs.exists("one").unwrap());
        let mut names = fs.list().unwrap();
        names.sort();
        assert_eq!(names, vec!["one".to_string(), "two".to_string()]);
        fs.remove("one").unwrap();
        assert!(!fs.exists("one").unwrap());
        fs.sync_dir().unwrap();
    }

    #[test]
    fn set_len_and_len_delegate_while_armed() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(&[0u8; 10], 0).unwrap();
        control.set_fail_sync(true);
        // Truncation and length delegate unchanged even while syncs fault.
        f.set_len(4).unwrap();
        assert_eq!(f.len().unwrap(), 4);
    }

    #[test]
    fn inner_reaches_the_wrapped_filesystem() {
        let (fs, _control) = faulted();
        // A file created through the fault layer is visible on the inner filesystem, and
        // inner() hands back that same wrapped filesystem.
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(b"abc", 0).unwrap();
        let inner = fs.inner();
        assert!(inner.exists("seg").unwrap());
        assert_eq!(inner.list().unwrap(), vec!["seg".to_string()]);
    }

    #[test]
    fn arming_write_failure_fails_writes_cleanly() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        control.set_fail_write(true);
        assert!(
            f.write_all_at(b"abc", 0).is_err(),
            "writes fault while armed"
        );
        // A clean failure persisted no bytes, and sync is unaffected (only writes fault).
        assert_eq!(f.len().unwrap(), 0);
        f.sync_data().unwrap();
        control.set_fail_write(false);
        f.write_all_at(b"abc", 0).unwrap();
        assert_eq!(f.len().unwrap(), 3);
    }

    #[test]
    fn arming_read_failure_fails_reads_only() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(b"hello", 0).unwrap();
        control.set_fail_read(true);
        let mut buf = [0u8; 5];
        assert!(f.read_at(&mut buf, 0).is_err(), "reads fault while armed");
        // Only reads are injected: writes and syncs still go through.
        f.write_all_at(b"!", 5).unwrap();
        f.sync_all().unwrap();
        control.set_fail_read(false);
        // Disarmed, the read flows to the inner file again.
        let n = f.read_at(&mut buf, 0).unwrap();
        assert_eq!(n, 5);
        assert_eq!(&buf, b"hello");
    }

    #[test]
    fn a_single_open_or_read_can_fail() {
        let (fs, control) = faulted();
        fs.create_new("seg").unwrap();
        control.fail_open_on(2);
        assert!(fs.open("nothing").is_err(), "it does not count");
        assert!(fs.open("seg").is_ok());
        assert!(control.is_failure_pending());
        assert!(fs.open("seg").is_err());
        assert!(!control.is_failure_pending());
        let file = fs.open("seg").unwrap();
        assert_eq!(control.open_count(), 2, "only what has succeeded");

        control.fail_read_on(2);
        let read = || file.read_at(&mut [0; 4], 0).is_ok();
        assert_eq!([read(), read(), read()], [true, false, true]);
        control.fail_read_on(1);
        control.disarm_transient_faults();
        assert!(read());
    }

    #[test]
    fn a_short_read_returns_fewer_bytes_but_read_exact_still_fills() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(b"0123456789", 0).unwrap();
        // Cap every read to 3 bytes even though 10 are available.
        control.set_short_read(3);
        let mut buf = [0u8; 10];
        let n = f.read_at(&mut buf, 0).unwrap();
        assert_eq!(
            n, 3,
            "a short read returns at most the cap, not the full request"
        );
        assert_eq!(&buf[..3], b"012");
        // read_exact_at loops over the short reads and still fills the whole buffer.
        let mut full = [0u8; 10];
        f.read_exact_at(&mut full, 0).unwrap();
        assert_eq!(&full, b"0123456789");
        // Disarmed, a single read returns everything again.
        control.set_short_read(0);
        let mut all = [0u8; 10];
        assert_eq!(f.read_at(&mut all, 0).unwrap(), 10);
    }

    #[test]
    fn a_short_read_at_the_end_still_signals_eof_not_a_spurious_zero() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(b"ab", 0).unwrap();
        control.set_short_read(4);
        // Reading past the end returns 0 (real EOF), and reading the 2 available returns 2 (the
        // short cap of 4 does not invent bytes).
        let mut buf = [0u8; 8];
        assert_eq!(
            f.read_at(&mut buf, 2).unwrap(),
            0,
            "past the end is a real EOF"
        );
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), 2);
        assert_eq!(&buf[..2], b"ab");
    }

    #[test]
    fn the_sync_gate_stalls_a_sync_until_opened_and_counts_syncs() {
        // The sync gate (#177): while closed, a sync parks (no error, no wall-clock sleep) until the
        // gate opens; the sync count tracks every sync so a test can prove group commit issues ONE.
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(b"x", 0).unwrap();
        // Two un-gated syncs pass and are counted.
        f.sync_data().unwrap();
        f.sync_all().unwrap();
        assert_eq!(control.sync_count(), 2, "both syncs counted");

        // Close the gate, run a sync on another thread: it parks (entered the gate) but does not
        // return until we open the gate. We wait for arrival on the condvar (no sleep), assert it is
        // still parked, then open and join.
        control.close_sync_gate();
        let control2 = control.clone();
        let syncing = std::thread::spawn(move || {
            // The file handle is reopened in the thread so it is Send-safe; same inner file.
            let f = control2_open(&control2);
            f.sync_data().unwrap();
        });
        // Wait until the producer thread is parked inside the closed gate.
        control.wait_for_sync_gate_entered(1);
        assert!(
            !syncing.is_finished(),
            "the sync is parked on the closed gate, not returned"
        );
        assert_eq!(control.sync_count(), 3, "the parked sync was still counted");
        // Open the gate: the parked sync proceeds and the thread joins.
        control.open_sync_gate();
        syncing.join().unwrap();
    }

    /// Opens the same `seg` file through a fresh `FaultFs` sharing the test's `FaultControl`, so a
    /// spawned thread has a `Send` handle to sync on. The control is shared, so the gate and counter
    /// are the same ones the test arms.
    fn control2_open(control: &FaultControl) -> FaultFile<<InMemoryFs as Filesystem>::File> {
        // The inner InMemoryFs is not directly reachable here, so the test wires a dedicated helper:
        // a FaultFile over a throwaway in-memory file that still shares the control's gate/counter.
        // The gate and counter live in the shared FaultControl, not the file, so any FaultFile under
        // this control observes them.
        let inner = InMemoryFs::new();
        let file = inner.create_new("seg").unwrap();
        FaultFile {
            inner: file,
            name: "seg".to_owned(),
            control: control.clone(),
        }
    }

    #[test]
    fn arming_sync_dir_failure_fails_the_directory_publish_only() {
        // The rename-boundary analogue (#55): a `sync_dir` fault stops the directory publish without
        // committing it, and is counted so a test can prove the boundary was reached. File-level
        // syncs and IO are untouched (only the directory publish faults).
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        f.write_all_at(b"durable", 0).unwrap();
        f.sync_all().unwrap();
        // Unarmed: the publish passes and is counted.
        fs.sync_dir().unwrap();
        assert_eq!(control.sync_dir_count(), 1);
        // Armed: the publish faults (the directory entry is not made durable), and the boundary is
        // still counted (it was genuinely reached, not skipped).
        control.set_fail_sync_dir(true);
        assert!(
            fs.sync_dir().is_err(),
            "the directory publish faults while armed"
        );
        assert_eq!(
            control.sync_dir_count(),
            2,
            "the faulted publish was still counted"
        );
        // Only the directory publish faulted: a file sync and a read still go through.
        f.sync_all().unwrap();
        let mut buf = [0u8; 7];
        f.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"durable");
        // Disarmed, the publish flows to the inner filesystem again.
        control.set_fail_sync_dir(false);
        fs.sync_dir().unwrap();
        assert_eq!(control.sync_dir_count(), 3);
    }

    #[test]
    fn a_checksum_flip_persists_a_flipped_byte_then_disarms() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        // Arm a flip at absolute offset 2: the next covering write persists the buffer with byte 2
        // XOR'd by a bit, and the write SUCCEEDS (no error), so a complete-but-corrupt image lands.
        control.arm_checksum_flip(2);
        assert_eq!(control.checksum_flip_count(), 0, "not fired until written");
        f.write_all_at(b"hello", 0).unwrap();
        assert_eq!(
            control.checksum_flip_count(),
            1,
            "the covering write fired the flip"
        );
        let mut buf = [0u8; 5];
        f.read_exact_at(&mut buf, 0).unwrap();
        // Byte 2 ('l' = 0x6c) flipped to 0x6d ('m'); every other byte is intact.
        assert_eq!(&buf, b"hemlo", "exactly the one byte at offset 2 flipped");
        // It is one-shot: the next write is untouched.
        f.write_all_at(b"world", 0).unwrap();
        f.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"world", "the flip disarmed after firing once");
        assert_eq!(
            control.checksum_flip_count(),
            1,
            "still only one flip fired"
        );
    }

    #[test]
    fn a_checksum_flip_outside_the_write_does_not_fire() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        // Arm a flip at offset 100, then write a region that does NOT cover it: the flip stays armed
        // and unfired, so a test can prove it did not silently miss the intended record.
        control.arm_checksum_flip(100);
        f.write_all_at(b"abc", 0).unwrap();
        assert_eq!(
            control.checksum_flip_count(),
            0,
            "a non-covering write does not fire the flip"
        );
        let mut buf = [0u8; 3];
        f.read_exact_at(&mut buf, 0).unwrap();
        assert_eq!(&buf, b"abc", "the non-covering write was not corrupted");
        // A later covering write fires it.
        f.write_all_at(&[0u8; 1], 100).unwrap();
        assert_eq!(
            control.checksum_flip_count(),
            1,
            "the covering write fired it"
        );
    }

    #[test]
    fn a_torn_write_persists_a_prefix_then_fails_once() {
        let (fs, control) = faulted();
        let f = fs.create_new("seg").unwrap();
        // A one-shot torn write of 2 bytes: the next write persists "he" then errors.
        control.arm_torn_write(2);
        assert!(f.write_all_at(b"hello", 0).is_err());
        let mut buf = [0u8; 2];
        assert_eq!(f.read_at(&mut buf, 0).unwrap(), 2);
        assert_eq!(&buf, b"he");
        assert_eq!(f.len().unwrap(), 2, "only the torn prefix persisted");
        // It fired once: the next write succeeds in full.
        f.write_all_at(b"world!", 0).unwrap();
        let mut buf2 = [0u8; 6];
        f.read_at(&mut buf2, 0).unwrap();
        assert_eq!(&buf2, b"world!");
    }
}
