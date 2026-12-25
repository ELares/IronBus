# Cross-platform segment preallocation, and why v1 never recycles a segment

This document specifies how IronBus reserves the space of the active segment ahead of its
records in a portable way, and resolves the open question of whether sealed-then-deleted
segments are recycled. The preallocation primitive is now IMPLEMENTED (#330): the IO seam
carries a `RandomAccessFile::preallocate(len)` method, the segment writer reserves space
in steps of up to the roll size, always before it accepts a record that
needs it (#867), and the production `StdFile` reserves
real blocks per OS (Linux `fallocate` with `FALLOC_FL_KEEP_SIZE`, macOS
`fcntl(F_PREALLOCATE)`) AND advances the file's LOGICAL length along with them
(a `set_len`-up pairing), falling back gracefully on a filesystem that supports less.
The logical extension is a measured refinement over the original keep-size-only form:
with every append landing INSIDE the logical size, the per-commit `fdatasync` no longer
journals an inode-size (`i_size`) update. It is NOT metadata-free: on ext4 an append's
first touch of a reserved-but-unwritten extent still journals the one-time state conversion
of that extent, from unwritten to written (both measurement arms paid those). The EVERY-COMMIT
`i_size` update is what the extension eliminates (measured on the ext4/virtio bench VM:
~13us / 7% p50 and ~26us / 10% p99 saved per fdatasync). Two compensating rules keep the
rest of the engine unchanged: the seal truncates the file back down to the footer end (a
sealed segment's image stays byte-identical to a never-preallocated one, so footer
discovery at the file end still works), and recovery and the offline tools apply the
ZERO-TAIL rule — a provably ALL-ZERO tail is truncated (or, offline, passed over)
silently as never-written space, and a non-zero tail's REPORTED span (loss event,
quarantine capture) is bounded at one past its last non-zero byte, never at the extended
file length. The recycling question is RESOLVED, not deferred: in v1 a segment is never
recycled, for the at-rest-encryption nonce reason recorded in
[ADR 0002](adr/0002-segments-never-recycled-in-v1.md).

It complements [WAL.md](WAL.md) (the file lifecycle and the fsync model) and
[CONTRACTS.md](CONTRACTS.md) (the frozen 64-byte segment header). The IO seam it builds
on is `crates/ironbus-storage/src/io.rs` (`RandomAccessFile`) and
`crates/ironbus-storage/src/fs.rs` (`Filesystem`).

The tagline promises CROSS PLATFORM. The shipped durability primitives already meet that
bar on Linux and macOS (the production targets), but the #135 draft assumed Linux
`fallocate` for preallocation, which neither builds on macOS or Windows nor maps to one
syscall across them. This spec closes that portability hole by defining a thin
four-primitive shim instead of a single Linux-only call.

---

## The four-primitive shim

IronBus storage already reaches the filesystem only through two seams, never through raw
syscalls: per-file IO through `RandomAccessFile` (`io.rs`) and the data directory through
`Filesystem` (`fs.rs`). Portable durability is the property that the small set of
primitives those seams expose each have a correct per-OS implementation. Three of the
four already exist in the seam; preallocation is the one this spec adds.

| # | Primitive | Seam method (today) | Status |
|---|---|---|---|
| a | **preallocate** | `RandomAccessFile::preallocate(len)` | IMPLEMENTED (`io.rs`, #330) |
| b | **file-datasync** (fdatasync) | `RandomAccessFile::sync_data` | IMPLEMENTED (`io.rs`) |
| c | **directory-sync** | `Filesystem::sync_dir` (free `io::sync_dir` on Unix) | IMPLEMENTED (`fs.rs`, `io.rs`) |
| d | **sealed-read-map** (positioned reads of an immutable sealed segment) | `RandomAccessFile::read_at` / `read_exact_at` | IMPLEMENTED (`io.rs`) |

Primitives (b), (c), and (d) are unchanged by this spec and are documented where they
live: the fdatasync-versus-fsync metadata contract and the macOS `F_FULLFSYNC` barrier in
`io.rs` and [WAL.md](WAL.md), the directory-entry durability model in `fs.rs`. This
document specifies (a) and how it slots onto the seam without disturbing the other three.

### Why a sealed-read-map primitive, not mmap

"Sealed-read-map" is the *logical* primitive a consumer needs: random positioned reads of
an immutable, already-sealed segment, served lock-free while the single writer appends to
a different (active) file. In v1 that primitive is the positioned `pread` path
(`read_at`), NOT a memory map: there is no mmap in storage (confirmed in RAM_BUDGET.md), so
a segment read costs a syscall, not an address-space mapping. The primitive is named for
its contract (positioned reads of a sealed file) so a future mmap-backed implementation
could satisfy the same contract on a platform where that wins, without the rest of the
engine knowing. v1 satisfies it with `pread`/`ReadFile`-positioned IO on every target.

---

## Preallocation: specified behavior

### Default ON, the active segment, in steps up to the roll size

Preallocation is **default ON**. A new segment has only its header at first. Before the
writer accepts a record for which the space reserved so far is not enough, it reserves more
(`SegmentWriter::reserve`):

- It has the space for all records of the segment so far, and for the footer.
- Each step reserves as much again as the whole log has, but at least 64 KiB, and not beyond
  the roll size (`LogConfig::max_segment_bytes`, default 64 MiB; 8 MiB at the edge size; or
  a quarter of `LogConfig::max_total_bytes` if that is less). So a stream with few messages
  takes 64 KiB from the others, and not 64 MiB. The first 64 MiB of a log take at most eleven
  steps. After that, each segment takes one, since a step can have to wait for the sync that
  is in progress.
- `LogConfig::min_free_bytes` of the disk stay free ([WAL.md](WAL.md), "When the disk itself
  is full"). A step takes at most half of the rest, unless the record needs more. What is left
  is for all logs.
- If there is no space for a whole step, it reserves only what is needed now. If there is
  not even that, the record is refused, see below.

The first step comes with the first record, when the header of the segment is on the
disk: a crash in between must not leave a file full of zeros, which nobody could tell from a
segment that was wiped. The production preallocation does two things in
one call: the *physical blocks* are reserved up front (once for each step, not
block by block as appends arrive), and the file's *logical length* is advanced along with
them, so appends land inside the logical size. The write position remains the append
cursor tracked by the writer (it is never derived from `file.len()`), and the unwritten
remainder past the cursor reads back as zeros until it is either overwritten by appends,
truncated down at seal, or truncated silently at recovery.

A knob to disable it for filesystems or operators that prefer not to (`preallocate`,
default `true`) is a forward config key (there is no TOML config in code yet; see
CONTRACTS.md), coordinated with #14 like the other storage knobs. The IMPLEMENTED v1
wiring always attempts the reservation, and ignores every failure but a full disk. On a
filesystem that cannot reserve, the space is taken when the records are written, so
disabling the optimization is already the natural behavior there. Exposing the explicit
`preallocate = false` knob (to skip the attempt entirely) rides the same #14 config plumbing
as the other storage knobs and is deferred to it.

### The wear and latency rationale (Edge First)

Preallocating the active segment buys two things that matter most on an edge node:

- **Contiguity.** One reservation, or a few of them in the first segment of a log, lets the
  filesystem place the segment in few contiguous extents instead of growing it a block at a
  time as appends arrive. A contiguous file reduces fragmentation and keeps sequential append and
  sequential recovery scan fast on the slow flash an edge device runs on.
- **One fewer fdatasync cost per commit.** When a file grows, its *length* is metadata. On
  the grow-on-append path, the commit `fdatasync` (the I2 ack-implies-durable barrier in
  INVARIANTS.md) must also persist that the file got longer, an inode-metadata update on
  most filesystems. Preallocating the blocks up front means the steady-state append writes
  into already-allocated space, so the per-commit `fdatasync` flushes record DATA without
  also forcing an inode-metadata write on every commit. Fewer metadata writes is directly
  less flash wear and lower, more predictable commit latency, which is the Edge First
  tenet: trade a few larger allocations up front for steadier, cheaper steady-state
  commits.

  Until #867, the segment that a broker went on with after a start had no reserved space,
  and neither had the first one of a new default stream. That shows what it is worth:
  `ironbus bench` with one producer that waits for each answer went from 3,300 to 5,600
  messages of 1 KiB per second on ext4 (a hosted CI runner, nine runs each in turns). On
  APFS it is the other way round, from 252 to 240, since a commit flushes the whole drive
  there, and takes slightly longer in reserved space.

This is the same reasoning that makes the log-is-WAL single-file design (ADR 0001) win on
flash: minimize write amplification on a device that is already wearing.

### A full disk is found out before a record is accepted

Every record has its space before it is accepted (#867). If the disk is full, or too little of
it would stay free, only this record is refused:

- The writer drops the frame that it has just encoded, and returns
  `StorageError::DiskFull`. Nothing was written, so nothing has to be cut off. All records
  that were accepted before have their space, also the ones that wait for a group commit,
  and so has the footer. The log goes on as soon as there is space, without a restart.
- The producer is told `ERR_AT_CAPACITY`, as at the size limit. With `disk_full_policy =
  drop-oldest`, the broker first deletes the oldest messages of the log, if that can help
  ([WAL.md](WAL.md#when-the-disk-itself-is-full)).
- A new segment needs a directory entry and space for its header. If there is none, the
  next append tries again.

What that is worth depends on the filesystem, so `RandomAccessFile::preallocate` returns a
`Reservation`:

- `Kept`: ext4, XFS, F2FS, tmpfs, APFS and HFS+ hold what they have reserved. NFS 4.2 passes the
  request on to its server, and a log relies on the answer.
- `Unsure`: the space is reserved, but a write into it can still find the disk full. Btrfs does not
  overwrite in place, so it needs new space to write a block again, and almost every commit does
  that with the last one. Overlayfs and FUSE only ask another filesystem, and do not say which.
- `Nothing`: UBIFS and NFS before 4.2 cannot reserve space, and ZFS says yes without doing it.

Without `Kept`, only the write itself can tell whether there is space. So a log writes a record
before it accepts it. If that fails, it cuts off what the write has left, and refuses only this
record. But records that are committed together then need a system call each, and not one for all.
So they wait for the commit all the same while more than 4 GiB of the disk is free. The log looks at
that for each commit, before the first of them has to wait.

This is the price with 256 messages in flight (`ironbus bench` on hosted CI runners, medians of nine
runs):

- With less space, Btrfs was 1.2 to 1.7 times slower, and ZFS 2.2 to 2.7 times. FUSE with bindfs was
  15 to 40 times slower, because another program has to do each write.
- With more, there was no difference on Btrfs and ZFS, nor with bindfs if it handles several
  requests at once. If it does not, looking has to wait for the last sync, which made it almost twice
  as slow.

With one message in flight, there was no difference in any case.

If the commit finds the disk full nevertheless, the log stops until a restart. For that, another
program would have to take those 4 GiB before the next commit. Or a quota would have to run out that
the filesystem does not subtract from the free space. A record that is committed alone never waits,
so named streams, for example, cannot stop like that.

- NFS before 4.2 can even accept the write and report the full disk only when the data is synced.
  Then the log stops until a restart, since nobody knows what is on the disk.
- Btrfs and ZFS need new space even to overwrite something. So a broker cannot save the
  positions of its consumers there while the disk is completely full. For the same reason, there is
  no direct mode on them.
- Btrfs only changes what it says is free when it commits, every 30 seconds by default. Until then
  it can have given away gigabytes. It says under `/sys/fs/btrfs` how many bytes that are, so a log
  subtracts them.

### The zero-fill end-of-data interaction (a recorded hazard)

Preallocation interacts with the recovery end-of-data rule, tracked as R13 in the design
risk hunt (RISK_REGISTER.md, RR-06 residual risk). The shipped torn-tail recovery finds
the active segment's end of data by scanning records forward and stopping at the first
non-record bytes; the preallocated (and now logically extended) tail reads back as zeros.
The recovery scan distinguishes "preallocated-but-unwritten zero tail" from "a real
record" structurally (a zero region is not a valid record header: the magic and
`header_crc` fail), so the scan stops at the first unwritten byte, and the streaming scan
does this with ONE bounded window read, never walking the zero span frame by frame. With
the logical extension the tail can be a whole roll size, so recovery additionally BOUNDS
what it REPORTS at one past the tail's LAST NON-ZERO byte (a bounded backward chunk
scan): a provably all-zero tail is truncated silently (no loss event, no quarantine, no
`recovered_truncated_bytes` — the bytes were never written, and a roll-size loss event
on every boot would trip the I3 caps), and a tail with any non-zero byte is reported
over ONLY the span up to that bound, and copied to quarantine if it is corrupt rather
than just unfinished (one torn byte is a one-byte event, never a roll-size one: an
unbounded span would fail the boot on the I3 per-event 64 MiB cap whenever
`max_segment_bytes` exceeds it, and would flood the quarantine store with near-all-zero
blobs). The I3 cap check runs BEFORE recovery's truncate, so a cap-exceeding boot fails
closed with the evidence still on disk. The file truncation itself still cuts at
`valid_end`. A copy-on-write filesystem such as APFS needs space even to shorten a file.
If the disk is full, recovery fills the written part of the tail with zeros instead, and
the next start cuts the tail off. The recovery-scan tests pin all of this on an extended
file (log-level and `StdFs` end-to-end).

---

## Per-OS implementation and durability notes

Preallocate has a different syscall on each target, which is the whole reason for a shim
rather than a raw `fallocate`. Each maps to the same logical contract: reserve `len`
backing blocks for the file without changing the bytes a reader sees, then make that
reservation effective for the steady-state appends that follow.

The implemented form pairs a KEEP-SIZE block reservation with an explicit logical
extension (`set_len` up to the end of the reservation, never down), together equivalent to Linux's
mode-0 `fallocate` and to Apple's documented `F_PREALLOCATE` + `ftruncate` recipe. This
REVERSES the earlier keep-size-only refinement, on measurement: with the keep-size form
every append advanced `i_size`, so every commit `fdatasync` also journaled an inode-size
update; extending the logical length up front removes that per-commit `i_size` journal
entry, worth ~13us (7%) p50 and ~26us (10%) p99 per fdatasync on the ext4/virtio bench
VM. (Appends into the reserved-but-unwritten extents still journal their one-time
unwritten→written extent-state conversions — both probe arms paid those — so the
eliminated cost is precisely the every-commit `i_size` update, not all metadata.) The
costs the keep-size form was avoiding are handled head-on instead:

- **The append cursor** was never derived from `file.len()`: the writer tracks its own
  `write_pos` (create starts it at the header end; recovery resumes it at the scanned
  `valid_end`), so appends land inside the extension by construction.
- **Footer discovery reads the file END**, so `seal` (and `seal_compacted`) truncates the
  file down to the exact trailer end before its existing `sync_all` (the documented
  `set_len`-shrink-needs-`sync_all` pairing). A SEALED segment's on-disk image is therefore
  byte-identical to a never-preallocated one.
- **Recovery** stops its torn-tail scan at the first zero word as always (a zero word is
  never a valid frame magic), then BOUNDS its report at one past the tail's last non-zero
  byte: a provably ALL-ZERO tail is the unwritten remainder of the extension —
  never-written, never-acked space — and is truncated SILENTLY (no loss event, no
  quarantine; reporting up to a roll size of zeros would trip the I3 bounded-loss caps on
  every boot). Any non-zero byte in the tail means real written bytes are being
  discarded, and they are reported over the span up to that
  bound only: one torn byte reports one byte, never the roll-size
  extension. The same bound tells a record that a crash has cut off, which is no data loss,
  from a corrupt one, which is copied to quarantine ([RECOVERY.md section 3.1](RECOVERY.md)).
  So a routine crash can never trip the I3 per-event cap or flood the
  quarantine store with near-all-zero blobs. The I3 check runs BEFORE the truncate, so a
  genuinely cap-exceeding boot fails closed with the evidence intact.
- **The offline tools (`verify`/`info`/`dump`/`scrub`)** apply the SAME zero-tail rule
  through `OfflineReader`: a healthy stopped broker's extended active segment (the
  normal, every-directory shape) reports ZERO loss, and a torn tail inside the extension
  is reported bounded at its last non-zero byte — without this, `verify` would claim ~a
  roll size of data loss (exit 3) for every healthy directory. Sealed segments (the
  overwhelming majority) are truncated exact at seal and carry no tail at all.

| OS | Primitive | Reserves real blocks? | Durability note |
|---|---|---|---|
| **Linux** (production, musl) | `fallocate(fd, FALLOC_FL_KEEP_SIZE, …)` for the bytes that the file does not have yet, without the flag if the filesystem does not know it (NFS), then `ftruncate` up to `len` | Yes | `fallocate` reserves real extents; the `ftruncate`-up then advances the logical size once per step, so the steady-state append writes into reserved blocks INSIDE the logical size and the commit `fdatasync` persists no length-grow and allocates no new blocks (the one-time state conversion of each reserved extent, from unwritten to written, is still journaled on first touch; the size-grow metadata commit of a step is paid by the first sync after it). On a filesystem that does not support allocation (`EOPNOTSUPP`/`ENOSYS`, rare on ext4/f2fs/xfs, the edge targets) the reservation half degrades and the logical extension still applies (a sparse extension still removes the per-commit `i_size` update; blocks are then allocated, and journaled, as appends land). A genuine `ENOSPC` is surfaced (not swallowed) at the seam. ext4, XFS and NFS keep what a failed call has found before the space ran out, so it is given back. Neither half is the durability barrier: the I2 commit `fdatasync` still is. |
| **macOS** (developer, CI) | `fcntl(fd, F_PREALLOCATE)` with `F_ALLOCATECONTIG` and `F_ALLOCATEALL`, then with `F_ALLOCATEALL` alone, for the bytes that the file does not have yet, then `ftruncate` up to `len` | Yes (contiguous if possible) | `F_PREALLOCATE` reserves blocks without advancing the size; the `ftruncate`-up pairing (Apple's own documented recipe for a full preallocation) then advances the logical size once. On macOS the durability barrier is `F_FULLFSYNC`, which `std` already issues for both `sync_data` and `sync_all` (see `io.rs`); preallocation does not change that. If `F_PREALLOCATE` returns `ENOTSUP`, the reservation half degrades and the extension still applies; any other error is surfaced. |
| **Windows** (v1 non-goal; flagged for #17) | `SetFilePointerEx(fd, len)` then `SetEndOfFile(fd)` to set the size; optionally `SetFileValidData` to mark the range valid without zeroing | Size set; blocks valid only with `SetFileValidData` | `SetFilePointerEx` + `SetEndOfFile` set the file size but leave the range as a zeroing-on-first-write valid-data region, so the wear/latency benefit is partial unless `SetFileValidData` is used. **`SetFileValidData` requires the `SE_MANAGE_VOLUME_NAME` privilege** and exposes previously-deleted disk contents in the unwritten range, so it is a deliberate, privileged opt-in, never the default. Without it, Windows preallocation sets the size (avoiding repeated grows) but the OS still zeroes-on-write; the durability barrier on Windows is `FlushFileBuffers`. Windows is a v1 NON-GOAL (the production targets are Linux musl and macOS; `io.rs` ships only the trait and `InMemoryFile` off Unix), so this row is the SPECIFIED Windows mapping for when the build matrix (#17) adds it, not shipped code. |

The common fallback ladder on every OS is: **block reservation + logical extension, then
logical extension alone (a sparse extension, when the filesystem cannot reserve), then
no-prealloc (grow-on-append, when the whole preallocate call fails for another reason than a
full disk, which the writer ignores)**. Every rung is correct for durability; a lower rung
only gives up part of the wear/latency benefit (the sparse rung still removes the per-commit
`i_size` update but loses the contiguity and journals block allocations as appends land; the
bottom rung keeps neither), never the ack-implies-durable guarantee (which is always the
commit `fdatasync`, independent of preallocation). On the lower rungs a full disk is only
found out by a write (see above).

---

## How it maps onto the existing IO seam

The preallocate primitive slots onto `RandomAccessFile` (`io.rs`), the same seam
`sync_data` / `read_at` / `set_len` already use, so an implementation drops in without new
plumbing:

- The trait method is `fn preallocate(&self, len: u64) -> io::Result<Reservation>` with a DEFAULT
  no-op body, so adding it is non-breaking and IO-free-safe for the simulation. The default
  does nothing and says so (`Ok(Reservation::Nothing)`): a backend with no reservation primitive
  degrades to grow-on-append, which is correct. The in-memory `InMemoryFile` overrides it to TRACK the
  requested reservation (a high-water `preallocated_to`) WITHOUT changing its bytes or its
  logical length. This is deliberate even though the production `StdFile` now ALSO extends
  the logical length: mirroring the extension in the simulation would materialize (and
  durably double) `max_segment_bytes` of zeros in RAM for every active segment across every
  simulation and server test, and would diverge the deterministic disk image the
  determinism and crash-recovery sweeps assert. The extension-specific recovery and seal
  behavior is pinned instead by tests that write the zero tail out for real (the log-level
  extended-tail recovery tests, the seal-truncation tests, the `StdFs` end-to-end test, and
  the frozen #45 zero-window fixture), while the tracked reservation still lets a test
  check how much was requested.
- The production `StdFile` (Unix) overrides it with the per-OS syscall above. `StdFile`
  already exposes `from_file` for "a preallocated or handed-off descriptor" (`io.rs`), so
  the preallocation can also be done at create time and handed in; the trait method is the
  in-place form that the segment writer uses.
- `RandomAccessFile::disk_space` tells how large the disk of a file is and how much of it is
  free, or `None` if nobody knows, which is the default. It asks `fstatfs`, and on Btrfs also
  `/sys/fs/btrfs`. The `fstatvfs` of Linux does not say which filesystem it is, and that of macOS
  cuts the number of blocks to 32 bits, which is too little for a volume of more than 16 TiB.
- The directory-level `Filesystem` seam (`fs.rs`) is UNCHANGED: preallocation is a
  per-file concern, and `create_new` + `sync_dir` already give the crash-safe create
  ordering (file `sync_all`, then directory `sync_dir`, then ack) that a preallocated
  segment also uses. The first reservation comes with the first append, when the header and
  the directory entry of the segment are on the disk.
- The checkpoints (`checkpoint.rs`: consumer positions, delivery attempts, counters) use the
  primitive, too. A file with two slots reserves the space for both before its first write,
  so that a broker can save them and stop cleanly while its disk is full.

The deterministic simulation exercises the preallocate path (a preallocated active segment,
appends into it, a power loss, a recovery scan that recovers the longest valid prefix and
drops the unwritten tail) with no new fault model: because the in-memory backend tracks the
reservation without changing bytes, a preallocated segment IS a grow-on-append one to the
simulation, so the existing determinism, crash-recovery, and invariant sweeps cover it.
Tests in `log.rs` pin the steps of the reservation and that a filesystem need not support
it. A full disk has a model of its own (`LimitedFs` in `limited.rs`), which counts the
space of every file, also the reserved one. With it, `tests/full_disk.rs` runs a log on
disks that get full at every possible byte. The same scenario runs on real small disks, in CI
on ext4, and every night on XFS, F2FS, NFS, Btrfs and ZFS.

> Implementation note (#330): the trait method ships with a no-op default body, so adding it
> is non-breaking and keeps `ironbus-core` IO-free (the primitive lives in `ironbus-storage`,
> not core). The one place `unsafe` appears is the thin per-OS libc FFI wrapper for
> `fallocate`/`fcntl(F_PREALLOCATE)` in `StdFile`, each call carrying a `// SAFETY:` argument
> (a plain syscall over a valid owned fd and a fully-owned struct, no memory aliasing), under
> the workspace `unsafe_code = "warn"` + `#[allow(unsafe_code)]` convention the existing
> `clock.rs`/`broker.rs` libc calls already use. `libc` (a pure-Rust binding, no vendored C)
> is reused, not added: it is already in the workspace tree and on the `deny.toml`
> pure-Rust-syscall allow-list. No panic on a library path; no `ironbus-storage` test regresses.

---

## Recycling: resolved, not deferred

The #40 / #135 draft proposed recycling up to 2 sealed-then-deleted segment files: zero
them, rename them, and reuse them as future active segments, each stamped with a
monotonically increasing GENERATION in the segment header so a crash could never replay a
prior life's trailing bytes through the recovery scan (#7). **That proposal is SUPERSEDED
in v1 by [ADR 0002](adr/0002-segments-never-recycled-in-v1.md).** v1 NEVER recycles a
segment.

### Why recycling is unsafe under at-rest encryption

The reason is the at-rest AEAD nonce, not the recovery replay the draft worried about.
IronBus offers optional encryption at rest (#108,
[AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md)) with AES-256-GCM or
ChaCha20-Poly1305, both 96-bit-nonce AEADs. The nonce is DETERMINISTIC:

```
nonce[96] = segment_id[64] || record_counter[32]
```

The high 64 bits ARE the `segment_id`. The whole no-reuse argument (AT_REST_ENCRYPTION.md,
"Deterministic nonce and the no-reuse argument") rests on `segment_id` being unique and
never recycled: across segments the high 64 bits differ, so no two records under a fixed
key ever share a nonce. Recycling a `segment_id` under a fixed key would reuse a nonce,
which is **catastrophic** for both GCM and ChaCha20-Poly1305 (it leaks the keystream XOR
of two messages and, for GCM, the authentication subkey). A monotonic GENERATION stamp in
the header does NOT fix this: the nonce is built from `segment_id` alone, so two different
lives of the same `segment_id` collide on the nonce regardless of any generation field.

### The v1 resolution

- **v1 never recycles a `segment_id`.** A new active segment always gets a fresh id
  strictly greater than any id ever used, across rolls and across a restart (ADR 0002),
  pinned by the storage test
  `segment_ids_increase_monotonically_and_are_never_recycled` in
  `crates/ironbus-storage/src/log.rs`. A reaped segment leaves a hole at the bottom of the
  id space; the id is gone for good.
- **No generation stamp is added to the #5 segment header.** The frozen 64-byte
  `SegmentHeader` (CONTRACTS.md) has no `generation` field and gains none: the draft's
  `generation` was the recycle-safety guard, and with recycling forbidden it is
  unnecessary. The header's reserved bytes `[44, 60)` and one `flags` bit are already
  spoken for by at-rest encryption (`aead_suite`, `key_id`, the `SEGMENT_ENCRYPTED` bit;
  AT_REST_ENCRYPTION.md), so NOT spending header space on an unnecessary generation field
  is also the right framing-stability call. The #5 header offsets and CRC scope stay
  frozen.
- **The stale-bytes-replay guard the draft wanted from a generation stamp is already
  provided** by per-segment framing: a recycled file's prior-life trailing bytes can never
  be replayed because there is no recycled file. A torn or unwritten tail (including a
  preallocated zero tail) is rejected by the record magic + `header_crc` + sequence
  continuity check and truncated by recovery (#7), so the #7 stale-bytes hazard is closed
  by the never-recycle rule plus the existing torn-tail truncation, with no generation
  field needed.

### Recycling is a v2 concern, gated behind a nonce-safety decision

Recycling has no current motivation (the id space is 64 bits; at any realistic edge roll
rate it never exhausts). If a future v2 ever wants it, ADR 0002 requires it to FIRST solve
the nonce reuse it would otherwise create, and it would supersede ADR 0002. Two viable v2
escape hatches exist, and either makes recycling nonce-safe:

- **A per-life random nonce PREFIX in the header.** Store a per-segment random salt in the
  header and fold it into the nonce derivation, so two lives of the same `segment_id` get
  different nonces. This needs header space (a new field, hence a format-version bump) and
  a careful argument that the salt has enough entropy on an edge device whose early-boot
  RNG may be weak, which is the exact early-boot-entropy risk the current DETERMINISTIC
  nonce was chosen to avoid (AT_REST_ENCRYPTION.md). So this hatch trades the deterministic
  no-reuse guarantee for one that depends on RNG quality, a real cost to weigh.
- **A key rotation on recycle.** Rotation is already new-segments-only
  (AT_REST_ENCRYPTION.md, "Key-id in the header; rotation is new-segments-only"), so a
  recycled segment written under a NEW `key_id` reuses the `(segment_id, counter)` nonce
  space safely, because nonce uniqueness is required only PER KEY. This reuses the shipped
  rotation machinery and keeps the deterministic nonce, at the cost of forcing a key
  rotation cadence on the recycle cadence.

This document does not pick between them: per ADR 0002 that is a v2 decision, made only if
recycling ever earns its keep, and it would be its own ADR superseding 0002. The honest v1
position is simply: **no recycling, no generation field, fresh monotonic ids forever.**

The segment-lifecycle diagram (`docs/diagrams/06-wal-segment-lifecycle.dot`) already marks
the `RECYCLED` state "deferred, OPEN DECISION / v2 option," consistent with this
resolution.

---

## Build-matrix implications, flagged to #17

The four-primitive shim has a direct bearing on the cross-platform build and distribution
matrix (#17), which must be flagged so the portability promise is tested, not assumed:

- **Conditional compilation, per OS.** The preallocate implementation is `#[cfg]`-gated
  per target (`target_os = "linux"`, `target_vendor = "apple"`, `target_os = "windows"`),
  exactly as `io.rs` already gates `StdFile` behind `#[cfg(unix)]`. A target with no
  preallocate syscall compiles to the no-op-or-fallback default, so the workspace builds on
  every target in the matrix; nothing is left to fail to link on macOS or Windows the way a
  raw `fallocate` reference would.
- **musl, not glibc, on Linux.** The production Linux target is `*-unknown-linux-musl`
  (static binaries, the #100 / #17 musl cross-build). `fallocate` / `posix_fallocate` are
  available under musl; the implementing PR must verify the chosen call links and runs
  under the musl cross toolchain and the qemu smoke (#100), not only under the developer's
  glibc.
- **Windows is a v1 non-goal but must keep BUILDING.** As with the existing
  `cfg(not(unix))` stubs (the `cmd_serve` Windows build fix in the CHANGELOG), any new
  field or call this design introduces must have a Windows-compiling form (the default
  trait body suffices), so `-D warnings` stays green on the Windows CI lane even though
  `serve` and `StdFile` are Unix-only. The SPECIFIED Windows preallocation mapping above is
  for when #17 promotes Windows from non-goal to a built target.
- **The durability barrier per OS is already in the matrix.** `sync_data` / `sync_all` map
  to `fdatasync` / `fsync` on Linux and to `F_FULLFSYNC` on macOS (`io.rs`); preallocation
  does not change which barrier is issued, so the existing per-OS durability test
  (`apple_durable_sync_takes_the_full_fsync_barrier_path`) still covers the commit barrier.
  #17 adds the per-OS preallocate smoke alongside it.

---

## Status summary

| Item | Status |
|---|---|
| The four-primitive shim (preallocate, file-datasync, directory-sync, sealed-read-map) | (a)(b)(c)(d) all IMPLEMENTED in the seam (a = `RandomAccessFile::preallocate`, #330) |
| Preallocation always on, active segment, in steps up to the roll size, wear/latency rationale | IMPLEMENTED (`SegmentWriter::reserve`, #330, #867); an explicit disable knob is deferred to #14 config |
| Logical extension along with the reservation (no per-commit `i_size` journal; seal truncates down; recovery + offline tools silent on all-zero tails, reports bounded at the last non-zero byte) | IMPLEMENTED (perf/r5): `StdFile::preallocate` = reservation + `set_len`-up; `seal`/`seal_compacted` truncate to the trailer end; recovery and `OfflineReader` report loss only for non-zero tails, bounded to the written span |
| A full disk | IMPLEMENTED (#867): the space is reserved before a record is accepted, and only this record is refused if there is none (`StorageError::DiskFull`). On a filesystem that cannot hold a reservation, the write finds it out ([WAL.md](WAL.md), "When the disk itself is full") |
| Per-OS preallocate (Linux `fallocate` + `FALLOC_FL_KEEP_SIZE` + `ftruncate`-up, macOS `fcntl(F_PREALLOCATE)` + `ftruncate`-up; Windows `SetEndOfFile`/`SetFileValidData` still SPECIFIED for #17) | IMPLEMENTED for Linux + macOS; any other Unix gets the sparse extension; Windows degrades to the no-op default |
| Segment recycling | RESOLVED: v1 NEVER recycles (ADR 0002); no generation stamp; recycling is a v2 nonce-safety decision |
| Build-matrix implications | FLAGGED to #17 |

See also: [WAL.md](WAL.md), [CONTRACTS.md](CONTRACTS.md),
[AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md),
[ADR 0002](adr/0002-segments-never-recycled-in-v1.md),
[ADR 0001](adr/0001-log-is-wal.md), [RISK_REGISTER.md](RISK_REGISTER.md).
