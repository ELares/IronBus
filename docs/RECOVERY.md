# The recovery model: cut off the unfinished end, give up only what is damaged

This document is the authority for IronBus's RECOVERY MODEL: how `Log::open`
turns a crashed-or-corrupted on-disk data directory back into a consistent,
durable log; the exact predicate that decides whether a frame is intact; the
exhaustive decision table over every recovery situation; the decidable boundary
between a torn tail and damage; the one safe recovery behavior v1
ships; and the older draft mechanisms it deliberately supersedes.

It RATIFIES the architecture that is already merged and tested. It is derived
from and cross-checked against the source. Where the older draft criteria in
[#43](https://github.com/ELares/IronBus/issues/43),
[#53](https://github.com/ELares/IronBus/issues/53),
[#57](https://github.com/ELares/IronBus/issues/57), and
[#58](https://github.com/ELares/IronBus/issues/58) diverge from the shipped
code, the CODE wins and the divergence is flagged inline. Those drafts describe a
byte-by-byte search for the next two valid records; IronBus does NOT search, and
section 5 records exactly why.

For the shared invariants (I1 to I8) and the canonical glossary see
[INVARIANTS.md](INVARIANTS.md); for the durability contract see
[DURABILITY.md](DURABILITY.md); for the byte-level on-disk layouts see
[CONTRACTS.md](CONTRACTS.md); for the WAL-is-the-log model and the file lifecycle
see [WAL.md](WAL.md); for the loss-report schema see
[the `ironbus.loss-report.v1` schema](schemas/loss-report.v1.md); for the
compatibility rules see [COMPATIBILITY.md](COMPATIBILITY.md).

## The one honest headline

IronBus recovery keeps every record that it can find without searching for it, and
reports every other one.

> Recovery validates frames forward from the durable floor. The log ends where
> writing stopped, and a record that was not written to its end is cut off there. A
> damaged record before that is given up BY ITSELF, as one bounded, typed, reported
> loss event: it keeps its offset, and the records behind it are kept. Recovery only
> gets past it by way of an intact header, the length at the end of a record, or the
> end of what was written. It never scans for the next valid magic. If none of these
> leads to a certain place, the log ends at the damage, and everything behind it is
> one reported loss event.

This is about the NEWEST segment of a log: the one that was written to last, and the
only one that a crash can cut off. If a finished segment is damaged, the broker does
not start unless it is told to give the damaged records up, and then it keeps all
others too (section 3.6).

A record magic alone is not a resync authority under the #5 frozen format, so
resuming at a later magic is exactly the unsafe move the format was frozen to
prevent. That is why there is no "find the next valid record boundary" mechanism
here (section 5).

The whole model rests on three properties that are already proven in the merged
tests:

1. A torn or unsynced tail (the common power-loss case) is TRUNCATED to the last
   intact record and is NOT counted as data loss (it was never acked data).
2. A damaged record costs itself and nothing else, as long as it is certain what
   comes behind it. It is reported, and it DOES count as data loss. So does
   everything behind the damage if that is not certain.
3. A checksum-valid frame whose sequence is out of order is never accepted. It is
   given up like a damaged one if it is certain what comes behind it. Otherwise it is
   a HARD, fail-closed error (`RecoveredSequenceMismatch`), and nothing is truncated.

---

## 1. The recovery model, ratified

### 1.1 The durable floor and always-forward validation

Recovery never trusts a stored summary over the bytes. It establishes a
conservative DURABLE FLOOR and then validates strictly FORWARD from it, accepting
only what the bytes themselves prove.

- **Segment header is the per-segment floor.** Each segment is opened by
  validating its 64-byte header (magic, version `== 1`, `checksum_algo`, and the
  header CRC over bytes `[0, 60)`). A segment whose header does not validate is
  not partially recovered; the whole segment fails closed (section 3.4). The
  validated header's `base_offset` / `base_seq` are the floor the records are
  validated against. See `SegmentReader::open` and `SegmentHeader::decode`.

- **The footer is a CANDIDATE, never an authority on its own.** The trailing
  32 bytes are decoded as a footer CANDIDATE and trusted as a seal ONLY when the
  body independently agrees: the record region must decode cleanly up to exactly
  the footer start, and the footer's `record_count` and `last_seq` must match the
  recovered records. A footer that disagrees with the body (a torn sealed tail,
  or 32 trailing bytes that merely look like a footer, coincidentally or forged
  through record payload) is NOT trusted, and the segment is recovered as
  unsealed, or as a damaged one if there is a later segment (section 3.6). In the
  newest segment, it only counts if the records before it are damaged and nothing else
  tells where the last one ends (section 3.1). Only a
  body-consistent footer that names a DIFFERENT `segment_id` is
  a hard error (a recycled or mixed-up file). See `SegmentReader::scan` /
  `scan_recovery`, tests `footer_disagreeing_with_body_is_not_trusted`,
  `footer_overlapping_record_data_is_not_trusted`,
  `corrupt_footer_crc_still_recovers_records`.

- **The checkpoint is a conservative floor, never a ceiling.** The per-group ack
  cursor checkpoint (`cursor.ckpt`, two slots, alternate-by-parity, higher-seq
  valid-CRC slot wins) regresses to the prior durable value on a torn write
  rather than reading a torn or invented one. It bounds delivery state from
  below; it can never advance recovery past a record the log bytes do not prove
  durable. If it is beyond the end of the log, it is limited to that and written again
  (I5b in [INVARIANTS.md](INVARIANTS.md)). See `crates/ironbus-storage/src/checkpoint.rs` and the checkpoint
  model in [CONTRACTS.md](CONTRACTS.md).

- **What recovery has accepted is durable before anybody gets it.** The records that a
  killed broker has written, but not synced, are still in the files when it starts again,
  and only a power loss takes them away. So a start syncs the newest segment, and the
  directory if there is nothing in that segment yet. All other segments were synced before
  the next one was created. This includes the length of the file: the killed broker can have
  cut something off. If this fails, the log is not opened. The exception is a full
  disk: some systems, such as APFS, may notice only at a sync that there is no space for what
  they have accepted. Then the log is opened with a warning, so that consumers can read it.
  The records are as safe as before the start, and the next commit that succeeds makes them
  durable. See `Log::finish_newest`.

Recovery is a PURE FUNCTION of the durable bytes (invariant I4): recovering twice
from the same image yields identical records, consulting no wall clock and no
ambient state.

### 1.2 The intact-record predicate

A record frame is INTACT (a valid frame) if and only if ALL of the following
hold, checked in this order. This is the single predicate every recovery decision
turns on. It is the same predicate stated in [CONTRACTS.md](CONTRACTS.md) under
"Relationships and limits" and implemented in
`crates/ironbus-core/src/codec.rs` (`decode` and the length-only `decoded_len`):

1. `magic` equals `RECORD_MAGIC` (`0x4942`).
2. `version` equals the v1 `FORMAT_VERSION` (`1`).
3. `header_crc` (CRC32C over header bytes `[0, 32)`) matches.
4. The trailing `total_len` (the second u32 of the 8-byte trailer) equals the
   total frame length computed from the header fields. This is the length
   SENTINEL: the frame self-describes its length, and the on-disk length field
   must agree with the computed one or the frame is rejected (`BadLength`).
5. `body_crc` (CRC32C over the body) matches.
6. If the `HAS_XXH3` flag is set (stored body at or above
   `XXH3_PAYLOAD_THRESHOLD` = 64 KiB), the optional 8-byte xxh3-64 over the same
   body range matches.

CRC32C is the resync-gating checksum: it is verified BEFORE the xxh3-64, so a
corruption the CRC catches is always reported as a body-CRC failure, never as an
xxh3 failure. The derived bits (`HAS_KEY`, `HAS_XXH3`) must agree with the stored
lengths or the frame is malformed. A frame that fails any clause is NOT intact, and
is never delivered (the kind of failure picks the reason code, section 2).

`timestamp` NEVER participates in this predicate, and NEVER participates in
ordering or classification. Producer timestamps are advisory data, not
monotonic, and a clock regression is not corruption. Recovery reconstructs the
per-segment MAX timestamp (not the last) purely for the age-retention reaper,
never for any decision. This is invariant I6 (ordering never consults the wall
clock); see `scan_body_streaming` in `crates/ironbus-storage/src/segment.rs` and
I6 in [INVARIANTS.md](INVARIANTS.md).

### 1.3 The end of the log, and damage before it

Recovery walks records forward from the segment header end, one frame at a time
(a streaming scan whose peak memory is the largest single record, not the whole
region, #156). It maintains `valid_end`, the byte offset just past the last
record. When it comes to a frame that is not intact, there are three cases, which
section 3.1 tells apart:

- **Torn tail (not data loss).** The bytes after the last intact record cannot
  form a whole record because they were never fully written: they are fewer than
  the shortest record has, or the header is intact but the declared frame
  runs past what was written (a partial body or trailer). Recovery TRUNCATES the
  newest segment to `valid_end`, reports a `TornTail` loss over the bytes behind it
  that is EXCLUDED from the data-loss total, and resumes appending at `valid_end`.
  This is labeled NOT data loss because no
  acked record is ever in the truncated tail (invariant I2, see
  [DURABILITY.md](DURABILITY.md)).

- **Damage (data loss, bounded and reported).** The record was written to its end,
  but its checksum or sentinel fails (a flipped header byte, a flipped body byte, a
  bad length sentinel, a bad xxh3). Recovery gives up this record and goes on behind
  it. The record keeps its offset, and a consumer that gets there is told that it is
  lost (section 3.5). When recovery is through, it FINISHES the segment: it cuts off
  what is behind the last record, writes a footer that says how many records are
  damaged, and lets the log go on in a new segment. So nothing is ever written behind
  damage, and the next start knows that this damage is nothing new (section 3.6).

  A power failure can look the same. If several records were being written, the disk can
  have a later one, but not the one in front of it. Nobody has got a confirmation for any
  of them then. But nothing in the file says so, and if a synced record was damaged
  instead, the ones behind it were confirmed. So recovery keeps them, and reports the loss
  in both cases. A producer that sends the lost ones again can store them, also if they have
  numbers ([CONTRACTS.md](CONTRACTS.md#producer-mark-on-disk-behind-the-headers-conditional)).

- **Damage that nothing certain follows (data loss, bounded and reported).** The
  header of a record is damaged, and what was written does not end with a whole
  record either, for example because a power cut tore that one off. Nothing tells how
  many records there were in between. Recovery STOPS at the damage and drops
  everything from there on as ONE typed loss event that DOES count as data loss. Then
  it truncates and resumes as it does with a torn tail.

Whatever is dropped is recorded as a structured `LossEvent` (segment id, start and
end byte offsets, bytes skipped, how many records were lost, and a `ReasonCode`) in a
versioned `LossReport`, so no skip or truncation is ever silent. The number of records
is exact for damaged ones, and a lower bound of at least 1 for a dropped tail. The loss
is never partial WITHIN a record: a frame either passes its checksums whole or is not
delivered. See `SegmentReader::scan_newest` in `crates/ironbus-storage/src/damage.rs`,
`Log::recover` in `crates/ironbus-storage/src/log.rs` and the schema in
`crates/ironbus-storage/src/loss.rs`.

The shared WAL (`--storage-mode shared-wal`) ends at the first damaged record all the
same, and counts every record behind it as lost (`LogConfig::cut_at_damage`): nothing
tells which stream the damaged record belongs to, and the later records of that stream
would get the wrong offsets.

### 1.4 The I3 bounded-loss caps (fail closed)

Recovery refuses to accept UNBOUNDED silent loss. Before it changes a segment, it
checks the loss report against the I3 caps:

- **Per-event cap:** 64 MiB (`PER_EVENT_BYTE_CAP`). No single dropped span may exceed
  it. `--max-segment-bytes` makes no difference, because a segment can be longer than
  that: it takes at least one message, however large, and an older one may come from a
  time with another setting.
- **Global cap:** 1% of durable bytes, or the per-event cap if that is more.
  Otherwise, a small log could not lose a single message.

A torn tail does not count (section 1.3). It is as long as what was being written when
the crash came: a large message, or with a relaxed durability level a whole segment.

If either cap is exceeded, `Log::open` returns
`StorageError::ExcessiveRecoveryLoss(CapViolation)` and FAILS the open rather than
silently dropping more than the caps allow. See `Log::settle_losses`,
`LossReport::check_recovery` in `loss.rs`, the I3 checker
`check_bounded_loss` in `crates/ironbus-storage/src/invariants.rs`, and I3 in
[INVARIANTS.md](INVARIANTS.md). Tests:
`a_recovery_may_lose_one_event_or_one_percent`,
`a_torn_tail_does_not_count_towards_the_caps`,
`recovery_fails_closed_when_loss_exceeds_the_per_event_cap`,
`a_loss_above_the_caps_is_refused_all_the_same`,
`a_large_message_can_be_lost_from_a_small_segment`.

### 1.5 The fault schedule is SEEDED and replayable (#384)

The crash classes above are exercised two complementary ways, both fully
deterministic:

- **The ARMING model** (`crates/ironbus-storage/src/fault.rs`): a test arms ONE
  specific fault (a failed fsync, a torn write, a checksum flip, a short read, a
  `sync_dir` publish failure) at a chosen boundary. The point gates in
  `crash_recovery.rs` use this to pin a named crash situation to a named outcome.
- **The SEEDED model** (`crates/ironbus-storage/src/sim.rs`): a single seeded
  in-tree PRNG (`SplitMix64`, ~15 lines, no external RNG crate) drives EVERY fault
  decision (which op class faults, and which fault), so a whole crash workload is a
  pure function of one `u64` seed. A `FaultSchedule` records the fault/op EVENT
  TRACE, so a run is fully replayable: re-running with the printed seed reproduces
  the identical trace and the identical recovery.

Two gates in `crates/ironbus-storage/tests/seeded_faults.rs` give the seeded model
teeth: the SAME-SEED determinism gate runs one workload under one seed twice and
asserts an identical event trace AND an identical recovered-log hash (stronger than
the disk-image equality the `determinism.rs` gate already checks), while asserting a
DIFFERENT seed varies the schedule (so the gate is not vacuous); and a per-PR
fixed-256-seed recovery sweep drives faults through the crash + recovery path and
asserts I1 to I4 hold under a few-second budget, PRINTING the seed of any failing
case so it replays exactly (`cargo test`, deterministic, no flaky cron). A
recovery-side arm injects a fault DURING recovery and requires the invariants hold
on success or a clean typed error (never a panic).

Each night, `scripts/ci/new-seeds.sh` runs these tests, and all others that make up
from a seed what happens, with seeds that nobody has tried yet. It prints a number
before each round. `IRONBUS_SEEDS=<number> cargo test <name of the test>` repeats it.

Out of scope for #384, still open: the broader ASYNC-SCHEDULER seam (#119, #151)
that would also seed the ORDERING/interleaving of concurrent operations, and the
cfg-guarded sim-mode lint deny-list (reject `now()` / real-thread-spawn /
unordered-map iteration in sim mode). This PR scopes to the highest-value parts: the
seeded FAULT schedule, the same-seed gate, and the seed sweep.

---

## 2. The exhaustive decision table (#43 core deliverable)

One row per recovery situation, mapping the observable on-disk condition to the
single action recovery takes, the resulting `LossReport` reason code (or none),
whether the span counts as DATA loss, and the owning code symbol or test. The
predicate (section 1.2) is the same for every row; the rows differ only in WHICH
clause failed and WHERE. Rows 3 to 12, 15 and 17 are about the newest segment. In a
finished one all of these are damage, which is row 18.

"Give up" in rows 6 to 12 and 15 means: if a certain place follows (section 3.1), only
the records up to there are lost, everything behind them is kept, and the segment is
finished. If not, the span from this frame to the end of what was written is dropped.

| # | Observable condition | Action | Reason code | Data loss? | Owning code symbol / test |
|---|---|---|---|---|---|
| 1 | Clean sealed segment: body decodes intact up to the footer, footer body-consistent and same `segment_id` | Trust the seal; all records recovered, segment sealed | none | no | `SegmentReader::scan_recovery` footer branch; `seal_then_scan_reads_footer_and_records` |
| 2 | Clean active segment: body decodes intact to EOF, no footer | All records recovered; resume appending at `valid_end` | none | no | `scan_body_streaming` clean path; `write_then_scan_roundtrip`, `scan_recovery_agrees_with_scan_across_shapes` |
| 3 | Short/truncated final record: less than the shortest record was written after the last intact one | Truncate to `valid_end` | `TornTail` | no | `scan_newest`; `torn_tail_partial_record_header`, `a_record_that_is_cut_off_is_no_damage` |
| 4 | Over-running `total_len` at the end: header intact but the declared frame runs past what was written (partial body or trailer) | Truncate to `valid_end` | `TornTail` | no | `scan_newest`; `torn_tail_partial_record_body`, `torn_tail_partial_record_trailer`, `a_record_that_is_cut_off_is_no_damage` |
| 5 | Nothing but zeros up to EOF | Truncate to `valid_end`, silently: this is space that was reserved for more records and never written | none | no | `RecoveryScan::tail_loss`; `all_zeros_record_region` |
| 6 | Zeros where a record should start, with something else behind them | Give up | `CorruptRecordHeader` | yes | `decoded_len` `BadMagic`; `power_cut_with_a_holed_unsynced_tail_loses_no_acked_record` (NOTE: differs from the draft, see below) |
| 7 | Bad record `magic` mid-log | Give up | `CorruptRecordHeader` | yes | `decoded_len` `BadMagic`; `bad_record_magic` |
| 8 | Unsupported record `version` mid-log | Give up | `CorruptRecordHeader` | yes | `decoded_len` `UnsupportedVersion`; `unsupported_record_version` |
| 9 | Bad `header_crc` mid-log (valid magic, flipped header byte) | Give up | `CorruptRecordHeader` | yes | `decoded_len` `BadHeaderCrc`; `flipped_record_header_crc`, `planted_false_magic_in_a_header_is_rejected_at_the_header_crc` |
| 10 | Bad `body_crc` mid-log (header intact, flipped body byte) | Give up | `CorruptRecordBody` | yes | `decode` `BadBodyCrc`; `flipped_record_body_crc`, `planted_false_magic_mid_log_is_rejected_at_the_checksum` |
| 11 | Bad `total_len` sentinel mid-log (length field disagrees with computed total) | Give up | `CorruptRecordBody` | yes | `decode` `BadLength`; covered by the body-validation path in `scan_body_streaming` (`codec::decode` rejects) |
| 12 | Bad xxh3-64 on an over-threshold record (CRC32C passes, xxh3 flipped) | Give up | `CorruptRecordBody` | yes | `decode` `BadXxh3`; `flipped_xxh3_field_on_over_threshold_record` |
| 13 | Damaged segment header: bad `magic`, bad header CRC, or a `base_offset` or `base_seq` so high that the numbers of the records could overflow | Read the segment without its header and write the header again, if an intact record proves what was in it (section 3.4). Otherwise fail closed; no partial recovery | none | no, or n/a (open fails with a typed `SegmentHeader`) | `scan_without_header`; `damaged_headers.rs`, `flipped_segment_header_crc`, `all_zeros_whole_segment_fails_closed` |
| 13a | Unsupported `version` or `checksum_algo` in a segment header | Fail closed: a newer version may have written the segment. If only that byte is damaged, the checksum shows it (row 13) | none | n/a (open fails with a typed `SegmentHeader`) | `SegmentError::is_damage`; `unsupported_segment_header_version`, `unsupported_segment_header_checksum_algo` |
| 14 | Segment file shorter than a 64-byte header | If it is the newest one, and the first of the log or behind an intact one: create it again (section 3.4). Otherwise fail closed, typed structural error | `CorruptSegmentHeader` with 0 bytes, or none (typed `SegmentError::Truncated`) | no, or n/a (open fails) | `SegmentReader::open` length guard; `short_file_is_typed_truncation_not_io`, `truncated_short_segment_header` |
| 15 | Valid frame whose `seq != base_seq + index` mid-log (recycled / mixed-up frame) | Give up if a certain place follows. If not, fail the whole recovery closed; never accepted, never truncated past | `SequenceGap`, or none (hard `StorageError`) | yes, or n/a (open fails) | `scan_newest`, `scan_body_streaming` seq check -> `RecoveredSequenceMismatch`; `a_wrong_record_in_the_newest_segment_costs_only_itself`, `scan_recovery_reports_a_recycled_frame_with_a_bad_seq`, `recycled_frame_with_a_stale_sequence` |
| 16 | Body-consistent footer that names a DIFFERENT `segment_id` | Fail closed (recycled / mixed file) | none (typed `FooterSegmentMismatch`) | n/a (open fails) | `scan_recovery` footer branch; `footer_from_wrong_segment_is_rejected`, `footer_header_segment_id_mismatch` |
| 17 | Footer present but disagrees with the body (lying count, overlapping record data, or torn footer CRC) | Distrust the seal; recover the valid prefix as UNSEALED | `TornTail` only if trailing non-record bytes remain, else none | no | `scan_recovery` candidate rejection; `footer_disagreeing_with_body_is_not_trusted`, `footer_overlapping_record_data_is_not_trusted`, `corrupt_footer_crc_still_recovers_records`, `truncated_footer_recovers_records_unsealed` |
| 18 | Records in a non-final segment are damaged, or missing at its end | Fail closed (typed `Damaged`) and change nothing or, with `--damaged-segments accept`, give up the damaged records only (section 3.6) | the reason of rows 3 to 12, or `SequenceGap` | yes | `scan_ordinary`, `settle_losses`; `damaged_reads.rs` `restart::*` |
| 18a | The footer of a non-final segment is damaged, its records are not | Write the footer again | none | no | `settle_segment`; `restart::a_lost_footer_costs_nothing`, `non_final_segment_without_its_footer` |
| 18b | As row 18a, but nothing tells how many records there were | Fail closed | none (typed `UnsealedPredecessor`) | n/a (open fails) | `scan_finished`; `restores_a_lost_footer_only_if_the_next_segment_fits` |
| 19 | Segment base offset/seq does not continue from its predecessor (gap or overlap) | Fail closed | none (typed `SegmentChainBroken`) | n/a (open fails) | `scan_recover_chain`; `segment_chain_gap` |
| 20 | Recovery would drop more than the I3 caps allow (one oversize event, or a cascade over 1% of durable bytes) | Fail the open closed; freeze rather than accept unbounded silent loss | n/a (the report is built, then `check_caps` rejects it) | n/a (open fails) | I3 block of `Log::recover` -> `ExcessiveRecoveryLoss`; `recovery_fails_closed_when_loss_exceeds_the_per_event_cap` |

Notes that keep the table honest against the merged code:

- **Rows 5 and 6 differ from the draft.** The #43 / #53 drafts assert that a zero-fill
  or all-0xFF run to EOF is ALWAYS a torn tail. In the shipped code, zeros up to EOF
  are not reported at all, because every segment that is being written to ends in
  them ([PREALLOCATION.md](PREALLOCATION.md)). Zeros with something else behind them
  are read as a frame and rejected at the magic check, so they are reported as
  `CorruptRecordHeader` (code 2), NOT `TornTail` (code 1). This is conservative (after a
  power cut they can also be a write that never got to the disk while a later one did,
  and then nobody had been told that these records are safe), but it is a real
  divergence from the draft wording and is recorded as such, not smoothed over.
- **Rows 13 to 20 are not `LossReport` rows**, except row 18. A segment-level or
  chain-level fault costs nothing or fails `Log::open` with a typed `StorageError`,
  but it never produces a loss; recovery never silently serves a structurally
  inconsistent log. `CorruptSegmentHeader` (reason code 4) is only produced with 0 bytes,
  for a segment that is created again because nothing was ever in it (row 14).
  `SequenceGap` (reason code 5) is only produced if a record with the wrong
  sequence is given up (rows 15 and 18).
- Every row maps to a code symbol AND, where one exists, a named test. The only
  rows without a dedicated single-purpose test are row 11 (the `BadLength`
  sentinel mismatch, exercised through the general `codec::decode` rejection path
  and the single-bit-flip sweep rather than a hand-built fixture) and the
  reserved-but-unproduced reasons noted above; no row is left unmapped.

---

## 3. Torn tail versus damage, and newest-segment handling (#53 / #58)

### 3.1 The decidable classification

The boundary is a DETERMINISTIC function of the durable bytes, not a heuristic and
not a search. When the frame at offset `O` of the newest segment fails the intact
predicate, recovery asks two questions.

**Is it certain what comes behind this record?** It is in one of these cases:

- The header of the record is intact, and another intact header is where the record
  ends, with the next sequence.
- The header of the record is intact, and the record ends where the written part of
  the file ends.
- The header may be damaged, but the written part of the file ends with the length of a
  last record, which leads back to where that one starts. It is this record, or the one
  right behind it, or a later one whose intact header says which one it is.
- None of these is the case, but the file ends with an intact footer of this segment, and
  there is space for as many records as it says. This happens if a crash came before the
  next segment was there, or if the disk was full then. Without this, the offsets of the
  last records would go to new messages.

Then the record at `O` was written to its end, and is DAMAGED. Recovery finds out which
records before the certain place are still intact, in the way of section 3.5, gives up
the others, and goes on. (Rows 6 to 12 and 15.) If these records end before the certain
place, that was inside a message whose writing was interrupted, and recovery goes on
behind them.

**If not, why did the frame at `O` fail?**

- It is a TORN TAIL when the bytes at `O` cannot form a whole record because they
  were never fully written: less was written there than the 44 bytes of the shortest
  record, or the header is intact but the declared `total_len` runs past the end of
  the written part. Action:
  truncate to `O`, report `TornTail`, exclude from data loss, resume. (Rows 3 and 4.)
- It is DAMAGE when the bytes at `O` ARE a whole frame's worth but a
  checksum or sentinel fails: a bad magic, a bad
  `header_crc`, a bad `body_crc`, a bad length sentinel, or a bad xxh3. Action:
  drop `[O, end of the written part)` as one reported `CorruptRecordHeader` or
  `CorruptRecordBody` event, count it as data loss, truncate, resume. (Rows 6 to 12.)

The written part ends with the last byte that is not zero. Behind it there can be space
that was reserved for more records ([PREALLOCATION.md](PREALLOCATION.md)). A record ends
with its length, which is never zero, although its upper bytes usually are. So the last
record can end up to 3 bytes behind the written part. It can also end up to 32 bytes before
that, if a few bytes of a footer or of a torn record follow it. Recovery tries each of
these places. If the footer of this segment starts at one of them, or what a crash has left
of it (at least four bytes), the last record ends there, so a number in the footer is not
taken for the length of a record. The same goes for a length that leads back to an intact
record which ends somewhere else.

A message can contain anything, also bytes that look like a whole record. So a place does
not count if it can lie inside the record at `O`, or if there is too little space in
front of it for the records that should be there. What remains is a message that contains
a record with a fitting sequence or a footer of its own segment, whose own header is damaged,
and whose writing stopped right behind that.

### 3.2 The handoff to the quarantine path

Every span that counts as data loss is handed to the forensic QUARANTINE store
(#134) BEFORE anything in the segment is changed, as a COPY (never a move): the corrupt
bytes are captured under the `quarantine/` subdirectory for offline analysis. A torn
tail is NOT quarantined (it is not corrupt data). The split is the single
predicate `quarantine::is_corruption_skip(reason)`, which is `reason != TornTail`,
the SAME boundary `ReasonCode::is_data_loss` uses, so the data-loss total and the
forensic store always agree on what "corruption" means. The capture is
best-effort and never blocks or fails recovery, and it is capped (oldest blobs
evicted first). See `crates/ironbus-storage/src/quarantine.rs`
(`is_corruption_skip`, `quarantine_recovery_losses`) and `Log::settle_losses`.

This is the merged realization of the #53 / #58 "handoff to corruption-skip /
quarantine". The copy is for whoever wants to find out what happened. Recovery never
reads it again.

### 3.3 Newest-segment handling

The highest-id segment is the active one unless it is sealed or has damaged records:

- **Sealed highest segment (crash after sealing, before the next was created):**
  recovery ROLLS FORWARD. The sealed segment's record bytes join the sealed
  total, and a FRESH segment with `last_id + 1` is created continuing the offset
  and sequence space, so appends start in a clean segment. See the
  `scan.footer.is_some()` branch of `Log::recover` and
  `recovery_resumes_an_empty_active_segment_after_a_completed_roll`.
- **Unsealed highest segment (the normal active case):** recovery
  TRUNCATES-AND-RESUMES. Any torn or unsynced tail is dropped to `valid_end`
  (with its loss event and quarantine copy), the file is truncated and
  `sync_all`'d, and the writer RESUMES at `valid_end` via `SegmentWriter::resume`
  with the recovered record count, last sequence, and max timestamp. See the
  `else` branch of `Log::recover`.
- **Unsealed highest segment with damaged records:** recovery FINISHES it and then
  ROLLS FORWARD as in the first case. It cuts off what is behind the last record and
  writes the footer (`settle_segment`). If the broker is stopped before the next
  segment is there, the next start goes on from the first case. The footer and the next
  segment need some space on the disk. Without it the start fails, and can be repeated
  once there is some.

### 3.4 A damaged segment header

A crash can come while a segment is created. Its header is the first thing that goes
into the new file, and is on the disk before the space for the records is reserved. So a
file that is shorter than a header has never held a record. If such a file is the newest
segment of a log, recovery logs that and creates it again. If older segments are there,
it does so for a file without its header and with nothing but zeros behind it too,
which earlier versions could leave behind.

In any other segment, the header has been damaged later. Nothing is lost by that, because
all that the header of an ordinary segment says is also known from elsewhere:

- The id of the segment is in the name of its file.
- The offset of its first record, which is also the sequence of that record, is 0 in the
  first segment of a log. For any other, it follows from the footer of the segment, or from
  the end of the segment before it, or it is the sequence that the first record has.
- When the segment was created is not known any more, but nothing uses that. It becomes 0.

Recovery reads the segment without its header, writes the header again, and logs that. This
is the same for the active segment and a finished one, and with both settings of
`--damaged-segments`. Records that are damaged in the same place are given up or refused as
in any other place (sections 1.3 and 3.6).

A compacted segment (section 6) has no such neighbor, because it was written later than the
segments around it. But its end says the same as its header, so recovery takes it from there.

It only does so with proof: one intact record in the segment must have the sequence that
follows for it, none may have another one, and no older ordinary segment may come after it. Or
the end of a compacted segment must be intact. Without that, or if the header may hold more
than what is known, it FAILS
`Log::open` CLOSED with a typed `StorageError`, whatever the setting, and changes nothing
(rows 13 to 14):

- No record in the segment can be read, or the file is shorter than a header.
- The segment is encrypted. Only its header says with which key.
- The segment is compacted, and its end is damaged as well (section 6 has an exception).
- The version or the `checksum_algo` in the header is not known. A newer version may have
  written the segment. But if only that byte is damaged, the checksum of the header is right
  for the known value, and so the header can be restored.
- It is the only segment of the log, older ones have been deleted, and its first record is
  damaged as well.

An operator then has to restore the segment from a backup, or to do without the log (section
3.6). The #58 draft proposed to quarantine a segment with a damaged header and to go on in a
fresh one. That would give up all its records, although they are intact. All of this is
pinned by `damaged_headers.rs`, `flipped_segment_header_crc`,
`unsupported_segment_header_version`, and `all_zeros_whole_segment_fails_closed`.

There is one case that an operator can settle with a command: the first segment of a log
is the only one, and all of it is zeros. Earlier versions left it like that if they were
stopped at the wrong moment while they created a stream, but it can also be a segment
that something has wiped. `repair --apply --force`, or a start with
`--damaged-segments accept`, begins this log anew.

---

### 3.5 Damage found while the broker runs (#1074)

Sections 1 to 3.4 are about the start of the broker. A record can also go bad
later, for example on worn flash. The broker notices when it reads the record,
because every read verifies the checksums.

A read returns the intact messages before the damage and stops there. The next
read starts at the damage, and finds out how far it reaches:

- If only the body of a record is damaged, its header still says where the next
  record starts.
- If the header is damaged too, the broker comes from the other end. Every record
  ends with its own length, so the segment can be walked backwards from any place
  where a record is known to start or the last one to end.

Neither way searches for a record magic (section 5). If the headers of two records
are lost, nothing tells where the records between them start, so these count as
damaged too. The seek index keeps such stretches short: it holds a known place
every 4 KiB, if it was built before the damage happened. The damage never reaches
beyond its segment. See `crates/ironbus-storage/src/damage.rs`.

In a compacted segment (section 6), an offset can be missing because the compaction has
dropped it. So the range that is given for the damage reaches from the intact message before
it to the one after it, unless the header of the damaged one is intact and tells its offset.

What happens then:

- The broker logs `found damaged records`, with the segment, the offsets and the
  position in the file ([METRICS.md](METRICS.md#logs)).
- A consumer group is moved past the damaged messages, and only those. Its consumer
  is told, with a `GapMarker` (reason `DAMAGED`) or a `Truncated`. A streaming
  fetch that starts at the damage gets the same notice first, then the messages
  behind it.
- `ironbus_damage_skips_total` and `ironbus_damage_skipped_records_total` count it.

A disk error, a file that has become shorter and a record that cannot be decrypted
are not taken for damage, because they may pass or may be the fault of a wrong key.
The fetch fails, the broker logs `reading messages failed`, nothing is skipped, and
the next fetch tries again.

In a [cluster](CLUSTER.md#damaged-files), other brokers most likely have these messages.
So nothing is skipped there. The broker ends, also if its disk cannot read something
any more, and another one goes on. Only if no other one can, a new broker starts on the
same node, and does what any broker does at its start.

The files are not changed. When the broker starts again, it gives up the damaged
records in the newest segment and lets the log go on in a new one (section 1.3). Damage
in a finished segment is a matter of the next section.

#### The broker looks for damage itself (#1451)

Nobody notices damage in a message that nobody reads, until the next start. That one goes on without the stream then, or is
refused (section 3.6), and there may be no backup any more from before the damage.

So a broker reads all messages on its disk once a day while it runs: those of all streams, the dead letters and the
transactions. The first time is a day after its start, which has read them, too. It takes at most an eighth of the time for
that, so that clients do not notice it. On Linux, it reads what is on the disk, also if the system still has it in its memory.
macOS cannot do that for one file. There, damage is only found once the system has forgotten it.

If something is damaged, the broker goes on, and changes nothing:

- The log has one line for each file, `a file of this broker is damaged` ([METRICS.md](METRICS.md#logs)).
- `ironbus_damaged_files` says how many there are, and the alert is `IronbusDamagedFiles`. `/readyz` stays `200`, but
  says it, too, so `ironbus server check` ends with exit code 3.

What to do then:

1. Look for the same file in your backups, before they are gone. A finished segment does not change any more, so that one is
   good if `ironbus verify --data-dir <backup>/data` finds nothing in it.
2. Until then, consumers get all other messages. The next start does something about the damage (section 3.6), so it is better
   to plan it: stop the broker, put the good file in the place of the damaged one, and let `ironbus verify` look at all
   files before you start it again. Without a good file, go on with section 8.4.
3. A disk that has done this once may soon do it again. It is time for a new one.

The brokers of a [cluster](CLUSTER.md#damaged-files) do all this by themselves, because the others have good files.

As long as the broker runs, it knows where each log ends. So it notices if the newest messages are gone from the disk: within
seconds if new ones come, else within a day ([section 8.7](#87-the-runbook-a-file-of-a-running-broker-is-gone)). What it does not
find is messages at the end of a log that get lost while it is stopped. Only if a group had confirmed them, the next start says so.

#### Small files are written again

Next to the messages there are small files, for example with the positions of the groups. Only a start reads them, and it has to go on
without what the disk has lost: a group gets all of its messages again, or a subject has no stream any more. But as long as the broker
runs, it has everything in its memory. So it writes these files again once a day, for the first time a day after its start, and
damage in them does not stay:

- how far each group is, and how often its messages were delivered, one group after the other,
- which subjects belong to which stream,
- with `--storage-mode shared-wal`, which messages of each stream are deleted. If that is lost, the broker does not start.

In a cluster, all brokers get these files anew, and each one also writes `node.ckpt` again, because it would not start without that.

The broker leaves out groups that it does not have in its memory: those of streams that it has closed (`--max-open-streams`), and
those that `--group-idle-evict-ms` has taken out. It does not write the other small files again either, because less depends on them:
without them, metrics start at 0 again, and something can be stored a second time, for example a very old message that its producer
sends again, or dead letters that were put back already.

### 3.6 Damage in a finished segment when the broker starts (#1133)

A segment is complete on the disk before the next one is started, so a crash cannot
damage it. If its records cannot be read up to its footer, the disk has lost or
changed something. Recovery then looks at every record of the segment, in the way of
section 3.5, and finds out which ones are damaged. How many there should be is in the
footer or, if that is damaged, follows from the offset at which the next segment
starts.

`serve --damaged-segments` decides what happens. In a [cluster](CLUSTER.md#damaged-files), it only counts if no
other broker has good files.

- **`refuse`** (the default). The log is not opened, and no segment is changed. The
  error names the first damage, by offsets, segment and position in the file. The
  broker's log has a line for each damaged segment. What that means for the broker
  depends on whose log it is, see below.
- **`accept`**. The broker gives the damaged records up and keeps all others. It
  reports each run of them as a loss event, copies its bytes to `quarantine/` (at most
  100 runs per start; the bytes also stay in the segment), and writes into the footer
  of the segment how many records are damaged. A consumer that gets there is told, as
  in section 3.5.

From then on the segment is taken as it is, with either setting: an operator starts
once with `accept`, and can leave it out again. The next start is refused again if
more records are damaged than the footer says. That includes damage which was first
found while the broker was running. If it is accepted, the report covers all damaged
records of the segment once more, because the footer only has their number.

A damaged footer or header (section 3.4) alone costs nothing. The broker writes it again and
logs that.

The setting does not count for the newest segment. There, recovery always gives the
damaged records up and logs it, because a power cut can leave the same picture: the disk
may have written the last messages in any order, so that some of them are missing in
between although nobody had been told that they are safe. A broker must be able to start
after that by itself.

The setting counts for every log of the broker: streams, dead letters and transactions.
A damaged record in the transaction log can be the one that says how a transaction ended.
The broker then asks the producer again, and the message of that transaction may arrive
twice.

These are refused with both settings:

- The header of a segment is damaged and cannot be restored (section 3.4), or a segment is
  missing or does not fit its neighbors (rows 13 to 14, 16 and 19). Section 8.7 says what you can do
  if one is missing.
- More would be given up than the caps allow (section 1.4).
- The damage is in the shared WAL (`--storage-mode shared-wal`). Every later message of
  the stream would get the wrong offset.

**What a refused log means for the broker.** If it belongs to a named stream, the broker
starts without that stream and serves all others. This includes a partition or priority
lane of the stream, and its dead letters. Whoever publishes to the stream, consumes it,
declares it or asks about it gets an error that says why it is not available. The
damaged files stay as they are, and above all no empty stream takes their place. The broker
counts as ready, so watch the metric `ironbus_streams_unavailable`, or use
`ironbus server check`, which exits with `3` then. The text of `/readyz` has the number of
these streams, and the broker's log has their names. If damage is refused in any other log,
the broker does not start.

The same goes for a stream that was closed because others were used more
(`--max-open-streams`) and is opened again while the broker runs.

A stream stays unavailable until the broker is started again. Stop it, run
`ironbus verify` to see what is damaged, and then restore the segment from a backup or
give the damaged records up, as described above. If neither is possible, the stream can
start anew: move its folder out of the data directory (`verify` names the damaged log in
it). Its messages, its dead letters and the positions of its consumers go with it. If only its
dead letters are damaged, `ironbus dlq purge --stream <name> --force` deletes these alone.

Only damage counts here. If a stream cannot be opened for another reason, for example
because a key is missing, too many files are open, or a newer version has written its
files, the broker does not start, because that is seldom about one stream alone. The one
exception is a partitioned or priority stream whose creation was interrupted. The next start
creates the partitions it lacks, and if there is no space for them, only this stream is
unavailable.

A broker that cannot create a new stream refuses the declaration and removes what there is
of the stream at once, so the next start does not find it. If the partitions that were
created cannot be removed either, the stream is unavailable until then.

At a start there is no seek index yet. If the headers of two records in a segment are
damaged, all records between them count as damaged. This is also true for the newest
segment.

The offline commands (section 8) read a damaged segment with the same code. `verify` and
`scrub` say which records are damaged, and whether that keeps the broker from starting or
which streams it does without.
`repair --apply --force` gives them up as a start with `accept` does. `peek` and `dump` show
all other records, and what is missing.

---

## 4. Recovery modes (#58): one behavior, one choice

IronBus v1 ships ONE safe recovery behavior:

- Cut off a torn tail (truncate, resume, no data loss).
- Give up damaged records in the newest segment (report, quarantine, count as data
  loss) and keep all others. If nothing certain follows the damage, drop everything
  behind it in this segment too.
- Fail closed on damage in a finished segment, on a cap breach (I3), on an
  out-of-order sequence that nothing certain follows (`RecoveredSequenceMismatch`), and
  on any segment-level or chain-level fault. For a named stream, that concerns only this
  stream (section 3.6).

There is one choice: with `--damaged-segments accept` an operator gives up the damaged
records in finished segments, and only those (section 3.6). That weakens none of the
other rules, the caps included.

The #58 draft proposed THREE modes selectable via #14: `resync` (default),
`strict` (fail-closed, exit nonzero, loud banner), and `salvage` (skip-any, no
resync gate), with a one-time loud startup banner and the active mode surfaced
via #15. NONE of those modes exist today and they are NOT claimed here.
`--damaged-segments accept` is not `salvage`: it never searches for a record.

What IS worth noting honestly:

- The shipped single behavior already absorbs the SAFE half of the draft `strict`
  mode: a cap breach, damage in a finished segment, or a segment-level fault already
  fails the open closed with a typed error, which is the loud, fail-closed
  outcome `strict` aimed at (it simply is not separately selectable, because it is
  the default).
- A `salvage` (skip-any) mode would REQUIRE the forward-resync primitive that #5
  deliberately froze out (section 5), so it cannot be added as a config knob
  without first reopening that format decision.

A future selectable strict-versus-default recovery mode is therefore a possible
[#14](https://github.com/ELares/IronBus/issues/14) config knob, recorded here as a
candidate, NOT as shipped. If it is ever added it would expose the EXISTING
fail-closed behavior under a name and surface the active mode via #15; it would
not add a new unsafe salvage path.

---

## 5. Superseded mechanisms (#57): no two-record resync, no scan window, no poison set

The #57 / #53 / #43 drafts specified a forward RESYNC primitive to find the next
valid record boundary after a corrupt record and RESUME reading the segment:

- a byte-by-byte scan from the end of the corrupt record,
- requiring TWO consecutive CRC-valid records before accepting a resync boundary,
- a configurable SCAN WINDOW (default 8 MiB) clamped to the segment end,
- an in-memory POISON SET keyed by offset so repeated hot reads short-circuit,
- returning `(resync_offset, lost_start, lost_end, lost_bytes)` to keep reading.

ALL of these are SUPERSEDED and are NOT implemented, deliberately. Recovery does go on
behind a damaged record, but it never searches for the place. It follows what the records
say about their own length, and stops if that leads nowhere (section 3.1):

- **The format authority rationale (#5).** The frozen v1 format and #5 froze the
  rule do-not-use-magic-alone-for-resync: a 2-byte record magic
  (`RECORD_MAGIC = 0x4942`) appears all over ordinary payload bytes, so a scanner
  that locks onto the next magic can resync onto garbage. The two-record gate was
  the draft's mitigation, but without a scan there is no need for it. This is proven by
  `planted_false_magic_mid_log_is_rejected_at_the_checksum`: a real
  `RECORD_MAGIC` plus a plausible version byte is PLANTED inside a middle record's
  body. Recovery gives up exactly this record and goes on where its intact header says
  that it ends, without ever looking at the planted magic. The header variant
  `planted_false_magic_in_a_header_is_rejected_at_the_header_crc` shows a valid
  magic is necessary but not sufficient: the header CRC still rejects it, and recovery
  comes to the end of this record from behind.
- **No scan window, no poison set.** With no forward scan there is no O(window)
  cost to cap and no per-read re-scan to memoize, so the 8 MiB window and the
  poison-set memoization have no implementation to attach to. They are recorded
  here as superseded, not deferred.

Earlier versions did not go on at all: recovery dropped `[bad_frame, EOF)` of the active
segment whole. That kept the recovered records a prefix of the durable order, but one
flipped bit cost every message behind it in that segment, up to 64 MiB of them, although
they were intact and their producers had been told that they are safe. New messages then
got the same offsets again.

---

## 6. Compacted segments (#337, #836)

Key-based compaction ([COMPACTION.md](COMPACTION.md)) writes the messages that are left of
some finished segments to a new one, and then deletes the old ones. The new segment has the
highest number of all at that moment, although its messages are among the oldest. Its end says
for which offsets it stands. A crash can leave the new segment and some or all of the old ones
behind. Which of them count follows from the files alone:

1. **All segments are scanned**, each on its own. A compacted one is read like a finished one
   (section 3.6), with one difference: any offset that is higher than the one before it is right.
2. **The compacted ones are looked at, the last one first.** If one is intact, it replaces every
   older segment whose offsets are all in its range. If it is not, but the older segments still
   have its whole range, these stay and the new one goes: usually the crash came before it was
   finished, and then it was not needed yet. If they do not have it all, the new segment is
   damaged, and nothing else has its messages. It stays.
3. **The segments that are left must follow each other** without a gap, sorted by their offsets
   (rows 18b and 19).
4. The files that lost are deleted, but not before everything else about the start is certain, and
   not before the compacted segments are safe on the disk. That is no loss. If it fails, it is
   tried again later.

So a compacted segment that cannot be read as a whole is **never deleted because of that**.
Damage in it is damage in a finished segment (section 3.6): the start is refused, or, with
`--damaged-segments accept`, the damaged messages are given up and all others stay. A damaged
header or end alone costs nothing:

- The header is written again from what the end says.
- The end is written again. It then stands for all offsets between the segments next to it. If
  neither the footer nor the block behind it can be read, nothing says how many messages there
  were. If the messages do not go up to the segment after it, the last ones may be gone, and one
  lost message is reported for that place.
- If both are damaged, the log is not opened, with either setting. There is one exception: no older
  ordinary segment is left, the segment after it still says where it starts, and there is a
  message for each offset up to there.

Two limits: a compacted segment that is blank as a whole looks like a new segment that was never
used. If the log is not complete without it, the log is not opened. But if it was the first one,
nothing else says that there was something before the second one. Then the log begins there, and
an entry for 0 bytes in the loss report is the only trace. If several files are damaged at once,
so that the segments no longer follow each other, the log is not opened (`SegmentChainBroken`),
and nothing is changed.

All of this is a function of the bytes on the disk (I4), and the end of the log never moves back.
It is tested in `compaction.rs`, `compaction_crash.rs` and `housekeeping.rs` (crashes at every step)
and in `damaged_compacted.rs` (damage in every byte, and thousands of random combinations), all in
`crates/ironbus-storage/tests/`.

---

## 7. Cross-references and consistency

- The intact-record predicate (section 1.2) is identical to the one in
  [CONTRACTS.md](CONTRACTS.md) ("A record is intact only when ...") and is the
  `codec::decode` / `codec::decoded_len` implementation.
- The torn-tail-is-not-data-loss rule (section 1.3) and the I3 caps
  (section 1.4) are the I1 / I3 invariants in [INVARIANTS.md](INVARIANTS.md) and
  the loss schema in
  [the `ironbus.loss-report.v1` schema](schemas/loss-report.v1.md).
- The guarantee that a power loss only costs the unfinished end (section 1.3) is the
  recovery half of the I2 ack-implies-durable contract in [DURABILITY.md](DURABILITY.md).
- The newest-segment roll-forward and truncate-and-resume (section 3.3) are the
  recovery entries of the WAL file lifecycle in [WAL.md](WAL.md).
- The frozen, never-recycled `segment_id` rule that makes a recycled-frame
  sequence mismatch a hard error (row 15) is the compatibility rule in
  [COMPATIBILITY.md](COMPATIBILITY.md).

### Divergences from the older drafts, recorded not invented

| Draft expectation | Shipped reality | Where |
|---|---|---|
| Byte-by-byte two-record resync after a corrupt record, then resume | No search. Resume only where an intact header or the length at the end of a record leads to, and otherwise drop everything from the bad frame on | Sections 3.1 and 5, `planted_false_magic_mid_log_is_rejected_at_the_checksum` |
| 8 MiB scan window + poison-set memoization | Not implemented; no forward scan exists to bound or memoize | Section 5 |
| Three recovery modes (resync / strict / salvage) via #14 | One safe behavior, which already covers the safe half of `strict`; the only choice is what to do about damage in finished segments | Sections 3.6 and 4 |
| Corrupt active-segment header: quarantine and open a fresh new-id segment | Restore the header, which follows from the rest of the log. Without proof, fail `Log::open` closed with a typed error; no automatic fresh-segment repair, unless nothing was ever in the segment | Section 3.4 |
| Zero-fill / 0xFF to EOF always a torn tail | Zeros to EOF are unwritten space and no loss at all; zeros or 0xFF where a record should start, with something else behind them, are `CorruptRecordHeader` | Rows 5 and 6, `all_zeros_record_region` |
| `SequenceGap` reason emitted for an out-of-order frame | Only if a certain place follows. If not, an out-of-order frame in the newest segment is the hard `RecoveredSequenceMismatch` error | Rows 15 and 18, `loss.rs` frozen vocabulary |

No contradiction with the merged code was found that is left unresolved: every
divergence above is a case where the shipped code is SAFER or simpler than the
draft, and this document ratifies the shipped behavior as the authority.

---

## 8. The operator runbook: recovery-as-a-feature (`verify` -> `repair` -> metric)

Sections 1 to 7 ratify the recovery MODEL. This section is the OPERATOR story: the
two first-class CLI commands and the metric that turn "a segment went bad" into a
bounded, knowable, reported recovery — the marquee **IronBus can, NATS can't**
differentiator. NATS's only documented corruption-recovery path is
restore-from-backup (its official DR docs state no in-place fix exists), its
truncate-and-drop recovery is silent and unbounded (#7549/#7556), and it exposes
**no corruption metric at all**. IronBus makes recovery a command, a metric, and a
bounded loss envelope.

### 8.1 The two commands

Both are OFFLINE store tools: they run against a STOPPED broker's `--data-dir` with
no server and do not touch the broker runtime. They share the recovery decode path
(section 1.2), so the offline view and the broker's next-start recovery agree on
every byte.

- **`ironbus verify --data-dir <dir> [--json]`** — the READ-ONLY fsck (the
  `fsck --dry-run` NATS lacks). It CRC-validates every segment of every log in the data
  directory (the scans of sections 1.3 and 3.6, in read-only mode): the log of the default
  stream, and in the subdirectories those of named streams, dead letters, transactions
  and so on (#1076). Then it ALSO validates
  the layout marker (section 1.1 / #670) and every consumer cursor against the durable
  range `[earliest_retained, durable_head]` of its log, and reports the forensic
  `quarantine/` footprint. A cursor above that range is a mismatch: the log has lost records
  that the group had confirmed. One below it is not: `stream purge` and a full disk with
  `drop-oldest` delete records that a group has not confirmed, and retention does not wait for a
  group that has unsubscribed. Such a group is told so when it comes back. A cursor is damaged if neither of its two slots can be read, or if
  this version does not understand what is in them (#1206): the group's position is lost, and
  the broker gives it all messages again, unless `ironbus admin consumer-reset` sets a
  position first. One damaged slot alone is no finding, because the other one counts. With
  `--storage-mode shared-wal`, the cursors of all named streams are compared with the messages
  that each of them has in the shared log. If that log is too damaged to be read, they cannot
  be compared. After a power loss with a relaxed durability level, a cursor
  can be beyond the end of its log; the next start of the broker corrects that. It **MUTATES
  NOTHING**: a torn tail or corruption is
  DETECTED and REPORTED — never truncated, never quarantined, never a cursor
  rewritten. It is built entirely from the read-only `OfflineReader`,
  `check_layout_marker` (which, unlike recovery's `open_or_upgrade`, never writes the
  v1 marker), `cursors_of`, `read_dead_letters`, and `quarantine::persisted_bytes`.
  Exit codes (the frozen scheme): **0** clean (a torn-tail-only result stays 0, the
  data-loss boundary of section 1.3), **3** it found and reported real data-loss
  corruption, a cursor-vs-log mismatch, a damaged cursor, damaged subject bindings
  (`bindings.ckpt`; the broker starts without them), or a damaged `node.ckpt` (this broker of a
  [cluster](CLUSTER.md#a-lost-disk) does not start without it), **2** the data dir is missing, **4** the
  chain of a log is structurally unreadable (or a future layout marker blocks the open,
  section 1.1). The report covers all other logs then too. Damaged records that were given
  up earlier are only a note, and so is a damaged header or footer that costs nothing.
  `--json` emits a single `ironbus.cli.verify.v1` object with the
  segment `events` (log + segment id + byte span + reason + `data_loss`, and the offsets,
  except for a tail that is cut off), the logs that are `unreadable`, `given_up_records`,
  `damaged_headers`, `damaged_footers`, `start_refused`, `unavailable_streams`, the `cursors`
  array (a mismatch has `past_end: true`), the `unreadable_cursors` (with `damaged: false` for one whose very first write a crash
  has torn, so that there was no position to lose), `dlq_records` (the dead letters of all streams),
  `bindings_lost`, `node_lost`, `quarantine_bytes`,
  `layout_version`, and the `exit_code`.

- **`ironbus repair --data-dir <dir> [--apply --force] [--json]`** — the MUTATING
  command, recovery made explicit and offline. With NO flags it is the read-only
  PLAN (the same plan `verify`/`scrub` print: what it WOULD do, changing nothing).
  `--apply` performs the repair and **REQUIRES `--force`** (the confirmation gate: a
  bare `repair --apply` is refused with exit 1, checked before any lock or recovery,
  so `repair` never silently destroys). `--apply --force` takes the EXCLUSIVE
  data-dir lock first (exit 5 if a broker holds it — it never races a live writer),
  then runs recovery via `Log::open` on every log that needs it, which:
  1. **QUARANTINES (copy-then-drop, NEVER delete)** each corrupt span to the capped
     `quarantine/` store BEFORE truncating it (section 3.2). The forensic bytes
     survive; nothing is ever deleted.
  2. **Cuts off the unfinished end** exactly as recovery does (section
     1.3), preserving every intact record in front of it and the data dir's uid/gid/mode.
  3. **Gives up the damaged records** and keeps all others: those in the newest segment
     as every start does, and those in finished segments as a start with
     `--damaged-segments accept` does (section 3.6). The broker starts
     without that setting afterwards. If there is an intact copy of the segment, restore
     that instead.
  It NEVER makes the data less recoverable than the broker's own next-start recovery
  would. The bounded loss is REPORTED (the `LossReport`, human or
  `ironbus.cli.repair.v1`).

`verify` is the read-only twin of `repair`: run `verify` to SEE the problem, run
`repair --apply --force` to FIX it. After a repair, `verify` is clean (the repaired
prefix is consistent), proving the repair left a log the broker accepts unchanged.

### 8.2 The metric the recovery fires

When the BROKER itself recovers at startup (`Engine::open`), it counts the recovery
as an EVENT (#575), the flagship metric NATS has no analogue for. These counters have
what EVERY log has lost that the broker opens (#1130), and a start that has found
something saves them before it takes any requests:

- `ironbus_recovery_runs_total{outcome="clean|torn_tail_truncated|quarantined|data_loss"}`
  — one increment per recovery run, in the bucket of the WORST loss observed
  across all the paths. The `fraction-of-opens-that-needed-a-repair` signal.
  `data_loss` fires for quarantine-UNCAPTURED loss — today, the shared WAL's
  undecodable-tag records (counted on the `ironbus_shared_wal_undecodable_records`
  last-open gauge).
- `ironbus_torn_tail_repairs_total` — torn/unsynced tails truncated to the longest
  valid prefix (power-loss repairs, NOT data loss), across every log the open
  recovers.
- `ironbus_corruption_repairs_total{artifact="segment|cursor|dlq"}` — corruption
  spans quarantined-and-dropped, by artifact. **This is the metric NATS structurally
  lacks**: a non-zero `{artifact="segment"}` is the alertable "real bytes were lost
  (and forensically preserved) at recovery" signal.

These join the existing recovery-loss GAUGES (`ironbus_recovery_data_loss_bytes`,
`ironbus_recovery_loss_bytes{reason}`) that report what was found since the broker was
started, and `ironbus_quarantine_bytes`. See [METRICS.md](METRICS.md) for the full taxonomy; the names
are pinned in the frozen-taxonomy test, so they can never silently drift.

### 8.3 Why the loss is BOUNDED (the knowable envelope)

The whole point: an operator can state the loss envelope BEFORE running anything,
because recovery is capped (the I3 caps, section 1.4). A single dropped span can
never exceed 64 MiB (`PER_EVENT_BYTE_CAP`), and the total can never exceed 1% of
durable bytes, or 64 MiB if that is more. If recovery WOULD exceed
the caps it FAILS CLOSED (`ExcessiveRecoveryLoss`) rather than silently dropping
more — so the loss is either within the published bound or the open is refused. The
`quarantine/` store is likewise capped (oldest blobs evicted first), so the forensic
footprint is bounded too. `verify` reports the exact span (segment + `[start, end)`
byte offsets) and `ironbus_recovery_data_loss_bytes` / `ironbus_corruption_repairs_total`
report the totals, so "how much did I lose and why is it bounded" is answerable from
the CLI and the metric together.

### 8.4 The runbook: a segment went bad

The runbook is the same whether the segment is the newest one of its log,
which the broker repairs by itself at the next start, or an older one, which keeps it from
starting (section 3.6).

1. **Stop the broker**, if it runs and has only [found the damage itself](#the-broker-looks-for-damage-itself-1451)
   (the offline tools take the exclusive data-dir lock; a live broker blocks `repair --apply` with exit 5).
2. **`ironbus verify --data-dir <dir> --json`** — see WHAT is wrong, WHERE (segment +
   byte offset), and HOW MUCH is lost (bounded by the I3 caps). Exit 3 means a
   data-loss corruption, a cursor mismatch or a damaged cursor; exit 0 means clean or
   torn-tail-only.
   This mutates nothing, so it is always safe to run. If there is an intact copy of the
   segment in a backup, restore it now.
3. **`ironbus repair --data-dir <dir>`** (no flags) — review the read-only PLAN: what
   `--apply` WOULD quarantine and truncate, changing nothing.
4. **`ironbus repair --data-dir <dir> --apply --force`** — perform the bounded,
   reported repair: quarantine the corrupt span (as a copy, forensics
   preserved), cut off the unfinished end of the newest segment, and give up the damaged
   records (all others are preserved).
5. **`ironbus verify --data-dir <dir>`** — confirm the dir is now clean.
6. **Restart the broker.** Its `Engine::open` recovery is a no-op on the
   already-repaired dir (an empty loss report), and `ironbus_recovery_runs_total{outcome="clean"}`
   ticks. What the repair has given up is in its own output (step 4) and in `quarantine/`.
   The broker's metrics do not have it, because its start finds nothing new.

The **NATS contrast**: at step 2 NATS has no `fsck` to run (the only recovery path is
restore-from-backup); at step 4 its in-place recovery is a silent, unbounded
truncate-and-drop with no quarantine forensics; at step 6 it has no corruption metric
to alert on. IronBus's recovery is a command, a bounded envelope, and a metric.

### 8.5 Backup and restore: a point-consistent snapshot (#607)

`verify`/`repair` recover a damaged dir IN PLACE; `backup`/`restore` capture and
re-materialize a WHOLE dir. Both are OFFLINE store tools (stopped broker, exclusive
lock), and a RESTORED dir passes `verify` (section 8.1) — `verify` is the consistency
oracle for a restore exactly as it is for a repair.

- **`ironbus backup --data-dir <dir> --out <backup> [--json]`** — a **point-consistent**
  snapshot of the log + the consumer cursors + the DLQ (and every other durable
  artifact: `counters.ckpt`, `layout.meta`, the saved producers (`producers-0.ckpt`,
  `producers-1.ckpt`), the `dlq-redrive.ckpt` watermark, any
  `streams/<name>/` subtree, the `quarantine/` store, and — when tiered storage (#643)
  is enabled — the `cold-manifest.ckpt` that records which sealed segments are offloaded
  REMOTE) captured at ONE logical point. It
  takes the **EXCLUSIVE data-dir lock** first (exit **5** if a broker is running — a
  running broker's data dir is not a consistent point), and because the broker is
  stopped and the lock is held, the on-disk checkpoints are SETTLED: capturing all three
  artifacts under that quiescent image yields a snapshot a restore cannot make divergent
  (no cursor past the head, no DLQ entry referencing a record the log no longer has). The
  backup is a **directory tree** (no tar dependency): a `MANIFEST` at the backup root
  (format version + a CRC32C/length of every captured file + the captured durable offsets
  / cursor / DLQ counts, the consistency self-check) plus a `data/` subtree that is a
  faithful copy of the data dir captured by recursive ENUMERATION (so there is no
  per-artifact special case to drift). The CLI `LOCK` file is EXCLUDED (a transient
  advisory lock, not storage state). The manifest is written LAST, so a crash mid-backup
  leaves a backup with no manifest — which a restore rejects (fail-closed), never one that
  promises files not on disk. `--json` emits a single `ironbus.cli.backup.v1` object.

- **`ironbus restore --from <backup> --data-dir <dir> [--force] [--json]`** — validate the
  backup and materialize the target, **fail-closed**. The backup is validated WHOLE before
  a single byte is written: the `MANIFEST` must be a well-formed IronBus backup manifest of
  a SUPPORTED format version (a future version is refused, exactly as a future layout marker
  is, section 1.1), and EVERY listed file must be present with bytes whose CRC32C + length
  match the manifest. A corrupt, truncated, incomplete, or wrong-version backup is REJECTED
  (nonzero exit) with **NOTHING written to the target** — never a partial restore. It
  **REFUSES to clobber a NON-EMPTY `--data-dir` without `--force`** (with `--force` the
  target is cleared first, so the restored tree is exactly the backup's, never a merge), and
  it takes the exclusive lock on the target (exit 5 if a broker holds it). After a restore
  the target holds a byte-faithful copy of the captured dir, so it **passes `verify`** (every
  cursor ≤ the log head, every DLQ entry resolvable) and a broker resumes from the restored
  cursors exactly as it would from the source. `--json` emits `ironbus.cli.restore.v1`.
  With `--cluster-id`, a new [cluster](CLUSTER.md#beginning-with-a-backup) begins with the backup.

**Without stopping the broker**, take a snapshot of its disk (with ZFS, Btrfs, LVM or the cloud
provider), and make the backup from that. A snapshot is like the disk after a power failure, which
is what a start is made for: nothing is missing that was confirmed with the durability level `sync`,
but groups can get messages again that they have confirmed a moment before. `backup`, `verify` and all
other commands that only look at a data directory do not need the right to write to it, so the snapshot
can be mounted read-only. A plain copy of the files of a running broker is not enough, because it has
each file at another moment. With a broker of a [cluster](CLUSTER.md), this works too if the snapshot has
its whole data directory, because `backup` also takes the changes that are only in its log.

Both copy the files in pieces, so they only need a few megabytes of memory, however much data there
is. A backup does not have the space that a log reserves for its next messages. That only is a row
of zeros at the end of the newest segment, up to 64 MiB for each log, and no log needs it when it is
opened.

A backup does not have the files `history.id` either. They tell clients whether an offset still means
the same message ([CONTRACTS.md](CONTRACTS.md#which-message-an-offset-means)), and a restored broker gives
the offsets after its last message to other messages than the first one did. So if you copy the data
directory of a broker by hand, or go back to a snapshot of its disk, delete all files with this name in
it before you start the broker. The count of what was written to the disk today (`written.ckpt`, only with
`--daily-write-budget-bytes`) is not in a backup, because that will be on another disk.

While it writes, `restore` marks the target as unfinished: `layout.meta` has the version 4294967295
until everything is there and synced. A broker refuses such a directory like one of a newer version,
also an older broker that does not know this number. Without that, it would start with whatever is
there after a power loss or on a full disk, and nobody would notice that messages or whole streams are
missing. `restore --force` completes it.

The point-consistency argument, restated: a backup is consistent BY CONSTRUCTION because it
is taken at a single quiescent point (stopped broker + exclusive lock + settled checkpoints),
and `verify` is the proof — a round trip (fill → backup → restore to a fresh dir → `verify`)
is clean, with the restored cursors/DLQ/log-head equal to the source. The **NATS contrast**:
a NATS snapshot has no offline whole-store consistency proof of cursors-vs-log-vs-DLQ; here
the manifest self-check plus the `verify` oracle make "this backup restores to a consistent
dir" a checkable property, not a hope.

### 8.6 The runbook: the writer froze

A **frozen writer** is a deliberate fail-stop, not a crash. When a covering `fsync` (or the
append behind it) returns a **fatal** storage error — EIO from a failing device, a read-only
remount, a filesystem fault, or the volume filling at the OS layer — the append actor stops
writing rather than keep acknowledging produces it can no longer make durable. That preserves
**I2 (an ack implies the record is durable)**: IronBus would rather refuse than lie. The freeze
is **terminal for the process** — `begin_async_commit` errors on a frozen writer, so batch N+1
can never become durable behind it, and the writer **cannot self-thaw**. Recovery is a
**restart onto healthy storage**, not a wait.

**How you learn about it:**

- The `IronbusWriterFrozen` alert fires: `ironbus_writer_healthy == 0` (the **act-now** alert
  table under [MONITORING.md](MONITORING.md) → Alerts).
- The log says `writes to this log have stopped until the broker is restarted`, and gives the failed operation
  and the operating system's error in `reason`. If the reason is that a file was removed, renamed or replaced, go on with
  [section 8.7](#87-the-runbook-a-file-of-a-running-broker-is-gone) **before** you restart the broker.
- If it is the log of a named stream, only this stream takes no more messages. Its producers get `ERR_STORAGE` with the
  reason and keep their connections, its consumers still get the messages from before, and all other streams go on. The
  broker counts as ready. The alert is `IronbusStreamsUnavailable` then: `ironbus_streams_unavailable` counts the stream
  as soon as it has refused a message. The log of the transactions counts like a stream, too. In the mode `shared-wal`, all named streams share one log, and the broker is not
  ready if that one stops.
- `/readyz` returns **503 `writer frozen: <reason>`**, so a load balancer pulls the broker out of
  rotation (`/healthz` may still be 200 if the event loop is otherwise ticking — readyz is the
  authoritative freeze signal, see [health.rs](../crates/ironbus-server/src/health.rs)).
- In-flight and subsequent produces are **fataled/refused** with a `WriterFrozen` error; a
  Level-1+ producer sees the failed ack rather than a false success.

**The runbook:**

1. **Confirm it is a freeze, then find the storage fault.** `ironbus_writer_healthy == 0` +
   `/readyz` 503 `writer frozen` is the freeze. The freeze is the SYMPTOM; the cause is under
   the mount, and the reason given says where to start. Check the kernel log (`dmesg` / journal) for `EIO` / device errors, the mount
   state (a read-only remount after an fs error is common), device health (SMART), and free
   space at the fs layer (`df`). A full disk freezes a writer only on NFS before 4.2, or if a quota
   runs out that Btrfs, ZFS or FUSE does not subtract from the free space. Otherwise, the broker
   refuses messages until there is space ([WAL.md](WAL.md#when-the-disk-itself-is-full)). IronBus's
   own size limit freezes none.
2. **Fix the underlying storage.** Remount read-write after clearing the fs error, free or
   extend the volume, or replace/repair the failing device — or move the data-dir onto a
   healthy volume (a restore, step 4b).
3. **Restart the broker.** The writer state is process-local, so a restart is what thaws it.
   `Engine::open` runs its normal recovery over the data-dir on start; if the fatal write left
   a torn tail, that recovery truncates it to the longest valid prefix (committed data
   preserved) — a clean restart. `ironbus_writer_healthy` returns to `1`, `/readyz` to `200`,
   and produces are accepted again.
4. **If the restart's recovery reports corruption or the volume is gone:**
   - a. Corruption beyond a torn tail → follow the **segment runbook (section 8.4)**
     (`verify` → `repair --apply --force` → `verify`) before restarting.
   - b. The volume is lost → **restore from backup (section 8.5)** onto a healthy volume, then
     start; the restored dir passes `verify` by construction.
5. **Verify recovery.** `ironbus_writer_healthy == 1`, `/readyz` 200, a test produce is acked.
   The freeze left no silent loss: nothing was acked that is not durable (that is the whole
   point of the fail-stop), so there is no data-loss ledger to reconcile — unlike a crash,
   where you would check `ironbus_recovery_data_loss_bytes` (section 8.1).

The **NATS contrast**: a JetStream write that cannot fsync has no equivalent terminal
fail-stop with a dedicated liveness gauge and a readyz gate — the failure surfaces as errors
without a single "the writer is frozen, stop trusting acks" signal to alert and page on. Here
the freeze is one gauge (`ironbus_writer_healthy`), one readyz state (`writer frozen`), and one
bounded recovery (fix storage → restart), so "acked ⇒ durable" holds across the fault instead
of degrading silently.

### 8.7 The runbook: a file of a running broker is gone

Nobody may remove, rename, replace or empty a file in the data directory while the broker runs. That goes for programs such as
`logrotate`, too: the names end with `.log`, but these are no text logs. The operating system allows it, but the messages in
that file are gone with the next start. If the disk is full, set a [limit](CONFIG.md#retention-retention) for what the broker
keeps, and [reload](CONFIG.md#what-a-reload-does) the settings.

**The newest file of a stream.** The broker can go on writing to it, even if the file has no name any more. It notices
that at most ten seconds after the next message, or before it goes on to the next file, or within a day if no messages come. Then
it stops this log as after a failed write (section 8.6). The reason is for example `seg-0000000000000000.log was removed or renamed while the broker was
writing to it`. The producers of the messages until then have heard that these are stored. You can still save them **as long
as the broker runs**:

1. Do not stop the broker yet. If a consumer has read from the file before, all of them still get what is in it.
2. If the file was only moved, move it back. If it was deleted or replaced, a broker on Linux still has the old one open, so its
   user or root can copy it from there. (If it was emptied, only a backup has what was in it.)

   ```sh
   pid=$(pidof ironbus)
   ls -l /proc/$pid/fd | grep deleted    # 9 -> /var/lib/ironbus/seg-0000000000000000.log (deleted)
   cp /proc/$pid/fd/9 /var/lib/ironbus/seg-0000000000000000.log
   ```

   The copy must belong to the user of the broker, like the other files.
3. Restart the broker. It reads the whole file, as at each start, and takes messages again.

If you restart it without the file, the stream goes on after the last file that is there. Groups that had confirmed later messages
are set back, and the log of the broker says so.

**An older file.** Consumers that need it get an error, and the log of the broker says `reading messages failed` with
`No such file or directory`. The next start refuses this stream, or does not start at all if it is the default one, with
for example `messages 22 to 43 are missing before seg-0000000000000002.log`. So put the file back from a backup. Without one:

1. Stop the broker, and move all `.log` files of this stream that come before the missing one to another folder.
2. Start the broker. The stream begins after the missing messages now, and each group hears how many it has skipped.
3. `ironbus dump --data-dir <folder>` shows the messages in the files that you have moved.

---

## 9. Transactional messages (2PC): the half-message commit point and its durability scope (#640)

A transactional half message (`prepare` → `commit`/`rollback`, the two-phase-commit
core in #640) buffers a payload INVISIBLE to consumers under a producer-supplied
`txn_id`, then either makes it visible at one durable commit point or discards it.
The buffered half lives in the `txn/` directory (its own log, never the real stream),
so a consumer never sees a Prepared payload. The directory does not exist before the
first `prepare`. This section is about the crash ordering of the commit, about the three
cases in which "exactly once" is not true, and about transactions that nobody ends.

The code is in `crates/ironbus-server/src/engine/transactions.rs`. What the broker keeps
about transactions on the disk is in `crates/ironbus-storage/src/txn.rs`, and the rules
for each of them are in `crates/ironbus-core/src/txn.rs`.

### 9.1 The commit-point ordering

A fresh commit (or the commit of a txn that a restart has replayed as Prepared) runs two
ordered steps, designed so the real append is exactly-once across a crash:

- **A**: append the buffered payload to the real stream, and make it durable with the
  covering fsync. In the default stream and in named streams the message is a numbered one (#638): its
  producer is the transaction, and its number is always 0. So a second A finds out that
  the message is there, and at which offset, and stores nothing. The epoch of this
  producer is the place of the prepared message in `txn/`, so a later transaction with
  the same id is not taken for this one.
- **B**: append + fsync the COMMITTED op-marker (the COMMIT POINT, carrying the
  real offset).

The crash windows map onto the recovery model of sections 1 to 3:

| Crash window | On reopen | Outcome |
|---|---|---|
| after `prepare`, before A | txn replays as Prepared (only the half record is durable) | a later commit is a FRESH resolve; still invisible |
| during A | txn replays as Prepared; the message and its number are in the log together, or neither is | a later commit stores the message if it is not there, so it is there exactly once |
| after A, before B | txn replays as Prepared (no op-marker), payload still buffered | the start finds the number of the message in the log and writes the op-marker with the original offset. So the message is there exactly once, also if nobody commits the txn again, and a rollback is refused |
| after B | txn replays as Committed | no replay work; a retried commit is a benign idempotent no-op returning the recorded offset |

If B fails without a crash, because the disk is full for example, the commit returns the
error, but the message is delivered. The next commit of the same transaction only writes
the op-marker, and a rollback is refused.

If a sync fails in A, nobody knows whether the message is on the disk. The stream takes no
messages any more, and the broker refuses both a commit and a rollback until its next start,
which finds out. The same is true for a stream that is not available because it is damaged.

If a sync fails in `txn/`, there are no commits, rollbacks and new transactions until the
next start. A commit does not even do A then: maybe the disk already says that the
transaction is rolled back. Producers get `ERR_STORAGE` with the reason, and keep their
connections.

This is the recovery half of the I2 ack-implies-durable contract (section 1.3 /
[DURABILITY.md](DURABILITY.md)), specialized to the 2PC commit point.

### 9.2 The three durability-scope caveats (post-review, stated honestly)

**(a) Exactly-once is SCOPED to `DurabilityLevel::Sync` (the default).** The
default-stream exactly-once / no-committed-empty guarantee rests on the covering fsync
of A happening BEFORE B (the op-marker, which ALWAYS force-fsyncs). Under a RELAXED
durability level (`interval`/`async`/`none`) A ends with a no-fsync `flush_no_sync`
while the op-marker B still force-fsyncs, so a power cut can
leave the lifecycle state Committed (B durable) while the unsynced real record is lost
(committed-but-empty). This is consistent with the relaxed-level acked-loss waiver
(I2 is already waived there, [DURABILITY.md](DURABILITY.md)), but it is a NEW
asymmetry: the lifecycle marker is durable while its record is not. Use `sync` (the
default) for the no-committed-empty guarantee.

**(b) Not all logs have the numbers.** Those of streams with partitions or priority levels, and the
shared one with `--storage-mode shared-wal`, do not have them yet. The broker knows them only as long
as it runs. So a message is stored once in
NORMAL operation, but the commit of a txn that a crash interrupted between A and B can
DUPLICATE the message at a new offset (never loss, never a double-append in normal
operation). And if nobody commits this txn again, it is recorded as rolled back later, although
consumers can have its message. Numbers in all logs will close this.

**(c) The number can be forgotten.** The broker knows the numbers of at most 4,096
producers for each stream (`--dedup-max-producers`), and of 4 times as many in all open
streams together. The transactions that were interrupted between A and B are among
these, but not those that are resolved. After a crash, the next start writes the op-marker, so
nobody can push the number out before. But if B has failed without a crash, and 4,096 other
producers publish before the broker ends without having written the op-marker, a later commit
stores the message a second time.

With (b) and (c), a message can come twice, but none gets lost. The crash windows of section
9.1 are exercised by `crates/ironbus-server/src/engine/tests/numbered.rs`.

### 9.3 Transaction-id choice across reconnects (auto-minted vs caller-supplied)

The `txn_id` is the broker's IDEMPOTENCY KEY (it anchors the lifecycle, the number of
the message, and the commit/rollback resolution). The client offers two ways to
choose it (`crates/ironbus-client/src/lib.rs`):

- **Auto-minted** (`Client::prepare`): `TxnId::random()`, 128 random bits. No other
  client comes up with the same id. But a producer that crashes before it has written
  the id down cannot end the transaction any more. Section 9.4 says what happens then.
- **Caller-supplied** (`Client::prepare_with_id`): a stable id you control (a UUID, a
  snowflake, a content hash). This is the DURABLE choice for a transaction that must
  survive a reconnect, or that derives its identity from the producer's own local
  transaction.

The broker takes a second prepare with the id of an open transaction for a repetition
(the first answer got lost), but only if stream, key, headers and payload are the same
(the time can differ). Otherwise it refuses it with `ERR_TXN`, because the second message
would be lost, and its commit would deliver the first one.

For transactions that span a reconnect, prefer `prepare_with_id` with a stable id.

### 9.4 Transactions that nobody ends (#640)

A producer can crash between the two steps of a transaction. So the broker asks what
became of it, and gives up in the end:

1. A producer says with `TxnListen` to which group it belongs. The transactions that it
   prepares after that belong to this group too. The broker still knows this after a
   restart.
2. The broker asks the producers of the group with `TxnCheck`: for the first time 30
   seconds after the transaction was prepared, and then every 15 seconds. It can only do
   that when a producer sends something. So one that waits for questions has to send a
   `Ping` from time to time, as `Client::run_transaction_listener` does.
3. A producer answers with `TxnCheckResult`. `Commit` and `Rollback` do the same as
   `TxnCommit` and `TxnRollback`, so everything in section 9.1 is true for them, too.
   With `Unknown`, nothing happens, and the broker asks again.
4. If nobody has ended the transaction after 15 minutes, the broker rolls it back,
   whether there is a producer to ask or not. Nobody gets its message, and a commit that
   comes later is refused with `ERR_TXN`. The time begins with the `TxnPrepare`. It
   begins anew if the producer repeats this, if a commit fails, and when the broker
   starts.

`--txn-timeout-ms` changes the 15 minutes. It has to be longer than the longest time that
a producer needs between `prepare` and `commit`. If it is less than a minute, the first
question comes after half of it, and the others each after a quarter. With 0, the broker
never rolls a transaction back on its own. Transactions that nobody ends take memory and
space for ever then.

**Every producer of a group must be able to answer for all of its transactions**, because
the broker asks the first one that it hears from. That is no problem if they all look it up
in the same database. If only one producer can know the answer, it needs a group of its
own, and must use the same one again after a restart.

A transaction that is halfway through its commit (section 9.1) is not rolled back when its
time is over. The broker finishes the commit instead. If it cannot find out whether the
message is stored, or cannot write down the result, the transaction stays open, and the
broker tries it again some seconds later.

**How much space they take.** `txn/` needs the messages of the open transactions, and what
became of the last 65,536 others (fewer with a low `--max-prepared`, see
[CONFIG.md](CONFIG.md)). When it has more than twice of what is needed, and 4 MiB more, the
broker stores the needed part once more and then deletes everything before that. It does
this in small steps, so that no request has to wait for long. If it ends in between,
nothing is lost. If a step fails, it tries it again after 10 seconds, and counts it as
`ironbus_housekeeping_failures_total{step="transactions"}`.

**On a full disk**, a message that is prepared is treated like one that is published:
`--disk-full-policy` decides whether it is refused, or gets the space of the oldest messages
of its stream. What became of a transaction can also be stored in the part of the disk that
messages leave free (`--min-free-bytes`). So a rollback works, and gives space back.

**Who may answer.** An answer only counts if it comes from a producer that belongs to the
group. Otherwise it is refused with `ERR_TXN_CHECK_UNAUTHORIZED`, and the transaction stays
open. But everybody who may publish can join every group whose name they know, and can
commit and roll back every transaction whose id they know. Only tenants are kept apart:
the groups and transactions of one do not exist for another
([AUTHENTICATION.md](AUTHENTICATION.md)).

**What an operator sees.** `ironbus_transactions_open` is the number of open transactions,
and `ironbus_transactions_timed_out_total` counts those that the broker has rolled back
because of their time. The broker's log says so, too ([METRICS.md](METRICS.md#logs)).
