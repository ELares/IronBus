# Optional key-based log compaction

With `serve --compact`, the broker only keeps the last message of each key (#337, #83). This is for topics where only
the current value of each key matters: settings, the state of devices, a table that others copy. It is off by default,
and wrong for a queue in which every message counts, because it removes messages whether or not a consumer has read them.

This document says what the broker does and what one can rely on. The bytes in the files are in
[CONTRACTS.md](CONTRACTS.md#v2-compacted-segment-the-compaction-delta-337), the life of a segment is in [WAL.md](WAL.md),
and what a start does after a crash is in [RECOVERY.md](RECOVERY.md).

## What stays

- **The last message of each key.** An earlier one with the same key goes as soon as a pass (below) finds out.
- **Every message without a key.**
- **A deletion, for 24 hours.** A message with a key and without content means that the key is deleted. It supersedes
  earlier messages like any other. It stays for a day, so that consumers that are away for a while hear of it. After that, it
  only goes if the log has no older message of its key any more. Without the deletion, that one would count again.

What stays keeps its offset, its time and its order. So the log gets gaps, but no offset is ever used again. What is left
can be more than that at any time: the newest segment is never compacted, and a pass only starts when it is worth it.

A compacted log does not have the numbers of its producers in the messages any more
([CONTRACTS.md](CONTRACTS.md)). The broker saves them before a pass, so it still recognizes repeated messages.

## When a pass starts

The broker checks after each message that is published to a log, and at least every ten seconds. A pass starts

- when at least half of the finished segments is new since the last pass, counted in bytes, or
- when the log refuses messages because it is at its size limit or the disk is full, and anything is new. With
  `--disk-full-policy drop-oldest`, the oldest messages make room instead, so this is no reason then.

A pass reads all finished segments of the log. If 5 GB are left after one, the next one starts after another 5 GB of new
messages. That way, the broker reads and writes at most a few times what is published, however long the log is.

What the last pass has done is in the file `compacted.ckpt` in the folder of the log. If the file is missing or damaged,
everything counts as new.

## What a pass does

1. It reads the keys of the new messages and remembers where the last one of each key is. Of a key, it only remembers a hash of
   128 bits that nobody can foresee.
2. From the start of the log on, it finds out what is left of each segment, whether that was compacted before or not.
3. If something goes from a segment, it writes what is left into a new one, together with what is left of the next ones, as
   long as that fits. The new segment takes their place, and the pass goes on with step 2.

A segment that loses nothing stays as it is, unless it is small and has a neighbor that is written anyway. A new segment is
never longer than the setting for all segments, and takes messages from at most eight others. With `--max-age-ms`, it only
has messages of about the same age: a segment is deleted when its newest message is too old, so an old one must not have to
wait for a much newer one.

If nothing is left of some segments, their place goes to the next one that still has something. At the end of the finished
segments there is none. Then a message stays although it is superseded, until the next pass.

## What it costs

- **Time.** A thread of its own does the reading and writing. After each 256 KiB it rests for as long as they have taken, so it
  takes at most half the time of one processor and of the disk. The thread that takes messages only creates the new file, makes
  it part of the log, and deletes the old ones. For that, a message waits for a few syncs of the disk.
- **Disk space.** The new segment is there before the old ones go. If the disk does not have enough space for that, the pass
  takes fewer segments at once, or leaves some out until later. It may use half of what the broker keeps free
  (`--min-free-bytes`), since there is more space afterwards.
- **Writes.** What is left of a segment is written again. That matters for flash memory.
- **Memory.** The keys take up to 25 MiB for about 917,000 of them, and there is only one pass at a time in the whole broker. If
  there are more keys among the new messages, the next pass goes on where this one had to stop. With `--ram-ceiling-bytes`, the
  keys take at most a 32nd of that, which is 57,344 keys with `--profile edge-tiny`. The estimate for the ceiling counts them
  ([RAM_BUDGET.md](RAM_BUDGET.md)).

## Damage and failures

**Damaged segments stay as they are.** A compacted segment could not tell the messages that are damaged from the ones that
were left out on purpose. The pass goes on after them. Deletions after a damaged segment stay as long as it is there, because
it can have older messages of their keys.

**If a pass fails**, the log is as good as before, and no message is affected. The failure is logged and counted in
`ironbus_housekeeping_failures_total{step="compaction"}`. The next pass comes 10 seconds later, and if that fails, too, after
twice the time, up to about ten minutes. Everything else goes on.

## Crashes

There is no list of the segments that count. A start finds out from the files.

A pass does these steps in this order:

1. It creates the new file, which has an id above all others, and syncs its header. So even after a power loss, nobody takes it
   for an unfinished segment with new messages.
2. It writes the messages, then the end, which says which offsets the segment covers, and syncs the file.
3. It syncs the folder. **From here on, the new segment counts.** Before that, the old ones do.
4. It deletes the old files, and syncs the folder again.

If it is interrupted, the files that do not count are left over. Nothing else is taken out of the log before they are deleted,
because a start in between must be able to tell which ones count. If the oldest segment has to go while a new one that is to
take its place is unfinished, that one is deleted first, and the pass goes on with what is left.

A start decides by what is in the files:

1. **A compacted segment without a flaw replaces every older one whose offsets are all in its range.** These are deleted. That
   is no loss, because what should be there of their messages is in the new one.
2. **One with a flaw is deleted if the older ones still have its whole range.** Then the crash came before the third step, or
   it makes no difference that it did not.
3. **Otherwise it is damaged, and the only one that has these messages.** It stays, and the damage is dealt with like in any
   finished segment ([RECOVERY.md section 6](RECOVERY.md)).
4. **Of several compacted segments, the one with the highest id is looked at first**, because it can have replaced others.
5. **What is left must follow each other without a gap.** Where a compacted segment starts and ends is what it says at its
   end, not where its first and last message are.

Before a start deletes anything, it syncs the segments that count. A broker that was killed may not have done that.

The [search for damage](RECOVERY.md#the-broker-looks-for-damage-itself-1451) in a running broker goes by the second rule, too:
the new file of a pass is not damaged as long as the old ones have its whole range.

## Consumers

When a consumer comes to offsets whose messages are gone, it goes on with the next one. A client that has asked for such
notices gets a `GapMarker` with the reason `COMPACTED`. This is not a loss, and is not counted as one.

Compaction does not wait for consumers. If a group is behind, it gets the newer message of a key instead of the older one. The
position of a group is not affected.

## With retention

If messages are also deleted by age, size or number, that comes first. So a pass does not work on segments that are about to go.
If the oldest segments are deleted during a pass, it goes on with the others.

## Limits

- It is a setting for the whole broker: all streams are compacted, or none. Those that share one log
  (`--storage-mode shared-wal`) never are.
- It does not work with encryption (`--encryption-key-file`). The broker refuses to start with both.
- Segments that were moved to an object store ([TIERED_STORAGE.md](TIERED_STORAGE.md)) are not read, so messages in them stay.
- It does not work in a cluster yet, and the broker refuses to start with both. A node would also compact what most of the
  others do not have yet. If such messages were cut off after a change of the leader, the ones that they had superseded would
  be missing.
- Versions without compaction refuse a log that has compacted segments ([OPERATIONS.md](OPERATIONS.md)).

## Tests

In `crates/ironbus-storage`:

- `tests/compaction.rs` compares logs with a simple model during thousands of random steps, and after a crash or a power loss at
  every change of the disk. It also has the cases of a full disk, damage, retention during a pass, and too many keys.
- `tests/housekeeping.rs` and `tests/compaction_crash.rs` interrupt passes at every step, also the start after that.
- `tests/damaged_compacted.rs` damages every byte of compacted segments.
- `src/compaction/pass.rs` has tests of the rules for what goes into a new segment.

In `crates/ironbus-server`, `src/engine/tests/idle.rs` checks that a pass goes on without requests, and
`src/session/tests/` what consumers see.
