# IronBus contract models

The normative, language-neutral reference for IronBus's on-disk, wire, config, and
runtime data models. It is the single byte-level contract a Rust struct, a fuzz corpus,
a CLI decoder, and a future replication peer must all agree with.

The code decides. What is said here describes it. A test checks that every error code is listed here,
and a script notices each change of the frame tags and of the layout on the disk
([compat/versions.md](compat/versions.md)).

## Conventions

- Every multi-byte on-disk and wire field is little-endian. There are no variable-length
  integers (varints) anywhere in the shipped format: every length is a fixed-width
  little-endian `u8`, `u16`, `u32`, or `u64`.
- Field types are language-neutral: `u8`, `u16`, `u32`, `u64`, `bytes`, `enum` (a
  fixed-width tag), `string` (UTF-8 bytes, no NUL terminator unless stated).
- `CRC32C` is Castagnoli CRC-32. `xxh3-64` is XXH3 64-bit.
- "Source" cites the canonical Rust module each model is transcribed from. The owning
  design issue is given where the source pins it.

---

## On-disk record models

Source: `crates/ironbus-core/src/format.rs`, `crates/ironbus-core/src/codec.rs`,
`crates/ironbus-core/src/types.rs` (issues #5, #8, #146).

A record frame is a fixed 36-byte header, a variable body (`key` then `headers` then
`payload`), an OPTIONAL 8-byte xxh3-64 field, then a fixed 8-byte trailer.

### RecordHeader (on-disk, 36 bytes)

Tightly packed, little-endian. Field offsets are frozen (`header_offsets` in `format.rs`).

| offset | field        | type | notes |
|--------|--------------|------|-------|
| `[0, 2)`   | `magic`      | u16  | frozen `0x4942` (bytes `0x42 0x49` = `b'B' b'I'`) |
| `[2, 3)`   | `version`    | u8   | `FORMAT_VERSION` = 1; a decoder rejects any other value |
| `[3, 4)`   | `flags`      | u8   | `RecordFlags` bits (below) |
| `[4, 12)`  | `seq`        | u64  | per-segment sequence; must fall in `[base_seq, base_seq + record_count)` |
| `[12, 20)` | `timestamp`  | u64  | producer time, milliseconds since the Unix epoch |
| `[20, 24)` | `key_len`    | u32  | length of the key bytes |
| `[24, 28)` | `hdr_len`    | u32  | length of the headers bytes |
| `[28, 32)` | `payload_len`| u32  | length of the payload bytes |
| `[32, 36)` | `header_crc` | u32  | CRC32C over bytes `[0, 32)` (every header field except the CRC itself) |

The header is immediately followed by `key_len` key bytes, then `hdr_len` headers bytes,
then `payload_len` payload bytes.

### RecordFlags (the header `flags` byte)

Source: `types.rs`. Unknown bits are preserved on read so a future writer can add flags.

| bit       | name         | meaning |
|-----------|--------------|---------|
| `0b0000_0001` | `COMPRESSED` | the payload is a compressed object: a self-describing codec descriptor then the codec stream (see [Compressed payload descriptor](#compressed-payload-descriptor-when-compressed-is-set)). CLEAR means the payload is raw |
| `0b0000_0010` | `HAS_KEY`    | the record carries a key; DERIVED from `key_len != 0`, never taken from the caller |
| `0b0000_0100` | `HAS_XXH3`   | the record carries the xxh3-64 field; DERIVED from the stored body reaching the threshold |
| `0b0000_1000` | `HAS_SUBJECT` | the record carries a stored subject field (#594); DERIVED from a non-empty subject, never taken from the caller. See [Optional subject field](#optional-subject-field-on-disk-conditional) |
| `0b0001_0000` | `HAS_STREAM_TAG` | the record carries a stored stream-tag field (#597, the shared-WAL demux key); DERIVED from a non-empty tag, never taken from the caller. MUTUALLY EXCLUSIVE with `HAS_SUBJECT` (both use the fixed post-header slot). See [Optional stream-tag field](#optional-stream-tag-field-on-disk-conditional) |
| `0b0010_0000` | `ENCRYPTED` | the payload is another record, encrypted (#780). See [An encrypted record](#an-encrypted-record-when-encrypted-is-set). All records of an encrypted segment have this bit, and no others. `decode` refuses such a record (`DecodeError::Encrypted`), and `decode_sealed` returns what is encrypted |
| `0b0100_0000` | `HAS_PRODUCER` | the producer has numbered this message (#638): behind the client's headers there is a mark that says who has published it, and as which of its messages. `hdr_len` counts both. Only the broker sets this bit. See [Producer mark](#producer-mark-on-disk-behind-the-headers-conditional) |

`KNOWN` is `0b0111_1111`. `decode` rejects a frame whose `HAS_KEY` disagrees with
`key_len != 0`, whose `HAS_XXH3` disagrees with `body_len >= XXH3_PAYLOAD_THRESHOLD`, whose
`HAS_SUBJECT` is set with a zero-length subject, whose `HAS_STREAM_TAG` is set with a zero-length
tag, or which sets BOTH `HAS_SUBJECT` and `HAS_STREAM_TAG` (they share the post-header slot), as
`BadLength`. It refuses an intact `ENCRYPTED` frame as `DecodeError::Encrypted`.

### An encrypted record (when `ENCRYPTED` is set)

Source: `encode_sealed` and `decode_sealed` in `crates/ironbus-core/src/codec.rs`, and
`crates/ironbus-storage/src/crypto.rs`. It has the sequence and the time of the message, no key, no headers, no subject
and no stream tag, and this payload:

| size | field | notes |
|------|-------|-------|
| 24 | `nonce` | a random number, another one for each record |
| n | the encrypted record | the complete record as it would be without encryption, from its `magic` to its trailer |
| 16 | `tag` | what XChaCha20-Poly1305 returns for these n bytes, with this nonce and without additional data |

The lengths and checksums of the frame are those of any record with this payload, so they are checked without the key. Whoever
decrypts it also checks that the sequence and the time of the inner record are those of the outer one, and that the sequence
is the one of its place in the segment. [AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md#the-format) says why.

### Compressed payload descriptor (when `COMPRESSED` is set)

Source: `crates/ironbus-core/src/compress.rs` (issues #12, #75, #76, #387). When the
`COMPRESSED` bit is set, the record's `payload` field IS a compressed object: a fixed
9-byte descriptor followed by the codec stream. The descriptor lives INSIDE the payload,
inside the CRC-covered body, so it consumes NO new header bytes and shifts NO existing
field; `FORMAT_VERSION` stays 1 and the format-registry digest (the `pub const` layout in
`format.rs`) is unchanged. This is the reservation `docs/DICTIONARY_LIFECYCLE.md` §8 and the
codec/dict id rows of [compat/versions.md](compat/versions.md) describe. The broker writes
the `lz4` codec (the pure-Rust default). `zstd` and trained dictionaries (#357) have their numbers here, but no broker writes
them yet (#1459).

| offset (within the payload) | field             | type | notes |
|-----------------------------|-------------------|------|-------|
| `[0, 1)`   | `codec_id`         | u8   | frozen: `0` = none, `1` = lz4 (the ADR-0003 pure-Rust default), `2` = zstd (only builds with the `zstd` feature can decode it). On a default (non-zstd) build, codec id `2` (or any garbage) is an UNKNOWN id and is POISON on decode, never a crash |
| `[1, 5)`   | `dict_id`          | u32  | the compression dictionary id; `0` = no dictionary (the only value the `lz4` default writes). A non-zero id of a dictionary that the reader does not have is POISON (see DICTIONARY_LIFECYCLE.md §5) |
| `[5, 9)`   | `uncompressed_len` | u32  | the original payload length, checked against the per-unit decompressed cap BEFORE allocation (the decompression-bomb guard, #76), for `lz4` and `zstd` alike |
| `[9, ...)` | `stream`           | bytes| the codec stream (for `lz4`, an lz4 block; for `zstd`, a zstd frame; for `none`, the raw bytes) |

Two write guards keep compression always safe and never lossy on size:

- **Raw-store threshold.** A payload below `~64` bytes (`DEFAULT_RAW_STORE_THRESHOLD`), or
  any payload when the codec is `none`, is stored RAW with the `COMPRESSED` bit CLEAR and no
  descriptor, so the record is BYTE-FOR-BYTE the uncompressed layout.
- **Never-expand guard.** If the descriptor + stream is not STRICTLY smaller than the raw
  payload, the payload is stored RAW instead, so a compressed record can never be larger
  than the same record stored raw.

A `COMPRESSED`-clear record is therefore indistinguishable on disk from one written by a
build with no compression at all, which is what keeps EVERY existing record and conformance
vector byte-identical (backward compatibility). `body_crc` (and the optional xxh3-64) cover
the STORED, post-compression bytes, so the verify-CRC-before-decompress ordering is the
existing decode path unchanged: `decode` verifies the CRC over the stored bytes FIRST, and
only those verified bytes are ever handed to the decompressor.

### Optional xxh3-64 field (on-disk, 8 bytes, conditional)

When the STORED body (`key_len + hdr_len + payload_len`, the bytes actually written,
post-compression) is at least `XXH3_PAYLOAD_THRESHOLD` = 65536 (64 KiB), an 8-byte
little-endian `xxh3` u64 is written IMMEDIATELY BEFORE the trailer and counted in
`total_len`. It covers the same body byte range as `body_crc`. Its presence is flagged
by `HAS_XXH3`. A record below the threshold has no field and no flag, so its layout is
byte-for-byte the pre-xxh3 layout. CRC32C is verified first and remains the
resync-gating checksum; an xxh3-64 mismatch is the distinct `BadXxh3` error.

### Optional subject field (on-disk, conditional)

When a record is published on a SUBJECT (#594, V2-M2), a `HAS_SUBJECT` record carries an
optional subject field placed IMMEDIATELY AFTER the 36-byte header and BEFORE the body:
`subject_len: u16` (`RECORD_SUBJECT_LEN_PREFIX` = 2 bytes, little-endian), then `subject_len`
subject bytes, then `subject_crc: u32` (`RECORD_SUBJECT_CRC_LEN` = 4 bytes, CRC32C over the
length prefix and the subject bytes). The whole field is counted in `total_len`. Its FIXED
post-header offset is what lets the header-only length walk (`codec::decoded_len`) size a
subject frame from the header plus the 2-byte prefix alone. The subject has its OWN CRC,
independent of the body — the body CRC32C/xxh3 machinery and their threshold are computed over
`key ++ headers ++ payload` EXACTLY as before, unchanged by the subject. A record without the
bit has no field and is byte-for-byte the pre-subject layout, so `FORMAT_VERSION` stays `1`. A
corrupted stored subject is the distinct `BadSubjectCrc` error. A record published via plain
`Pub`/`PubTo` carries no subject and the bit is clear; such a record is treated as NON-MATCHING
by any subject filter (never swallowed by a `>` catch-all).

### Optional stream-tag field (on-disk, conditional)

When a record is written to a SHARED WAL (#597, V2-M2, the shared-WAL fallback for high stream
counts), a `HAS_STREAM_TAG` record carries an optional stream-tag field that is STRUCTURALLY
IDENTICAL to the subject field and placed at the SAME fixed slot IMMEDIATELY AFTER the 36-byte header
and BEFORE the body: `stream_tag_len: u16` (`RECORD_STREAM_TAG_LEN_PREFIX` = 2 bytes, little-endian),
then `stream_tag_len` tag bytes (the validated stream name), then `stream_tag_crc: u32`
(`RECORD_STREAM_TAG_CRC_LEN` = 4 bytes, CRC32C over the length prefix and the tag bytes). The whole
field is counted in `total_len`. It is the demux key that names the stream a record belongs to when
many streams share ONE interleaved commit log (`ironbus_storage::shared_wal::SharedWal`), so the log
stays per-stream-addressable on read and recovery. The tag is MUTUALLY EXCLUSIVE with a stored
subject: both occupy the fixed post-header slot, so `decode` rejects a frame that sets BOTH bits as
`BadLength`, and the header-only length walk (`codec::decoded_len`) reads the `u16` at the fixed offset
whichever of the two fields is present. The tag has its OWN CRC, independent of the body — the body
CRC32C/xxh3 machinery is unchanged (`key ++ headers ++ payload`), so a corrupted demux key is the
distinct `BadStreamTagCrc` fail-closed reject, never a silent cross-stream mis-delivery. A record
without the bit has no field and is byte-for-byte the pre-tag layout, so `FORMAT_VERSION` stays `1`
and a default per-stream-log deployment (which never sets the bit) is unchanged.

### Producer mark (on-disk, behind the headers, conditional)

Source: `crates/ironbus-core/src/producer_mark.rs`. A producer can number its messages (#638, see
[PubBody](#pubbody-wire-body-of-pub)), so that the broker recognises one that is sent again. A numbered
message takes its number along into the log: a `HAS_PRODUCER` record has a mark at the end of its headers
region. So the message and its number are on the disk together or not at all, and a start finds the number
there, also after a crash. The mark is read from its end:

| bytes | field | type | notes |
|-------|-------|------|-------|
| any number | `producer_id` | bytes | the id that the producer has chosen |
| 8 | `xxh3` | u64 | the xxh3-64 of the message, only if `kind` is 2 |
| 4 | `body_crc` | u32 | the CRC32C of the message |
| 8 | `epoch` | u64 | the epoch of the producer |
| 8 | `seq` | u64 | the number of the message |
| 4 | `producer_id_len` | u32 | length of `producer_id` |
| 1 | `kind` | u8 | 2 if the message has 64 KiB or more, otherwise 1 |

"The message" is its key, headers and payload as they are stored, but without the mark. So these are the checksums
that the record would have without it, and the broker can hand on such a record without computing them again.

For the record, the mark is a part of the headers: `hdr_len`, the checksums and at-rest encryption cover both
together. So `FORMAT_VERSION` stays 1, and a record without the bit is byte-for-byte what it was before. No consumer
ever sees a mark, and a dead letter has none: the broker takes it off, and hands on the headers as the producer has
sent them. An older version of the broker does not know the bit. It reads such a log without an error, but takes the
mark for headers of the client, so consumers get 25 bytes and the id more at the end of these (33 with `kind` 2).

If the power fails, the disk can have written a later part of the log, but not an earlier one. So a message of a producer can
be there although the one in front of it is lost. Nobody has a confirmation for either of them, and the producer sends both
again. A start notices that something is lost there, and sees from the numbers that it can have been from this producer. So the
broker does not take these numbers for duplicates. If one of them comes again, it is stored, and so is each one after it
that comes again, although the log has some of them already. Then none is missing, and the last copies are in the right
order, but a few messages are there twice. If a producer asks which number is next (see [PubBody](#pubbody-wire-body-of-pub)),
the answer is the first one that can be lost. It can also go on with a new one: if the disk has damaged a message later, it was
confirmed, so the producer does not send it again. The broker accepts the earlier numbers until 65,536 later ones have come.

A compacted segment has no marks. The last message of a producer can be among those that compaction has dropped, and
then the marks of the others would say an older number. The broker saves the numbers before it compacts.

The message of a transaction (#640) has a mark, too, if it is for the default stream. Its producer is the
transaction (a zero byte, `ironbus-txn:`, and the id of the transaction), its epoch is the offset of the prepared
message in `txn/`, and its number is 0. So a commit that was interrupted does not store the message twice.

### RecordTrailer (on-disk, 8 bytes)

| offset (from frame start) | field      | type | notes |
|---------------------------|------------|------|-------|
| `[total-8, total-4)`      | `body_crc` | u32  | CRC32C over the body (`key`, `headers`, `payload` in wire order) |
| `[total-4, total)`        | `total_len`| u32  | the whole frame length |

### Relationships and limits

```
total_len = 36 (header) + (HAS_STREAM_TAG ? 2 + stream_tag_len + 4 : 0)
          + (HAS_SUBJECT ? 2 + subject_len + 4 : 0)
          + key_len + hdr_len + payload_len + (HAS_XXH3 ? 8 : 0) + 8 (trailer)
```

`HAS_STREAM_TAG` and `HAS_SUBJECT` are mutually exclusive, so at most one of the two optional
post-header fields is present in any frame.

A record is intact only when: `magic` matches, `version` == 1, `header_crc` passes,
the trailing `total_len` equals the computed total, `body_crc` passes, (if present) the
`subject_crc` matches, and (if present) the `xxh3-64` matches.

- `DEFAULT_MAX_RECORD_BYTES` = 16 MiB (`16 * 1024 * 1024`) is the size of the largest record in
  the test corpus. It is not a limit: that is what fits into a frame (see "Frame envelope").
- `MAX_RECORD_BYTES_CEILING` = 1 GiB (`1024 * 1024 * 1024`), bounded by the u32 length
  fields; `decode`/`encode` reject a total over this as `TooLarge`.
- `XXH3_PAYLOAD_THRESHOLD` = 64 KiB.

### The shared-WAL storage mode (#597, opt-in): the reduced per-stream contract

`--storage-mode shared-wal` (engine `StorageMode::SharedWal`) stores EVERY named stream's records
interleaved and stream-tagged in ONE commit log under `shared-wal/` instead of per-stream logs —
the high-stream-count density fallback (one segment set + ONE covering `fdatasync` for all
streams). The default `per-stream` mode is byte-for-byte unchanged. What holds, what changes, and
what is refused in shared mode:

- **Consumer contract UNCHANGED.** A stream's consumer-visible offsets are its stream-relative
  POSITIONS: dense, monotonic, and STABLE across restarts and reaps (the demux-floor checkpoint
  below), so leases, at-least-once, the 0/1/2 ack spectrum, `MaxDeliver`, durable per-group
  cursors (#681, the same `streams/<hex(stream)>/cursor-<hex(group)>.ckpt` files and formats),
  per-stream attempt checkpoints (#358), the per-stream DLQ sink (#1110, the same
  `streams/<hex(stream)>/dlq/`), and key-shared routing (#64) all compose verbatim. In shared mode
  `streams/<hex(stream)>/` holds ONLY this consumer metadata — no segments.
- **Isolation is SHARED, not per-stream (I2's named tradeoff).** A torn tail on the one commit log
  truncates whichever streams had records in the torn region (bounded and reported); demux
  integrity still holds — every read re-verifies the stored tag, so stream A's record is never
  delivered to stream B.
- **Retention (#566) is ONE GLOBAL reap.** The shared log is reaped as a whole, FLOORED at the
  minimum committed record (mapped to its shared-log offset) across EVERY stream's consumer
  groups — no stream's un-consumed record is ever reclaimed, and one slow stream pins the whole
  shared log. Before any segment is unlinked the reap fsyncs a demux-floor checkpoint
  ([`shared-wal/reap-0.ckpt` and `reap-1.ckpt`](#what-the-shared-log-has-given-up-reap-0ckpt-and-reap-1ckpt-597): the
  new logical earliest shared offset + each stream's
  reaped-record position base), so a crash anywhere in the reap never renumbers a stream's
  positions; a physical log AHEAD of the checkpoint is refused fail-closed at open. Key compaction
  (#337) is not wired for the shared log.
- **The byte cap (#1116) counts for the ONE log.** An over-cap shared produce is the shared log's
  own `AtCapacity` drop-new shed. Under drop-oldest, the oldest segment of the shared log goes, so
  every stream with records in it loses them, and not only the one that the new record is for. The
  reap checkpoint above is written first here, too.
- **The hot-set LRU (#565) is inert.** `max_open_streams` bounds per-stream fds, and shared mode
  has none (one log serves every stream); the `max_streams` EXISTENCE cap (#863) still applies.
- **What named streams cannot do in shared mode.** The broker refuses it: messages with a subject, and
  consumers with a filter for subjects (#594: a record has room for a subject or for the name of its
  stream, not for both), streaming consumers (#544: the records of a stream do not lie next to each other),
  and streams with partitions or priority levels (#693: each of them has a log of its own). The default
  stream (`""`) has its own log in both modes, and can do all of this.
- **Mode-vs-layout is fail-closed BOTH WAYS at open (`InvalidData`).** A per-stream open of a data
  dir holding `shared-wal/` is refused (every named stream would silently read as empty); a shared
  open of a dir whose `streams/<hex>/` hold segments — or holding `pstreams/` — is refused (those
  records would be silently shadowed). Never a silent misread; the mode is restart-only and bound
  to the data dir's layout.

---

## On-disk segment models

Source: `crates/ironbus-core/src/format.rs`, `crates/ironbus-core/src/segment.rs`
(issues #4, #5).

A segment file begins with a 64-byte header (the file is 4 KiB-aligned) and, once
sealed, ends with a 32-byte footer. Both are little-endian and CRC32C-protected. The
records between them use the record frame above.

### SegmentHeader (on-disk, 64 bytes)

Frozen offsets (`segment_header_offsets`). Bytes `[44, 57)` are for encryption at rest (#780), and zero without it.

| offset | field            | type     | notes |
|--------|------------------|----------|-------|
| `[0, 8)`   | `magic`          | bytes[8] | frozen `"IRONBUS\0"` |
| `[8, 9)`   | `version`        | u8       | `FORMAT_VERSION` = 1, `FORMAT_VERSION_COMPACTED` = 2 on a compacted segment (#337, below), or `FORMAT_VERSION_ENCRYPTED` = 3 on an encrypted one (#780). A reader refuses any other value, and one that does not go with the `flags` |
| `[9, 10)`  | `checksum_algo`  | u8       | frozen `0x1` = CRC32C; a v1 reader rejects any other value |
| `[10, 12)` | `flags`          | u16      | bit 0 (`SEGMENT_FLAG_COMPACTED` = `0x0001`, #337) for a compacted segment, bit 1 (`SEGMENT_FLAG_ENCRYPTED` = `0x0002`, #780) for an encrypted one. No segment has both. All other bits are zero, and preserved on read |
| `[12, 20)` | `segment_id`     | u64      | monotonic segment identifier |
| `[20, 28)` | `base_seq`       | u64      | sequence of the first record in the segment |
| `[28, 36)` | `base_offset`    | u64      | log offset of the first record in the segment |
| `[36, 44)` | `created_unix_ms`| u64      | wall-clock creation time, milliseconds |
| `[44, 45)` | `aead_suite`     | u8       | the cipher (#780): `3` = XChaCha20-Poly1305, `0` without encryption. A reader refuses any other value. `1` and `2` were ciphers of a format that no release has had, and are not used again |
| `[45, 53)` | `key_id`         | u64      | the number that the operator has given the key (#780), never the key. Zero without encryption |
| `[53, 57)` | `key_check`      | u32      | tells the key from another one with the same number (#780): the first 4 bytes of the tag over the text `ironbus key check`, with a nonce of zeros. Zero without encryption |
| `[57, 60)` | reserved         | bytes[3] | zero |
| `[60, 64)` | `header_crc`     | u32      | CRC32C over bytes `[0, 60)` |

### SegmentFooter (on-disk, 32 bytes)

Written when a segment is sealed, and when recovery gives up damaged records in it
([RECOVERY.md section 3.6](RECOVERY.md#36-damage-in-a-finished-segment-when-the-broker-starts-1133)).
Frozen offsets (`segment_footer_offsets`).

| offset | field          | type | notes |
|--------|----------------|------|-------|
| `[0, 2)`   | `magic`        | u16  | frozen `0x4653` (`b"SF"`), distinct from the record magic |
| `[2, 3)`   | `version`      | u8   | `FORMAT_VERSION` = 1 |
| `[3, 4)`   | `checksum_algo`| u8   | frozen `0x1` = CRC32C |
| `[4, 12)`  | `segment_id`   | u64  | binds the footer to its header |
| `[12, 20)` | `last_seq`     | u64  | sequence of the last record in the sealed segment |
| `[20, 24)` | `record_count` | u32  | number of records in the sealed segment |
| `[24, 28)` | `damaged_records` | u32 | how many of these records are damaged and have been given up (#1133). Zero in an intact segment, where these bytes read the same as when they were reserved |
| `[28, 32)` | `footer_crc`   | u32  | CRC32C over bytes `[0, 28)` |

### Segment sizing constants

- `DEFAULT_SEGMENT_BYTES` = 64 MiB; `EDGE_SEGMENT_BYTES` = 8 MiB (edge profile).
- A record never spans two segments (the config validator keeps the max record size
  below the segment size).

### v2 COMPACTED segment (the compaction delta, #337)

Source: `crates/ironbus-core/src/format.rs` (the v2 consts), `crates/ironbus-core/src/segment.rs`
(`CompactionMeta`), `crates/ironbus-storage/src/compaction.rs` (the writer).

A COMPACTED segment is the output of an optional key-compaction clean (see
[COMPACTION.md](COMPACTION.md)). It is structurally a normal segment with two ADDITIVE facts: the
`SEGMENT_FLAG_COMPACTED` (`0x0001`) bit in the header `flags`, and a 44-byte compaction-metadata
block written immediately AFTER the standard 32-byte footer as the file's FINAL bytes. The header
and footer `version` bytes are stamped `FORMAT_VERSION_COMPACTED` = 2 on a compacted segment
(only); the footer is otherwise the IDENTICAL 32-byte layout. A v1 (non-compacted) segment is
byte-for-byte unchanged: the version byte is `2` ONLY when the COMPACTED flag is set. A v1-only
reader REFUSES a `version` = 2 segment with a typed `UnsupportedVersion` (fail-closed). The
records inside a compacted segment are the SURVIVORS, written at their ORIGINAL (sparse) offsets
and sequences; each survivor's original offset is reconstructed on read from its stored sequence
and the constant offset-minus-sequence delta.

A compacted segment's on-disk shape is therefore:
`[64-byte header (version 2, COMPACTED flag)] [survivor record frames, sparse seqs] [32-byte footer (version 2)] [44-byte CompactionMeta block]`.

#### CompactionMeta block (on-disk, 44 bytes)

Frozen offsets (`compaction_meta_offsets`). `block_crc` covers `[0, 40)`. The covered spans are the
ORIGINAL source set's TRUE ranges (NOT the sparse survivor range), so recovery advances its
chain-continuity expectation across the compacted segment by the covered span, not the survivor
count.

| offset (from block start) | field | type | notes |
|---|---|---|---|
| `[0, 8)`   | `covered_base_offset` | u64 | the source set's TRUE starting offset (its own field, NOT an alias of `base_offset`) |
| `[8, 16)`  | `covered_end_offset`  | u64 | one past the highest covered SOURCE offset |
| `[16, 24)` | `covered_base_seq`    | u64 | the source set's TRUE starting sequence |
| `[24, 32)` | `covered_end_seq`     | u64 | one past the highest covered SOURCE sequence |
| `[32, 40)` | `highest_covered_source_id` | u64 | the highest segment id this clean supersedes |
| `[40, 44)` | `block_crc`           | u32 | CRC32C over `[0, 40)` of this block |

The block is self-validating exactly like the footer: a reader of a `version` = 2 segment reads
the trailing block, checks `block_crc`, and rejects a torn or mismatched block the same way a torn
footer is rejected, so a half-written compacted segment never counts as a finished one. Whether
it is damaged or was not needed yet is told by the segments that it replaces
([RECOVERY.md section 6](RECOVERY.md)). The footer and this block are one
contiguous trailing write, so they become durable together. An encrypted
segment is not compacted (#1173), and a reader refuses a header that says both.

### `.tindex` timestamp-index sidecar (on-disk, #772)

A DERIVED, REBUILDABLE accelerator written beside each SEALED segment as
`seg-<id:016x>.tindex` (`crates/ironbus-storage/src/tindex.rs`, `crate::naming::
segment_tindex_name`). It is NOT part of the segment `.log` byte contract and NOT a
durability dependency: the segment records are authoritative, so a missing, torn, or
corrupt `.tindex` is rebuilt from a segment scan and never fails a log open. Because it is
a separate file, it never perturbs the segment `.log` byte image, and segment enumeration
(which matches only `.log`) never mistakes it for a segment. It is deleted together with its
segment, and a start deletes those that have no segment any more.

Layout: a fixed 40-byte header, then `entry_count` 16-byte anchors, then a trailing CRC32C
over every preceding byte. All little-endian.

| offset | field | type | notes |
|---|---|---|---|
| `[0, 4)`   | `magic`        | `[u8;4]` | `b"TIDX"` |
| `[4, 5)`   | `version`      | u8  | `1` (`TINDEX_VERSION`); an unrecognized version is treated as absent and rebuilt |
| `[5, 6)`   | `checksum_algo`| u8  | `0x1` (CRC32C), matching the segment footer |
| `[6, 8)`   | `reserved`     | u16 | zero |
| `[8, 16)`  | `segment_id`   | u64 | cross-checked against the segment header/slot on load; a mismatch rebuilds |
| `[16, 24)` | `base_offset`  | u64 | the segment's base offset (the first anchor's offset) |
| `[24, 32)` | `record_count` | u64 | the sealed segment's record count (a staleness cross-check) |
| `[32, 36)` | `stride`       | u32 | the record stride the anchors were built at (informational) |
| `[36, 40)` | `entry_count`  | u32 | the number of anchor entries that follow |
| `[40, 40 + 16*N)` | `anchors` | `[(u64, u64); N]` | `(offset, exclusive prefix-max timestamp)` per anchor, ascending by offset, prefix-max NON-DECREASING; one anchor per `stride` records |
| `[40 + 16*N, +4)` | `crc` | u32 | CRC32C over all preceding bytes |

The exclusive prefix-max (the max producer timestamp across every record STRICTLY BEFORE
the anchor's offset) is what makes a seek exact versus a full scan even for NON-MONOTONIC
producer timestamps: the anchor is a true lower bound, so a binary search plus a bounded
forward scan lands on the same offset a full scan would. `decode` rejects (and the caller
rebuilds) on any bad magic/version/CRC or structural violation, so a corrupt sidecar is
never trusted.

---

## On-disk checkpoint models

Source: `crates/ironbus-storage/src/checkpoint.rs`, `crates/ironbus-core/src/cursor.rs`
(issues #60, #61, #235).

### Checkpoint slot (on-disk)

A checkpoint file has two fixed-size slots, and nothing else unless it is about a cursor (see
[below](#a-cursor-that-does-not-fit-in-a-slot)). Writes alternate slots by sequence
parity; on recovery the higher-sequence slot whose CRC validates wins, so a torn write
regresses to the prior durable value, never a torn or invented one. Before the first write
after a start, the file is synced: the broker before may have been killed after its last
write, and before the sync. So whatever happens, one slot is on the disk, and the other one is
written. If a sync fails, the next write goes to the same slot again. Once a slot has its space
on the disk, and its payload leaves 4 KiB or more of it free, a write only writes what is before
and after this gap. So the padding there can be anything, such as a part of an older payload.

Per slot (little-endian):

| field     | type      | width | notes |
|-----------|-----------|-------|-------|
| `seq`     | u64       | 8     | nonzero; `0` means "never written" |
| `len`     | u16       | 2     | meaningful payload length, `<= MAX_PAYLOAD` |
| `payload` | bytes     | 64    | `MAX_PAYLOAD` = 64; only the leading `len` bytes are meaningful, the rest is padding, except for its last 12 bytes |
| `crc`     | u32       | 4     | CRC32C over `seq`, `len`, and the leading `len` payload bytes (padding and CRC excluded) |

Slot length = `8 + 2 + 64 + 4` = 78 bytes; `CHECKPOINT_LEN` = 156 bytes (two slots).

If the payload leaves them free (here, if it has at most 52 bytes), the last 12 bytes of its
place say more about it:

| field   | type | width | notes |
|---------|------|-------|-------|
| `at`    | u32  | 4     | 0, or where the whole payload is ([below](#a-cursor-that-does-not-fit-in-a-slot)) |
| `len`   | u32  | 4     | 0, or its length |
| `check` | u32  | 4     | CRC32C over `seq`, the last 4 bytes of the payload, and the rest of it, in this order (1 if that is 0) |

A slot whose payload has another `check` does not count. `crc` is not enough for that. The
payload of a cursor ends with a CRC32C of its own, and then the CRC32C of anything that ends
with this payload does not depend on what it says, only on how long it is. So if a power failure
leaves an older payload of the same length next to a new `seq`, `crc` still fits. Older versions
have written zeros there, and do not look at these bytes. In a slot of theirs, only `crc` counts.

### AckCursor snapshot (the checkpoint payload)

Source: `cursor.rs`. This is the payload stored in a checkpoint slot for a work-group's
committed cursor. It is the committed watermark plus a run-length acked-ahead set.

| field        | type  | width | notes |
|--------------|-------|-------|-------|
| `version`    | u8    | 1     | `SNAPSHOT_VERSION` = 1 |
| `committed`  | u64   | 8     | committed watermark (every offset below it is acked) |
| `ahead[]`    | pairs | 16 each | zero or more `(start: u64, end: u64)` acked-ahead ranges; run count is implicit in the length |
| `crc`        | u32   | 4     | CRC32C over every preceding byte of the snapshot |

`SNAPSHOT_MIN_LEN` = `1 + 8 + 4` = 13 bytes (no ahead ranges). A payload shorter than
this is read as the legacy committed-only format (its leading 8 LE bytes the committed
offset). The default work-group's checkpoint file is `cursor.ckpt`; a named group's is
`cursor-<hex(name)>.ckpt`, where the group name is lowercase-hex-encoded so a path-unsafe
name is a safe, reversible filename. The OFFLINE `group reset` verb (#299, #586; also
`admin consumer-reset`) rewrites this exact file, or for another stream the one in that
stream's directory: it writes the `AckCursor::resume(target)` snapshot (committed watermark, no
ahead set) through the same dual-slot CRC checkpoint, so the broker's recovery reads it
natively. It also removes the group's delivery counts, `attempts.ckpt` or
`attempts-<hex(name)>.ckpt`. The canonical filename helpers are
`ironbus_storage::naming::cursor_checkpoint_name` and `attempts_checkpoint_name`,
which the engine and the offline verb share so the names cannot drift.

#### A cursor that does not fit in a slot

A slot has room for two ranges. A cursor with more of them is written as a whole after both
slots, and its slot has a short form with the first two ranges. In that slot, `at` says where the
whole one is, at least `CHECKPOINT_LEN`, `len` is its length, and `check` is about it, not about
the short form. (The first version that did this has written its plain CRC32C instead. That
counts, too.)

It is written before the slot, and not over the one that the other slot speaks of. So whenever
a crash comes, a start finds the last cursor that was saved as a whole. If neither slot has a
whole one, the short form of the newer slot counts, and the group gets some messages again that
it has confirmed. If the disk has no room for the whole one, only the short form is written, and
not even that if the cursor that is there has more confirmed messages. The file is never
longer than `CHECKPOINT_LEN` and three times the longest snapshot. A version that does not know
this only reads the slots, whose checksum does not cover the padding, and gets the short form.
Source: `Tail` and `SlotCheckpoint::write_long` in `checkpoint.rs`, `save_cursor` in
`crates/ironbus-server/src/engine/saving.rs`.

#### Where the cursors are

These cursor files live at the DATA-DIR ROOT for the DEFAULT stream `""`. A NAMED stream's
per-group consumer cursors (V2-M2, #681) use the **same snapshot format and the same
`cursor-<hex(group)>.ckpt` filename**, but rooted in **that stream's own subdirectory** —
`streams/<hex(stream)>/cursor-<hex(group)>.ckpt` — so a stream's consumer cursors are
co-located with (and recover beside) its own log, the `dlq/` subdir pattern generalized. This
is a NEW file LOCATION, not a new byte layout: the payload is byte-identical to the default
stream's cursor snapshot, so the format registry / `FORMAT_VERSION` is unchanged. A named
stream that is only produced-to (never consumed) has no such file and resumes fresh at offset
0. On a clean shutdown every live named-stream group's cursor is flushed alongside the default
stream's (`Engine::checkpoint_all_groups`), and every one is resumed at open, so a named-stream
consumer survives a restart exactly as a default-stream consumer does.

A named stream's per-group durable ATTEMPT COUNTS (the `MaxDeliver`/poison-cap state, #681 DLQ
follow-up) ride the **same rule**: the default stream's `attempts-<hex(group)>.ckpt` snapshot
format, verbatim, rooted in the stream's own subdirectory —
`streams/<hex(stream)>/attempts-<hex(group)>.ckpt` — flushed and resumed beside the cursor. So a
poison message in flight on a named stream resumes at its true attempt number after a restart
(never resetting to 1) exactly as on the default stream. Like the cursor, this is a new file
LOCATION, not a new byte layout; a pre-follow-up broker simply ignores it and resumes that
group's poison at attempt 1 (at-least-once safe). A group that has an `attempts-<hex>.ckpt` but
no `cursor-<hex>.ckpt` (older versions leave it like that if nothing was ever committed) is still
rediscovered at open.

A group that reads a partition or a priority level has a position and attempt counts there. The
two files are in the directory of that partition or level,
`pstreams/<hex(stream)>/p-<index>/` or `prstreams/<hex(stream)>/p-<level>/`, with the same names
and in the same formats. The number has eight hexadecimal digits.

### DLQ redrive watermark (the offline redrive checkpoint, #299)

Source: `crates/ironbus-storage/src/dead_letter_tools.rs`. `dlq redrive` remembers how far it has put the
dead letters of a sink back into their stream. That is in the file `<target>-redrive.ckpt` next to the
directory `<target>/` of the sink, so in `dlq-redrive.ckpt` for `dlq/`. It is the SAME two-slot CRC
checkpoint slot format above (no new on-disk format), with an 8-byte payload: a little-endian `u64`, the
offset in the sink after the last record that was put back. Its absence means "nothing redriven yet". It is
written ONLY after the messages are durable in the stream. So after a crash, the next redrive can put some
of them back a second time, but it leaves none out, and after a completed one it puts back nothing. A
position beyond the end of the sink counts as absent: then the sink is a new one. `dlq purge` removes the
file before the records of the sink. Nothing else in the data directory can have such a name.

### Attempt-count snapshot (the checkpoint payload, #358)

Source: `crates/ironbus-core/src/attempt.rs`. This is the payload stored in a separate
two-slot checkpoint for a work-group's durable per-message delivery-attempt counts: the
`{offset -> attempt}` map of its in-flight (delivered but unacked) entries, so `MaxDeliver`
survives an unclean restart. Bounded by `max_in_flight` per group.

| field        | type  | width   | notes |
|--------------|-------|---------|-------|
| `version`    | u8    | 1       | attempt `SNAPSHOT_VERSION` = 1 (distinct from the cursor's) |
| `count`      | u32   | 4       | number of `(offset, attempt)` pairs that follow |
| `pairs[]`    | pairs | 12 each | `count` `(offset: u64, attempt: u32)` pairs in strictly ascending offset order |
| `crc`        | u32   | 4       | CRC32C over every preceding byte of the snapshot |

`ATTEMPT_SNAPSHOT_MIN_LEN` = `1 + 4 + 4` = 9 bytes (no pairs). The default group's file is
`attempts.ckpt`; a named group's is `attempts-<hex(name)>.ckpt`. A NAMED stream's per-group
attempt counts use the SAME `attempts-<hex(group)>.ckpt` file, rooted in that stream's own
subdirectory (`streams/<hex(stream)>/attempts-<hex(group)>.ckpt`, #681 DLQ follow-up) — a new
LOCATION, not a new byte layout. It is its OWN two-slot checkpoint with a larger per-slot
payload cap (`ATTEMPTS_PAYLOAD` = 32 KiB) than the 64-byte cursor slot, since the map scales
with `max_in_flight`. The format is ADDITIVE to the prior model: a data directory written
before #358 simply has no attempts file, which decodes as "no carried counts" (every in-flight
message resumes at attempt 1, the historical behavior); a torn snapshot degrades the same way
and never blocks open. A save does not write the file if it has the same counts already.

### Saved producers (`producers-0.ckpt` and `producers-1.ckpt`, #638)

Source: `crates/ironbus-storage/src/producers.rs` and `crates/ironbus-core/src/producer_state.rs`. The last
number of each producer is in the log, on its last message
([Producer mark](#producer-mark-on-disk-behind-the-headers-conditional)). But a log can be long, and retention deletes
its oldest messages. So the broker also saves these numbers: with the first numbered message, when it stops, when the
finished segments behind the last save have at least four times its size, and before messages are deleted that the
last save does not cover. A start takes the last save, and then the numbers of the messages from `covered` on. If
nobody numbers messages, there are no such files.

Each stream has numbers of its own, so these files are next to the segments that they are about: in the data directory
for the default stream, and in `streams/<hex(stream)>/` for a named one. The broker also saves the numbers of a named
stream when it closes the stream because too many others are open.

This is NOT the two-slot checkpoint above, because a save can be longer than a slot. Save number `n` goes into the
file `producers-<n % 2>.ckpt`, so that an interrupted one leaves the save before it alone. The first one goes into both.

| field        | type  | width   | notes |
|--------------|-------|---------|-------|
| `number`     | u64   | 8       | which save it is, beginning with 1; the higher one of the two files counts |
| `length`     | u32   | 4       | length of everything between this field and `crc` |
| `version`    | u8    | 1       | 2 |
| `covered`    | u64   | 8       | the save has the numbers of all messages before this offset |
| `count`      | u32   | 4       | number of producers that follow |
| `producers[]`|       | 29 or 45, + id each | `id_len: u32`, the id, `epoch: u64`, `has_last: u8` (0, 1 or 2), and the `seq: u64` and `offset: u64` of its last message, or zeros. If `has_last` is 2, messages before the last one may be [lost](#producer-mark-on-disk-behind-the-headers-conditional), and two more fields follow: the first number that is accepted once more, and the first one after that which is not (`u64` each). The producer that has been silent for the longest time comes first |
| `crc`        | u32   | 4       | CRC32C over every preceding byte |

A file can have more bytes behind these, from an earlier and longer save. If only one file is damaged, that was a
crash, and the other one counts. There are two cases in which no save counts: both files are damaged (or a later
version of the broker has written something that this one does not know, for example a `has_last` of 2), or the log does
not have all messages from `covered` on any more, because an older version has deleted or compacted some. Then the broker
only takes the numbers of the messages in the newest segment that has any, and says so in its log. From a producer that
it does not know, it takes any number.

Older versions had `producer-seq.ckpt` instead (snapshot version 1, in a two-slot checkpoint), and did not mark the
messages. What this file says is taken over, and it is removed with the next save.

### What the shared log has given up (`reap-0.ckpt` and `reap-1.ckpt`, #597)

Source: `crates/ironbus-storage/src/shared_wal.rs`. Only with `--storage-mode shared-wal`, next to the segments in
`shared-wal/`. Before the broker deletes a segment there, it saves from which offset on the records count, and how many
messages each stream had before that. Without this, a stream would count its messages from 0 again after a start.

The two files take turns like [those of the producers](#saved-producers-producers-0ckpt-and-producers-1ckpt-638), and have
the same fields around what is saved:

| field        | type  | width   | notes |
|--------------|-------|---------|-------|
| `number`     | u64   | 8       | which save it is, beginning with 1; the higher one of the two files counts |
| `length`     | u32   | 4       | length of everything between this field and `crc` |
| `version`    | u8    | 1       | 1 |
| `earliest`   | u64   | 8       | the offset of the first record that counts |
| `count`      | u32   | 4       | number of streams that follow |
| `streams[]`  |       | 10 + name each | `name_len: u16`, the name, and `base: u64`, the number of its messages before `earliest`. Streams without any are left out |
| `crc`        | u32   | 4       | CRC32C over every preceding byte |

The files get space for all streams as soon as these exist, so that messages can be deleted on a full disk, too. If a save is
intact but cannot be understood, or if the log begins after `earliest`, the broker refuses to start, because the positions of
the streams would be wrong.

Older versions had `reap.ckpt` instead, a two-slot checkpoint with the same content, but at most 60 KiB of it. With more
streams than that, they could not delete anything. What it says is taken over, and it is removed with the next deletion. An
older version refuses to open the shared log after that.

### What compaction has done (`compacted.ckpt`, #337)

Source: `crates/ironbus-storage/src/log/compacting.rs` (`Cleaned`). A two-slot checkpoint in the folder of a log that
has been compacted, with three offsets (u64, little-endian, 24 bytes in all):

| field | notes |
|---|---|
| `end` | The messages before this have been compared with each other. |
| `left_out_from`, `left_out_to` | The segments that were left out because they are damaged or not on this disk are between these two offsets. Both are 0 if there are none. |

The broker only uses this to save work. Without the file, or if it is damaged or `end` is beyond the end of the log, all
messages count as new. So the file has no version.

### Binding-table snapshot (the checkpoint payload, #1106)

Source: `crates/ironbus-server/src/engine.rs` (`BindingTable::snapshot_payload` /
`decode_bindings_snapshot`); slot machinery `crates/ironbus-storage/src/checkpoint.rs`
(`BindingsCheckpoint`, `BINDINGS_PAYLOAD` = 60 KiB per slot). This is the payload stored in
`bindings.ckpt` at the DATA-DIR ROOT (broker-global routing state — the same artifact in both the
per-stream and shared-WAL storage modes): the FULL subject->stream binding registry (#585), so
subject routing survives a restart without any client re-binding.

| field       | type  | width    | notes |
|-------------|-------|----------|-------|
| `version`   | u8    | 1        | binding snapshot version = 1; an UNKNOWN version refuses the open (fail-closed), never a mis-decode |
| `count`     | u32   | 4        | number of entries that follow |
| `entries[]` | pairs | variable | `count` entries, each `pattern_len: u32` + pattern bytes (a #567 pattern) + `stream_len: u32` + stream-name bytes (`""` = the default stream) |

Durability discipline (the #1106 contract): the checkpoint is REWRITTEN AND FSYNCED ON EVERY
BINDING MUTATION, strictly BEFORE the `BindSubject` ack and before the rebuilt routing trie is
swapped in — so an acked bind is always recoverable, and a torn slot can only ever be a bind that
never acked (the dual-slot CRC discipline then regresses to the prior durable table).
A client that hears that nothing had to be changed relies on that, too. So the broker writes the table
again first, if it does not know that the file is synced, as after a start or a failed write.
`UnbindSubject` (tag 53) takes an entry out of the table in the same way. Bindings
mutate rarely (admin-scoped), which is why the
full-table rewrite is the right cost model — no cadence, no replay. The file is created LAZILY on
the first bind, so a broker that never binds a subject has a byte-for-byte unchanged disk image. A
bind whose RESULTING table would not fit the 60 KiB slot is refused fail-closed with the typed
`ERR_BINDING_TABLE_FULL` (the previous table stays installed and durable). UNLIKE the tolerant
cursor family, this payload is LOAD-BEARING routing state: a CRC-VALID slot that fails to decode
(unknown version, truncated field, invalid pattern or stream name, trailing garbage) REFUSES the
open (the posture of the shared WAL's reap checkpoint) rather than starting with a silently emptied routing
table. Recovery rebuilds the trie AFTER every stream substrate has recovered and deliberately
declares NOTHING: a recovered binding whose target stream has no on-disk state is KEPT (a binding
is routing config that may outlive its stream), and the first subject publish re-materializes the
stream via declare-on-first-produce — identical to the live table's semantics. A pre-#1106 broker
ignores the file entirely (bindings simply start empty, the historical behavior), so the artifact
is ADDITIVE and downgrade-safe.

### Cold-segment manifest snapshot (the checkpoint payload, #643 tiered storage)

Source: `crates/ironbus-storage/src/cold.rs` (`ColdManifest::encode_payload` /
`decode_payload`, `ColdEntry`); slot machinery `crates/ironbus-storage/src/checkpoint.rs`
(`ColdManifestCheckpoint`, `COLD_MANIFEST_PAYLOAD` = 60 KiB per slot). This is the payload stored
in `cold-manifest.ckpt` at a LOG's ROOT (per-log, one per data dir for the default log): the set of
SEALED segments that have been offloaded to the object store ([`ColdStore`]) and are now REMOTE
(their local `seg-<id>.log` may be absent), plus each one's fetch-verification metadata.

| field       | type    | width    | notes |
|-------------|---------|----------|-------|
| `magic`     | bytes[4]| 4        | `IBCM` ("IronBus Cold Manifest"); a CRC-valid slot with a wrong magic is a corrupt manifest, never silently empty |
| `version`   | u8      | 1        | cold-manifest version = 1; an UNKNOWN (higher) version fails the open closed, never a mis-decode |
| `count`     | u32     | 4        | number of `entries[]` that follow |
| `entries[]` | records | 53 each  | `count` fixed-width entries (id-ascending), each: `segment_id: u64`, `base_offset: u64`, `base_seq: u64`, `record_count: u64`, `max_timestamp_ms: u64`, `byte_len: u64` (the exact uploaded file length), `crc32c: u32` (over the whole uploaded segment file), `flags: u8` (bit 0 = compacted, reserved) |

Durability discipline (the #643 contract, where a bug is PERMANENT DATA LOSS): the manifest is
the COMMIT POINT of an offload. Per segment the ordering is **upload the bytes to the object store
(durable) → record the segment REMOTE in the manifest and FSYNC it → only THEN delete the local
`seg-<id>.log`** — a local segment is NEVER unlinked before BOTH its remote copy AND its manifest
entry are durable. A crash before the manifest fsync recovers fully-local (the still-present local
file is authoritative; the orphaned object is overwritten by an idempotent re-offload); a crash
after it recovers fully-remote-and-recorded. On a retention reap of a remote segment the manifest
entry is removed (fsync) FIRST, then the object is best-effort deleted, so a crash leaves at worst a
bounded orphan object (no dangling REMOTE pointer). A fetch RE-VERIFIES the fetched bytes against
`byte_len` + `crc32c` + a structural header/footer scan and fails closed (`StorageError::ColdCorrupt`)
on any mismatch, so a corrupt object store never delivers garbage. UNLIKE the tolerant cursor
family, this payload is LOAD-BEARING: a CRC-VALID slot that fails to decode (wrong magic, unknown
version, malformed entry table) REFUSES the open (`StorageError::ColdManifestCorrupt`, the
posture of `bindings.ckpt` and the shared WAL's reap checkpoint) rather than dropping remote pointers and then tripping
`SegmentChainBroken` on the offloaded holes; a TORN slot (a never-committed write) regresses to the
prior durable manifest. The file is created LAZILY on the first offload, so a broker that never
offloads has a byte-for-byte unchanged disk image (the default-OFF conformance guarantee). Recovery
is MANIFEST-AWARE: it reads the manifest FIRST, PURGES any restore-on-access cache file for a REMOTE
id (a `seg-<id>.log` a prior run re-materialized on a cold read is a process-lifetime, re-fetchable
copy, never a chain anchor, so a partial or torn restore can never create a phantom
gap), then SPLICES the manifest's offloaded (oldest) prefix back into the chain so an
offloaded segment recovers as PRESENT (never a torn `SegmentChainBroken` gap), validating that the
offloaded set abuts the local chain exactly. A pre-#643 broker cannot open a log whose oldest
segments are offloaded (it would trip `SegmentChainBroken` on the absent files); a #643+ broker
requires the object-store backend re-attached after a restart to read an offloaded segment
(`StorageError::ColdStoreUnavailable` is surfaced fail-closed until it is). Offload runs BEST-EFFORT
on the retention tick (after a produce's commit), so a cold-store outage or a full manifest can
never fail a produce — it bumps `ironbus_cold_offload_errors_total{reason}` + `warn!`s and the next
tick retries.

---

## On-disk DLQ model

Source: `crates/ironbus-storage/src/dlq.rs` (issues #63, #9).

The dead-letter sink is a SECOND segmented log rooted at the `dlq/` subdirectory of the
data directory. A DLQ record reuses the exact record/segment format above: the original
poison record is preserved verbatim (its `key`, `payload`, original `timestamp_ms`, and its
subject, if the log it comes from has that, in the subject field of the record), and the
dead-letter metadata is packed as a fixed, self-describing prefix of the DLQ record's
`headers` blob, ahead of the original headers. Dead letters that an older version has stored
have no subject.

The DEFAULT stream's sink lives at the data-dir root `dlq/` — or, with a configured
dead-letter EXCHANGE (#551), one sink PER exchange target at the root `<target>/` subdirs.
An exchange is an ORDERED, bounded (at most 16), validated list of target subdir names
(`[A-Za-z0-9._-]`, never one that the broker uses itself, see
[CONFIG.md](CONFIG.md)); the classic sink is addressable as the
target literally named `dlq`. A dead message (max-deliver, TTL-expired with the routing
flag, or an explicit `Term` reject) FANS OUT: the forensic copy is appended+fsynced to
EVERY target BEFORE the source cursor commits, each target guarded by its OWN per-group
exact-offset idempotency set — so a crash anywhere mid-fan-out redelivers-and-re-poisons
and only the missing targets are appended (never a lost copy, never a doubled one, per
target). A NAMED stream's poison (#681 DLQ follow-up) routes to that stream's OWN sinks,
`streams/<hex(stream)>/<target>/` (the fixed `streams/<hex(stream)>/dlq/` when no exchange
is configured) — the same on-disk record format and the same crash-atomic, exactly-once
move, keyed by `(stream, group, source_offset)` so dead-letters (and their per-group
idempotency sets) are ISOLATED per stream, co-located with the stream's log. A partition or a
priority level has its own sinks in the same way, in its own directory
(`pstreams/<hex(stream)>/p-<index>/<target>/` or `prstreams/<hex(stream)>/p-<level>/<target>/`).
These are new
LOCATIONS, not new byte layouts: the DLQ record format / `FORMAT_VERSION` is unchanged
(an exchange target holds v2 reason-carrying records; the unconfigured fixed `dlq/` keeps
v1, byte-identical). The move ordering is identical to the default's: APPEND+FSYNC the
forensic copy to every target, THEN commit the source cursor (in memory; the named cursor's
durability is the lagging #681 checkpoint), so a crash between the two redelivers-and-
re-poisons and each sink's rebuilt exact set makes its re-poison a no-op append (never
lost, never doubled). Each sink is opened lazily on its first dead-letter (a broker that
never poisons never creates any sink subdir) or eagerly at open when the subdir already
exists, so every idempotency set is present before the first re-poison.

### DLQ headers metadata prefix (on-disk, within a DLQ record's `headers`)

`DLQ_META_LEN` = `4 + 8 + 4 + 2 + 2` = 20 bytes, then the two variable spans.

| offset (within the headers blob) | field            | type  | notes |
|----------------------------------|------------------|-------|-------|
| `[0, 4)`   | `magic`            | bytes[4] | `DLQ_HEADER_MAGIC` = `"DLQ1"` |
| `[4, 12)`  | `source_offset`    | u64   | the SOURCE log offset the poison message had in the main log |
| `[12, 16)` | `attempt`          | u32   | the delivery (attempt) count at which it was poisoned |
| `[16, 18)` | `group_len` (`g`)  | u16   | length of the consumer group name |
| `[18, 20)` | `orig_headers_len` (`h`) | u16 | length of the original headers |
| `[20, 20+g)`     | `group`      | string | the consumer group name bytes |
| `[20+g, 20+g+h)` | `orig_headers`| bytes | the original record's headers verbatim |

`decode_dlq_headers` requires the blob to be EXACTLY `20 + g + h` bytes (a longer or
shorter blob is rejected as foreign/corrupt).

### DlqEntry (the decoded view of one DLQ record)

`decode_entry` reconstructs this in-memory view (it is not a separate on-disk layout):

| field          | type   | notes |
|----------------|--------|-------|
| `dlq_offset`   | Offset | the entry's position in the DLQ sink (NOT the source offset) |
| `group`        | string | consumer group the message was poisoned in |
| `source_offset`| u64    | source log offset |
| `attempt`      | u32    | attempt count at dead-letter |
| `reason`       | enum   | why the group gave it up: max-deliver (also for a `DLQ1` record), expired, or rejected |
| `timestamp_ms` | u64    | the original record's producer timestamp (preserved) |
| `key`          | bytes  | the original key (preserved verbatim) |
| `subject`      | bytes  | the original subject, empty if there is none |
| `headers`      | bytes  | the original headers (metadata stripped) |
| `payload`      | bytes  | the original payload (preserved verbatim) |
| `original_flags` | flags | the original record's flags |

The crash-atomic, exactly-once move goes by the group and the message: its `source_offset`,
time and checksum. The `attempt` does not matter for it. The DLQ log itself is the source of
truth: on open, the sink rebuilds which messages of each group it has; there is no sidecar.

---

## Wire frame models

Source: `crates/ironbus-proto/src/frame.rs` (envelope), `crates/ironbus-proto/src/message.rs`
(bodies), `crates/ironbus-server/src/session.rs` (server response bodies) (issues #11, #179).

### Frame envelope

```
[ len: u32 LE ][ type: u8 ][ body: (len - 1) bytes ]
```

`len` is a little-endian u32 counting the type byte plus the body (NOT a varint). The
envelope is forward-compatible: an unknown type tag still frames at the envelope level
(the length lets a reader skip it). `MAX_FRAME_LEN` = `16 * 1024 * 1024 + 64 * 1024`
(16 MiB + 64 KiB); a length prefix over the effective cap is rejected before any
allocation, and a zero length is `EmptyFrame`.

This limits what can be sent (`message.rs`):

- The key, the headers and the payload of a message have at most `MAX_MESSAGE_LEN` = 16,842,722
  bytes together, so that the message fits into a `Deliver` frame. That frame has 16 bytes more
  besides the message than a `Pub` frame. So the broker refuses a message that fits into its `Pub`
  frame, but not into a `Deliver` frame, with an `Err`. The subject of a message counts, too, with 2
  bytes for its length, and with the name of the tenant in front of it. An older version may have
  stored a message that is too large. It is not delivered: a consumer group does not get it, and a
  streaming consumer that asks for messages from there on gets an `Err` that names it. If it is only
  too large together with its subject, it is delivered without that.
- A `DeliverBatch` has at most `MAX_BATCH_LEN` = 16,842,728 bytes of records. The broker sends long
  answers in parts, so that it does not need memory for a whole answer. So its batches have at most
  1 MiB, unless there is only one message in them. An answer can have any number of batches, and
  single messages before and after each of them. It ends with a `FlowEnd` or an `Err`.

### FrameType tags (frozen wire bytes)

These are the REAL frozen tags, pinned by the `type_tags_have_their_exact_frozen_wire_values`
test in `frame.rs`. They start at 1 and are contiguous.

| tag | FrameType   | direction | body |
|-----|-------------|-----------|------|
| 1   | `Connect`   | client to server | `ConnectBody` (below): the client's per-consumer credit request (#292); an EMPTY body is still valid (an old client, server uses its defaults) |
| 2   | `Info`      | server to client | `InfoBody` (below): the server's advertised per-consumer credit defaults/caps and the negotiated value (#292); an EMPTY body is still valid (an old server, client keeps its local credit) |
| 3   | `Ping`      | either    | empty |
| 4   | `Pong`      | either    | empty |
| 5   | `Pub`       | client to server | `PubBody` (below) |
| 6   | `Sub`       | client to server | `SubBody` (the whole body is the work-group name) |
| 7   | `Unsub`     | client to server | empty (reverts to the default group) |
| 8   | `Ack`       | client to server | `AckBody` (carries the op: ack/nack/term/progress) |
| 9   | `Nack`      | reserved  | a client sends a nack as an `Ack` frame with the Nack op; the standalone tag is reserved |
| 10  | `Flow`      | client to server | a 4-byte LE u32 credit (the requested batch size) |
| 11  | `Ok`        | server to client | reserved body-less success; not overloaded with a typed body |
| 12  | `Err`       | server to client | a UTF-8 message |
| 13  | `Deliver`   | server to client | `DeliverBody` (below) |
| 14  | `PubAck`    | server to client | the assigned durable `offset` as an 8-byte LE u64 |
| 15  | `AckStatus` | server to client | a one-byte status (below) |
| 16  | `FlowEnd`   | server to client | the count delivered in the batch as a 4-byte LE u32. After a `StreamFetch` that starts at a time or at the position of its group, the offset where the answer starts follows as an 8-byte LE u64 (#550) |
| 17  | `DeadLetter`| server to client | `DeadLetterBody` (9 bytes, below) |
| 18  | `Truncated` | server to client | `TruncatedBody` (16 bytes, below) |
| 19  | `CumulativeAck` | client to server | `CumulativeAckBody` (below): the exclusive `up_to` offset then the group name |
| 20  | `PubAckDuplicate` | server to client | the durable `offset` of the message that is there already, as an 8-byte LE u64 (a benign dedup hit, #33), or that of the producer's last message if it numbers them (#638): same body shape as `PubAck`, `duplicate = true` by the frame type alone, `rc = 0` |
| 21  | `GapMarker` | server to client | `GapMarkerBody` (25 bytes, below): a permanently-absent offset span `[from, to)` + `bytes_skipped` + reason (#346). The consumer-visible, per-consumer OPT-IN twin of `Truncated` (tag 18); sent only to a consumer that advertised the capability, in place of `Truncated`, so an old consumer never receives it |

The tags from **22** on came later, under the same rule: no tag ever changes its meaning. How their
bodies look is said at each variant in `ironbus-proto`, and not again here. This is what they are for:

| tag | FrameType | plane / direction | purpose |
|-----|-----------|-------------------|---------|
| 22  | `ProduceConfirm` | server to client | What became of a message that was published with level 2: `offset` (8B LE) + one-byte status, see [the statuses](#produceconfirmbody-wire-body-of-produceconfirm). It does not name a stream, so there are none but for the default stream of the broker: a publish with level 2 of a tenant, or to a named stream, gets `Err` (#494, #497) |
| 23  | `Fetch` | client to server | batched work-group pull; answered with the existing `Deliver`/advisory frames terminated by one `FlowEnd` (#464). If there is no message, the answer waits up to `expires_ms` for one, but at most 30 s, or as long as `--consume-longpoll-ms` says if that is more. With an `expires_ms` of 0, that setting alone counts, and with `no_wait`, the answer does not wait |
| 24  | `StreamFetch` | client to server | Tier-S window fetch: `start_offset` + caps, plus the ADDITIVE optional `start_time_ms`/`end_time_ms` seek-by-time block appended inside `field_len` only when it is needed, so an offset-only fetch is byte-identical (#543, #772). A byte of flags can follow that block. Its bit 0 says to start at the position of the group, whatever `start_offset` is (#550). A broker of version 0.1.0 does not know that and starts at `start_offset`. After this byte, `expires_ms` can follow as an 8-byte LE u64 (#1100): if the stream has nothing for the consumer yet, the reply waits so long for a message, but at most 30 s, or as long as `--consume-longpoll-ms` says if that is more. Without it, and with an `end_time_ms`, the reply does not wait. A broker that knows `expires_ms` says so in every `Info`, with bit 2 of the second flags byte. An older one replies at once, so a client that relies on waiting must not ask it. The reply starts with one `GapMarker` or `Truncated` if the messages at the start have been deleted (#544) or are damaged (#1074), and ends before damage that comes later, so the next fetch starts with it. A start after the end of the stream is refused with `ERR_OFFSET_OUT_OF_RANGE`. Records that compaction removed are left out without a notice: the offsets jump. The reply also ends before a compressed message that the broker cannot decompress for a client without `CONNECT_FLAG2_COMPRESSED_DELIVERY`. If there is nothing before it, the reply is an `Err` that names the message (#1066) |
| 25  | `StreamCommit` | client to server | Tier-S cumulative cursor commit for a streaming group (#550). It makes no difference whether the messages have been deleted in the meantime |
| 26  | `DeliverBatch` | server to client | one contiguous Tier-S run as raw on-disk frame bytes; capability-gated (an old client always gets per-record `Deliver`s) (#541) |
| 27  | `Raft` | none | of the first cluster mode, which is gone (#578). Not used again |
| 28  | `StreamDeclare` | client to server | create a stream if there is none with this name (#588), with partitions (#693) or priority levels (#553) if there are more than one |
| 29  | `StreamInfo` | client to server | ask what the broker knows about a stream (#588). The answer has the same tag: whether it exists, its last and first offset, how many partitions or priority levels it has (#693), and the [id of its history](#which-message-an-offset-means) if the client has asked for it. A broker of version 0.1.0 leaves out everything after the last offset |
| 30  | `PubTo` | client to server | stream-addressed publish (stream id + embedded `PubBody`) (#588), to one level if the stream has priority levels (#553). It can say which number came before, for a producer that [leaves some out](#pubbody-wire-body-of-pub), and have a [subject](#the-subject-of-a-message) |
| 31  | `SubTo` | client to server | stream-addressed subscribe (stream id + group) (#588), to one partition if the stream has them (#693). A byte of flags can follow. Bit 0 is for [ephemeral groups](#ephemeral-consumer-groups-771-v2-m1), bit 1 for a consumer that will send `StreamFetch` requests, whatever it has said when it connected (#550), and bit 2 for one that [only wants new messages](#where-a-new-group-starts). The broker refuses the second if the group cannot stream |
| 32  | `FetchRecords` | none | of the first cluster mode, which is gone (#590). Not used again |
| 33  | `FetchResponse` | none | of the first cluster mode, which is gone (#590). Not used again |
| 34  | `BindSubject` | client to server | bind a `*`/`>` subject pattern to a stream (#585). It needs the scope `admin` if the broker has a login, or `subscribe` for `_INBOX.>` to `_INBOX`, where the replies to requests go (#764). The `Ok` comes after the binding is on the disk (`bindings.ckpt`), so it is still there after a restart (#1106) |
| 35  | `PubSubject` | client to server | publish by literal subject; fail-closed single-home resolution (#585) |
| 36  | `SubSubject` | client to server | subscribe by subject (#585): a literal one, or a pattern as the group's filter (#594). With a pattern, the group reads the stream that all these subjects are bound to. If there is none, it reads the only one that has some of them. A byte for the mode can follow, and then a byte of flags with bits 0 and 2 of `SubTo`. A broker of version 0.1.0 ignores them; a later one says that it knows them, as it does for [new groups](#where-a-new-group-starts) |
| 37  | `AckReplicated` | none | of the first cluster mode, which is gone (#719). Not used again |
| 38  | `OffsetForLeaderEpoch` | none | of the first cluster mode, which is gone (#873). Not used again |
| 39  | `SegmentFingerprints` | none | of the first cluster mode, which is gone (#612). Not used again |
| 40  | `MirrorPull` | none | of the first links between clusters, which are gone (#738). Not used again |
| 41  | `LeafPush` | none | of the first links between clusters, which are gone (#625). Not used again |
| 42  | `NotLeader` | server to client | another node of the cluster serves the clients: the answer to the first request of a connection to a node that does not lead, whatever the request is, with the address of the one that does (#735). The connection ends after it. See [CLIENT_SDKS.md](CLIENT_SDKS.md#errors-and-clusters) |
| 43  | `CommittedHwQuery` | none | of the first cluster mode, which is gone (#739). Not used again |
| 44  | `TxnPrepare` | client to server | durably buffer an invisible transactional half message (#640) |
| 45  | `TxnCommit` | client to server | make a prepared half message visible, exactly once (#640) |
| 46  | `TxnRollback` | client to server | discard a prepared half message (#640) |
| 47  | `TxnCheck` | server to client | broker back-check of an in-doubt half message (pass-driven push, like tag 22) (#640) |
| 48  | `TxnCheckResult` | client to server | the producer's commit/rollback resolution answer (#640) |
| 49  | `TxnListen` | client to server | bind a transaction-state listener group to this connection (#640) |
| 50  | `RaftAuth` | none | of the first cluster mode, which is gone (#1067). Not used again |
| 51  | `DataPlaneAuth` | none | of the first cluster mode, which is gone (#1067). Not used again |
| 52  | `PauseGroup` | client to server | consumer PAUSE/RESUME of a work-group's delivery (#771): suspends the group's Tier-W poll and Tier-S fetch for `pause_ms` ms (auto-resume at the deadline; `pause_ms = 0` resumes immediately) with the cursor, subscriptions, and in-flight leases intact and the lease clock STOPPED for the paused span; `admin`-scoped under auth; the explicit typed control the dropped draft `Flow.pause` field gestured at (#292) |
| 53  | `UnbindSubject` | client to server | take back a `BindSubject`: the pattern no longer belongs to the stream; needs the scope `admin` if the broker has a login. The body is a `BindSubjectBody`. The stream stays, with its messages and consumers. The answer is `Ok`, or an `Err` with `ERR_SUBJECT_NOT_BOUND` if the pattern was not bound to this stream |
| 54  | `RemoveNode` | client to server | take a node out of the cluster for good ([CLUSTER.md](CLUSTER.md#removing-a-broker)); if the broker has a login, only for a user with the scope `admin` and without a tenant. The body has a version (1), the length of what follows, and the number of the node as a `u64`. The answer is `Ok` when nobody needs the node any more, or an `Err` with `ERR_CANNOT_REMOVE_NODE`. It can take about 10 seconds |
| 55  | `DeliverSubject` | server to client | a message with the subject that it was published with, for a client that has asked for that ([below](#the-subject-of-a-message)): the subject, with its length as a `u16` in front, and then a `DeliverBody` (#1426) |

`from_u8` returns `None` for tag 0 and for tags 56 and above (unknown, still framed by the
envelope). The tag map is HASH-PINNED by the registry gate (the `frame-tags-sha256` sentinel
in [compat/versions.md](compat/versions.md)): a tag addition cannot land without re-pinning
the registry and updating this table in the same commit.

The dedup-hit response (#33) deliberately uses the NEW append-only tag 20 rather than mutating the
frozen `PubAck` (tag 14) body: a fresh produce answers `PubAck` (tag 14) and a dedup hit answers
`PubAckDuplicate` (tag 20), both carrying the 8-byte offset. The frozen `PubAck` body is therefore
untouched, and an old client that never sends the opt-in dedup block (below) never receives tag 20.

The backpressure controls (#68, #69, implemented in #336) add NO new wire tag: a CoDel / retry
load-shed rejects a NEW produce with the existing `Err` (tag 12) frame. It has the code
`ERR_OVERLOADED` ([below](#semantics-error-codes-the-conformance-taxonomy)) and a text that says why
(`shed under load`), while the byte-cap shed has the code `ERR_AT_CAPACITY`.
The structured, machine-actionable `retry_after_ms` (u32, sentinel `0xFFFFFFFF` = do-not-retry) /
`shed` (bool) fields the design specifies are owned by the frozen-protocol extension (#11) and are
NOT in the protocol yet; until then, a producer learns that it should wait, but not how long. So the
FrameType vocabulary above is unchanged (no renumber, no new tag). See
[BACKPRESSURE.md](BACKPRESSURE.md), "What this changes on the wire".

### How long a client can be silent

A client that is connected (`Connect`, `Info`) can take as long as it likes between two requests, for
example because it works on a message. It need not send `Ping` in the meantime. The broker only closes
the connection of a silent client in these cases:

| Why | When |
| --- | --- |
| The client has not connected yet, or has sent only a part of a request. | after 30 seconds without another byte |
| It does not read an answer that is larger than the buffers of the network. | after 30 seconds |
| Others have to wait for it: it shares messages by key with other consumers of its group, or it is the only consumer that a broadcast group can have. | after the visibility timeout (`--visibility-timeout-ms`), and at least 30 seconds |
| There are as many connections as `--max-connections` or the limit of its tenant allows, and another one was refused. Then a client makes room that is silent and holds no message, or only messages whose visibility timeout is over. | after 30 seconds |
| Its machine is gone, or cannot be reached any more. | after 2 minutes: the broker's system asks after 1 minute, and then every 15 seconds (TCP keepalive). If an answer was still on its way, the system tries to send that for longer: about 16 minutes on Linux, unless `net.ipv4.tcp_retries2` was changed |

The broker looks after a silent client every 30 seconds, so it can take that much longer.

This is so on Linux and macOS. On other systems, the broker closes every connection after 30 seconds
without a request, and so does a broker of version 0.1.0.

### ConnectBody / InfoBody (wire bodies of `Connect` / `Info`, #292)

Source: `message.rs`. The handshake bodies were EMPTY before #292; they now carry the per-consumer
credit negotiation in a VERSIONED, LENGTH-PREFIXED, FORWARD-COMPATIBLE body so future fields (for
example the #71/#11 `wire_protocol_version` + capability bitset) can be appended without re-breaking.
The empty-body case stays valid in BOTH directions (the backward-compat anchor): an old client sends an
empty `Connect`, and a new client tolerates an old server's empty `Info`.

Both bodies share the same outer framing:

| field        | type | width | notes |
|--------------|------|-------|-------|
| `body_version`| u8  | 1     | the handshake-body framing version (`HANDSHAKE_BODY_VERSION` = 1). An unknown version is a typed `BodyError::BadHandshakeVersion`, never a best-effort parse. Distinct from the (un-wired) `wire_protocol_version`, which #71/#11 will carry as a FIELD inside the block. |
| `field_len`  | u16  | 2     | the length of the version's KNOWN-field block that follows. The decoder takes exactly this many bytes (cap-before-alloc: bounds-checked against the actual body BEFORE any read, so a hostile length is a typed `Truncated`, never an over-allocation). |
| `block`      | bytes| `field_len` | the version's known fields (below). The v1 fields are read from the FRONT of the block; any bytes past the v1 fields, and any bytes after the whole block, are a FUTURE version's appended fields, TOLERATED and ignored (forward-compat). |

An EMPTY body (length 0) is the historical case and decodes to "no fields": for `Connect`, no credit
requested (the server uses its defaults); for `Info`, no advertisement (the client keeps its local
credit). It carries no version byte.

`ConnectBody` v1 block (the client's request; each value is meaningful only when its presence flag is
set, so an absent value means "use the server default", and there is no unbounded/`request(MAX)` value):

| field         | type | width | notes |
|---------------|------|-------|-------|
| `flags`       | u8   | 1     | see below |
| `requested_credit` | u32 LE | 4 | the per-consumer MESSAGE credit the client wants (meaningful iff bit 0); the server negotiates `min(request, server cap)` |
| `requested_credit_bytes` | u64 LE | 8 | the per-consumer BYTE budget the client wants (meaningful iff bit 1) |
| `default_ack_level` | u8 | 1 | ONLY if bit 3 is set. No broker looks at it: each message says its own level |
| `default_tier` | u8  | 1     | ONLY if bit 5 is set: how consumers read that do not say it: 0 = in a group, 1 = streaming |
| `flags2`      | u8   | 1     | ONLY if one of its bits is set, see below |

With most of these bits, the client says what it understands. The broker only sends it what it understands.

| bit | in `flags` | in `flags2` |
|-----|------------|-------------|
| 0 | `requested_credit` counts | It can decompress messages. Without this, the broker does it (#1066) |
| 1 | `requested_credit_bytes` counts | It knows consumers with a filter for subjects (#594) |
| 2 | It knows `GapMarker` (tag 21), and wants it in place of `Truncated` (#346) | It knows ephemeral groups (#771) |
| 3 | There is a `default_ack_level` (#494) | It wants the [subjects](#the-subject-of-a-message) of the messages |
| 4 | It knows streaming consumers (#543) | free |
| 5 | There is a `default_tier` (#543) | free |
| 6 | It knows `DeliverBatch` (tag 26, #541) | free |
| 7 | It knows named streams (#588) | free |

After the block, a client can log in: a byte `0xA7`, the kind of the login (1 = token, 2 = name and password, 3 = client
certificate), and the login itself with its length as u16 (#631). An older broker does not look at this.

`InfoBody` v1 block (the server's advertisement; the server has already clamped the client's request to
its cap, so the advertised `negotiated` value is the one the client adopts):

| field         | type | width | notes |
|---------------|------|-------|-------|
| `flags`       | u8   | 1     | see below |
| `credit.negotiated` | u32 LE | 4 | the per-consumer MESSAGE credit NEGOTIATED for this connection (`min(request, cap)`, or the default when the client requested nothing) |
| `credit.cap`  | u32 LE | 4 | the server's hard message-credit cap (informational; the negotiated value never exceeds it) |
| `credit_bytes.negotiated` | u64 LE | 8 | the per-consumer BYTE budget negotiated for this connection |
| `credit_bytes.cap` | u64 LE | 8 | the server's hard byte-budget cap (`0` = unlimited) |
| `default_ack_level` | u8 | 1 | ONLY if bit 3 is set, and no broker sets it |
| `default_tier` | u8  | 1     | ONLY if bit 5 is set: how consumers read that do not say it |
| `flags2`      | u8   | 1     | ONLY if one of its bits is set, see below |

| bit | in `flags` | in `flags2` |
|-----|------------|-------------|
| 0 | The two values of `credit` count | The client can use ephemeral groups (#771) |
| 1 | The two values of `credit_bytes` count | The broker knows consumers that only want new messages |
| 2 | The client gets `GapMarker` in place of `Truncated` (#346) | A streaming consumer can wait for new messages |
| 3 | There is a `default_ack_level` (#494) | The broker can send the [subjects](#the-subject-of-a-message) of the messages |
| 4 | The client can read as a streaming consumer (#543) | A message can name a stream and a subject |
| 5 | There is a `default_tier` (#543) | free |
| 6 | The client gets `DeliverBatch` (#541) | free |
| 7 | The client can use named streams (#588) | free |

Bits 2, 4, 6 and 7 of `flags`, and bit 0 of `flags2`, answer what the client has said: they are only set if both know it. The
others of `flags2` say what the broker knows, whatever the client has said. So a client can see that a broker is too old for
something, instead of getting something else than it asked for.

The negotiation: the effective per-consumer credit is `min(client request, server cap)`, or the server
default when the client requests nothing. A request can only ever TIGHTEN the server cap, never raise
it; no unbounded value is representable on the wire. The negotiated credit then GOVERNS the consumer
pull (the existing `consumer_credit` / `consumer_credit_bytes` flow control, see
[FLOW_CONTROL.md](FLOW_CONTROL.md)). The `Connect`/`Info` FrameType tags (1, 2) are UNCHANGED: only the
previously-empty BODY gained this additive, version-prefixed format, so the frozen tag freeze holds.

### ProduceConfirmBody (wire body of `ProduceConfirm`)

Source: `message.rs`. A producer that publishes with level 2 gets this after the `PubAck` with the same
`offset`, as soon as something has become of the message. What counts is what the consumers of the
default group do, the one without a name. Other groups do not matter.

| field    | type | width | notes |
|----------|------|-------|-------|
| `offset` | u64  | 8     | that of the `PubAck` |
| `status` | u8   | 1     | see below; a client must accept numbers that it does not know |

| status | meaning |
|--------|---------|
| 0 | A consumer has confirmed the message |
| 1 | Nothing has become of it for 5 minutes. A consumer can still get it |
| 2 | No consumer will confirm it: one has rejected it, it was delivered too often, it is too old, the group has a filter that does not match, or it was deleted, compacted or damaged. Also if more than 65,536 messages wait for a consumer; then this goes to the producer of the oldest one |

The broker only sends this while it answers the connection anyway, so a client that waits for it has
to send something from time to time, for example a `Ping`. A repeated message (`PubAckDuplicate`) has
none of its own, and after a restart of the broker there are none for the messages from before. A streaming
consumer confirms everything before the offset that it commits, also messages that compaction has
removed.

### PubBody (wire body of `Pub`)

Source: `message.rs`. Variable parts use explicit u16 length prefixes.

| field         | type   | width | notes |
|---------------|--------|-------|-------|
| `flags`       | u8     | 1     | producer record flags (the server derives storage flags like `HAS_KEY`); bit 7 (`PUB_FLAG_HAS_DEDUP`, `0b1000_0000`) is a WIRE-only signal that the opt-in dedup block follows, bit 6 (`PUB_FLAG_FIRE_AND_FORGET`, `0b0100_0000`) is a WIRE-only QoS-0 marker (#11), bit 5 (`PUB_FLAG_HAS_SEQ`, `0b0010_0000`) is a WIRE-only signal that the dedup block ends with a number, and bits 3 and 4 (`PUB_FLAG_ACK_LEVEL_MASK`) are the ack level; ALL of these bits (`PUB_WIRE_ONLY_FLAGS`) are masked OFF before the byte becomes a stored record flag |
| `timestamp_ms`| u64    | 8     | producer time, milliseconds; with 0, the message gets the time of the broker. A TTL and retention by age count from it |
| `key_len`     | u16    | 2     | length of the key |
| `key`         | bytes  | `key_len` | routing/ordering key (empty if none) |
| `hdr_len`     | u16    | 2     | length of the headers |
| `headers`     | bytes  | `hdr_len` | headers blob |
| `pid_len`     | u16    | 2     | ONLY if bit 7 set: length of the dedup `producer_id` |
| `producer_id` | bytes  | `pid_len` | ONLY if bit 7 set: the dedup identity (empty = anonymous, session-scoped) |
| `epoch`       | u64    | 8     | ONLY if bit 7 set: the producer's monotonic epoch (the fencing token) |
| `mid_len`     | u16    | 2     | ONLY if bit 7 set: length of the dedup `msg_id` |
| `msg_id`      | bytes  | `mid_len` | ONLY if bit 7 set: the idempotency key the broker deduplicates on (NEVER the body) |
| `seq`         | u64    | 8     | ONLY if bits 7 and 5 are set: the number of the message, for its producer and epoch |
| `payload`     | bytes  | rest  | the remainder of the body is the payload |

The OPT-IN dedup block (`producer_id`, `epoch`, `msg_id`) is the effectively-once mechanism (#33):
it is present on the wire ONLY when bit 7 of `flags` is set, so a dedup-DISABLED produce omits it and
the body is byte-for-byte the historical layout (additive, opt-in). Dedup keys on `msg_id` ONLY,
never the body. A `msg_id` already seen within the producer's bounded window (the dual count + time
bound, default ~100k ids OR ~2 min on the monotonic clock) is a benign dedup hit: the broker answers
`PubAckDuplicate` (tag 20) with the ORIGINAL offset and appends no second copy. A produce whose
`epoch` is below the broker's known high-water for `producer_id` is FENCED (answered an `Err`), so a
zombie session reusing an old `producer_id` cannot replay stale ids. This window is only in memory.
Each stream has windows of its own, whatever kind of stream it is. A block with neither a `msg_id` nor a `seq` is refused.

A producer can number its messages instead (`seq`, #638). Then `msg_id` does not count, and `producer_id` must not
be empty. The broker stores the message with the next number, and answers `PubAck`. A message with an earlier number
is a repetition: the broker stores nothing, and answers `PubAckDuplicate` with the offset of the LAST message of this
producer. Any other number is after a gap: it is refused with `ERR_OUT_OF_ORDER_SEQUENCE`, whose text ends with the
number that is next, or with the first one that a power failure
[can have taken](#producer-mark-on-disk-behind-the-headers-conditional). The first message of a producer, and of a
higher `epoch`, can have any number.

- The broker finds the numbers again after a restart and after a crash, because each message has its own with it in
  the log ([Producer mark](#producer-mark-on-disk-behind-the-headers-conditional)). A producer that has got no answer
  sends the same messages with the same numbers again, in the same order, and then each of them is in the log once. Only
  if the power has failed while the disk was writing, some of these can be there twice.
- Each stream has numbers of its own. A producer that publishes to several streams counts separately for each of them.
- The broker knows at most 4,096 producers for each stream (`--dedup-max-producers`). If there are more, it forgets the
  one that has been silent for the longest time, and takes any number from it. All open streams together have at most 4
  times as many. If this limit is reached, the stream with the most producers forgets some. So many new producers in one
  stream do not make the others forget theirs.
- If the log has lost the last messages of a producer (after a power loss with a relaxed durability level, or if they
  were damaged and given up), the broker expects their numbers again. A producer that does not have these messages
  any more goes on with a higher epoch.
- Nobody is told if a numbered fire-and-forget message is dropped, and then all later ones are after a gap. So do not
  combine the two.
- Streams with partitions or priority levels do not have the numbers in their logs yet, and neither do named streams with
  `--storage-mode shared-wal`. For them the broker only knows the numbers as long as it runs. After that it takes any
  number, so a message that is sent again then is stored a second time.
- If a tenant may publish to a stream of another tenant, its producers count as others than the ones of the owner, also if
  they have the same `producer_id`.
- What the broker only knows as long as it runs is for at most `--dedup-max-producers` producers with a `msg_id`, and for
  as many with numbers, in all streams together. If there are more, the tenant with the most of them loses some, or the
  stream with the most if there are no tenants.
- A `producer_id` that begins with a zero byte and `ironbus-` is refused. Only the broker itself uses such ids, for
  example for transactions.

A producer that has no messages for some numbers can leave them out. For example, a program that copies a stream takes the
offsets as numbers, and some of the messages there have been deleted. The next message has to say so: a `PubTo` can have
the number of the producer's message before this one (`after`, a u64 behind the byte for the priority level, which is
always there then). The broker stores the message if the stream has the one before it. If not, something is missing, and the
answer is `ERR_OUT_OF_ORDER_SEQUENCE` as above. If the broker knows nothing of the producer, the number that is next
is 0. `after` has to be lower than `seq`. Without a `seq`, the message is refused.

The OPT-IN fire-and-forget marker (bit 6, `PUB_FLAG_FIRE_AND_FORGET`) is the QoS-0 fast path (#11,
#402): a producer sets it and does NOT wait for a `PubAck`. The broker may DROP the produce under its
fire-and-forget token bucket WITHOUT acking (the QoS-0 producer accepts loss by contract, counted in
`ironbus_fire_and_forget_shed_total`), and when NOT shed appends it durably as usual but sends NO
`PubAck`. It carries no extra block, so it never changes the body layout; the default (bit clear) is
the unchanged at-least-once `PubAck` path. A client opts in with `Client::produce_fire_and_forget`; the
default `Client::produce` is unchanged. The `FrameType` tag vocabulary is UNCHANGED (only the additive
flag).

A PUB whose `flags` carry `RecordFlags::COMPRESSED` (bit 0, a REAL stored record flag, not a
wire-only bit) declares its payload is an already-compressed object: the fixed 9-byte descriptor
plus the codec stream (see [Compressed payload descriptor](#compressed-payload-descriptor-when-compressed-is-set)).
The broker passes such a payload through its write seam untouched (never double-wrapped, #430),
and since #438 it validates the descriptor SHAPE at produce time, a header-only parse with NO
decompression: the payload must be at least the 9-byte descriptor, the codec id must be one of
the REGISTERED ids (`none`/`lz4`/`zstd` per [compat/versions.md](compat/versions.md), regardless
of the broker's own build: a `zstd` record is a consumer capability), the claimed
`uncompressed_len` must be within the readers' per-unit decompressed cap
(`DEFAULT_MAX_DECOMPRESSED_BYTES`), a `none`-codec stream's length must equal the claim exactly,
and an `lz4`/`zstd` stream must be non-empty. The non-empty rule is NORMATIVE: a genuine encoder
never emits an empty stream (an lz4 block needs at least one token byte even for empty output,
and zstd compresses even the empty payload to a non-empty frame), so on one hand-craftable
degenerate input (codec `zstd`, claimed length 0, EMPTY stream, which a permissive zstd decoder
accepts as a 0-byte output) the gate is deliberately STRICTER than the read side; everywhere
else its rejection set is a subset of the readers'. A violation is rejected with an `Err` (tag 12)
carrying `malformed compressed descriptor: <detail>` and nothing is appended (no offset is
consumed); a fire-and-forget violation is dropped with NO frame (the QoS-0 no-frame contract).
`dict_id` and stream CONTENT are deliberately not judged at produce (a reader capability and
codec work, respectively), so only a reader notices a corrupt stream behind a well-shaped
descriptor. The Rust clients return such a message apart from the others (`Fetch::unreadable`), and a
streaming fetch that starts with one fails with `ClientError::Decompress`. The gate sits at the
WIRE boundary only: the engine's own
compressed writes and the DLQ redrive's direct re-injection do not pass through it. Rollout
coupling: because this produce gate rejects an UNREGISTERED codec id, registering a future codec
id requires brokers to learn the new id BEFORE producers emit it (upgrade brokers first, then
producers); a producer that emits the id against an older broker is rejected at produce.

There is NO topic field and NO trace-id header list. `key`, `headers`, `producer_id`, and `msg_id`
are each bounded by `u16::MAX`.

### AckBody (wire body of `Ack`, fixed 25 bytes)

| field        | type | width | notes |
|--------------|------|-------|-------|
| `op`         | enum u8 | 1  | 0 = Ack, 1 = Nack, 2 = Term, 3 = Progress (frozen `AckOp` tags) |
| `offset`     | u64  | 8     | the log offset of the message |
| `generation` | u64  | 8     | the lease generation (the fencing token) |
| `delay_ms`   | u64  | 8     | for a Nack: `u64::MAX` means "no explicit delay" (broker applies its backoff), any other value is an explicit delay (0 = immediate); zero for non-Nack ops |

Trailing bytes are rejected.

### DeliverBody (wire body of `Deliver`)

| field         | type  | width | notes |
|---------------|-------|-------|-------|
| `offset`      | u64   | 8     | the log offset of the delivered message |
| `generation`  | u64   | 8     | the lease generation to carry on the ack (the fencing token) |
| `flags`       | u8    | 1     | record flags as stored |
| `timestamp_ms`| u64   | 8     | producer time, milliseconds |
| `key_len`     | u16   | 2     | length of the key |
| `key`         | bytes | `key_len` | the key |
| `hdr_len`     | u16   | 2     | length of the headers |
| `headers`     | bytes | `hdr_len` | the headers |
| `payload`     | bytes | rest  | the remainder is the payload |

There is no `attempt`/delivery-count field on the wire DELIVER body.

### The subject of a message

Source: `message.rs` (`encode_deliver_subject_frame`, `CONNECT_FLAG2_WANTS_SUBJECTS`,
`INFO_FLAG2_SUBJECTS`), `session.rs` (`Session::send_message`, `Session::subject_for_client`).

If bit 3 of the second flags byte of its `Connect` is set, a client gets a message that was published
by subject in a `DeliverSubject`. The subject comes first, with its length as a `u16`, and then the
same as in a `Deliver`. A message without a subject still comes in a `Deliver`, and so does every
message for a client that has not asked. A broker that knows this says so in every `Info`, with bit 3
of the second flags byte.

- The records of a `DeliverBatch` come as they are stored, with their subjects. A client of version 0.1.0
  cannot read a record with one. So a client that has not asked gets no message with a subject in a
  `DeliverBatch`. A broker that has not said that it knows this can be an older one, which also sends
  them there to tenants, with names that only the broker uses. A client must ignore these.
- The subject has the name that the client itself would use. A connection of a tenant gets the subjects
  of the tenant without the tenant's name in front. For a message of another tenant, it gets the name
  with which it could subscribe to exactly this subject by one of its imports. Without such a name, the
  message comes in a `Deliver`. So messages with a subject never come in a `DeliverBatch` to a tenant.
- If a message does not fit into a frame together with its subject, it comes without the subject. That
  only happens to one that an older version has stored, or that has a longer subject for the tenant
  that reads it.
- With `--storage-mode shared-wal`, a named stream has no subjects.

A `PubTo` can name the stream and also give the message a subject. That comes behind `after`
([PubBody](#pubbody-wire-body-of-pub)), with its length as a `u16`, and has at most 4,096 bytes. `after` is always there
then, and `u64::MAX` means that there is no message before this one. The broker stores the message in that stream, and
does not look where the subject leads to. A broker that knows this says so in every `Info`, with bit 4 of the second
flags byte (`INFO_FLAG2_PUB_TO_SUBJECT`). An older one would store the message without its subject, so a client must not
send it there.

- It has to be a subject without wildcards, as in a `PubSubject` (`ERR_INVALID_SUBJECT`), and only ack level 1 is possible.
- The stream and the subject have to belong to the same tenant (`ERR_IMPORT_NOT_GRANTED`).

### AckStatus status byte (wire body of `AckStatus`)

A one-byte status. From the session: `0` = fenced (stale or not owned by this
connection), `1` = committed / requeued / extended (success), `2` = progress cap
reached. (Source: `session.rs`; the `frame.rs` doc comment states the same.)

An `Err` means that the broker could not do it, for example because there is no space for
the copy of a rejected message in the dead letters. The consumer still holds the message
then.

### DeadLetterBody (wire body of `DeadLetter`, fixed 9 bytes)

| field    | type | width | notes |
|----------|------|-------|-------|
| `offset` | u64  | 8     | the log offset of the dead-lettered message |
| `reason` | u8   | 1     | `DEAD_LETTER_MAX_DELIVER` = 0 (exceeded MaxDeliver); other values reserved |

Trailing bytes are rejected.

### TruncatedBody (wire body of `Truncated`, fixed 16 bytes)

| field               | type | width | notes |
|---------------------|------|-------|-------|
| `earliest_retained` | u64  | 8     | the offset where delivery resumes: the earliest retained one, or the first one behind messages that are damaged on the broker's disk (#1074) |
| `skipped`           | u64  | 8     | how many records the consumer skipped (`earliest_retained - old_cursor`) |

Trailing bytes are rejected.

### GapMarkerBody (wire body of `GapMarker`, tag 21, fixed 25 bytes)

The consumer-visible gap marker (#346, refs #59, #9): the broker tells a consumer that the half-open
offset span `[from, to)` is PERMANENTLY ABSENT (skipped) from the DELIVER stream, so a reader tracking
contiguity learns the offset jump is a bounded, REPORTED gap rather than message loss. Emitted just
BEFORE the next delivery across the gap, exactly once per gap, and ONLY to a consumer that negotiated
gap-marker support (the `Connect` capability bit below); such a consumer receives this INSTEAD of a
`Truncated` advisory (no double-signal).

| field           | type | width | notes |
|-----------------|------|-------|-------|
| `from`          | u64  | 8     | the first absent offset (inclusive): where the hole begins (the last delivered offset plus one) |
| `to`            | u64  | 8     | the first present offset after the hole (exclusive): delivery resumes here, and the next record (if any) carries this offset |
| `bytes_skipped` | u64  | 8     | the bytes that the skipped records take up on the broker's disk, for `reason` `4`; `0` when they are not known, as for every other reason (the span is then the record count `to - from`) |
| `reason`        | u8   | 1     | why the span is absent: `1` = `gap_reason::TRIMMED` (a retention / disk-full drop-oldest reap), `2` = `gap_reason::COMPACTED` (#337 key-compaction; EMITTED since #411 when a gap-marker-capable consumer reads across a mid-stream compacted hole), `3` = `gap_reason::FILTERED` (#594 per-subject filtered consumer; the offsets in `[from, to)` did not match the group's subject filter, or carried no stored subject; a per-filter absence, the offsets are still present for an unfiltered group), `4` = `gap_reason::DAMAGED` (#1074; the records are damaged on the broker's disk, so the messages are lost). An unknown future value is TOLERATED by a reader (decoded verbatim, never an error), so the reason field grows without a new frame |

Trailing bytes are rejected; the `reason` byte is NOT validated by the codec (an unknown reason is a
valid, tolerated marker). The frame is the OPT-IN, richer twin of `Truncated`: for a trim, `to ==
earliest_retained` and `from == earliest_retained - skipped`, so the same hole the legacy
`Truncated` (tag 18) names is carried with explicit `[from, to)` bounds and a reason. Key-compaction
(#337) emits MID-STREAM `[from, to)` holes with `reason = COMPACTED` through the SAME frame
(additively, no wire change): since #411, when a gap-marker-capable consumer reads across a compacted
hole the server sends one such `GapMarker` with `bytes_skipped == 0` (the span is the record count
`to - from`, a compaction hole is byte-untracked and is NOT a loss). A NON-capable consumer takes the
silent cursor-advance instead (no frame), so a compacted hole never reaches an old consumer and never
double-signals. Damaged messages are a loss, so a NON-capable consumer is told about them too, with a
`Truncated` that names the same span (#1074).

### SubBody (wire body of `Sub`)

The entire frame body is the work-group name bytes (no length prefix of its own). An
empty name selects the default group. The server validates the name's shape and the group
cap when the group is first used (#240); the codec only carries the bytes.

### CumulativeAckBody (wire body of `CumulativeAck`, tag 19)

The broadcast cumulative ack (ack-all-up-to-offset, #288): the safe broadcast half of the
`JetStream` `AckAll` verb. The leading 8-byte `up_to` is the EXCLUSIVE commit offset; the
remainder of the body is the work-group name (the same whole-tail-is-the-name shape as
`SubBody`).

| field   | type  | width | notes |
|---------|-------|-------|-------|
| `up_to` | u64   | 8     | the exclusive offset to commit the broadcast cursor up to (every offset strictly below it is acked), little-endian |
| `group` | bytes | rest  | the work-group name (empty selects the default group); the remainder of the body |

A body shorter than the 8-byte `up_to` is rejected (`BodyError::Truncated`); a body of
exactly 8 bytes is the default group (empty name). The server accepts the verb ONLY for a
group marked BROADCAST (a group-of-one that sees every record in order); a competing or
`key_shared` work-group is rejected with `EngineError::CumulativeAckOnWorkGroup`, and an
`up_to` past the durable head or below the earliest-retained offset is rejected with
`EngineError::CumulativeAckOutOfRange`. Both rejections answer a typed `Err` frame and leave
the cursor untouched; a successful (or idempotent re-ack) commit answers `Ok`. The commit is
idempotent and monotonic: an `up_to` at or below the current commit (within the window) is a
no-op success and the watermark never moves backwards.

The group-of-one invariant a broadcast group rests on is ENFORCED in code, not just
documented (#288): a broadcast group accepts AT MOST ONE active subscriber, so a cumulative
ack can only ever commit past that single consumer's OWN in-flight leases, never a peer's. A
SECOND concurrent `Sub` to a broadcast group answers a typed `Err` (`BroadcastGroupBusy`) and
does not join, and marking a group broadcast (`serve --broadcast-group`) is REFUSED with the
same error when the group already carries competing in-flight state (live in-flight leases, an
out-of-order acked-ahead set, or more than one active subscriber) that a later cumulative ack
could silently commit past. A consumer's slot frees on `Unsub`, a subscription switch, or
disconnect, so the next subscriber may take over. The single-consumer cumulative ack past the
consumer's own in-flight leases stays valid.

A broadcast group MUST be a NAMED group: the DEFAULT/empty group (`""`) can never be marked
broadcast (#288). `serve --broadcast-group ""` is REFUSED at startup with the typed
`EngineError::BroadcastGroupNotNamed`. The subscriber cap binds only a named group, but the
default group's consumers reach it on the implicit default subscription and never SUB a name,
so the cap could never bind them; an uncapped broadcast default group would let two pollers
hold competing in-flight leases that a cumulative ack (with an empty group name) commits past,
the same silent drop. So `--broadcast-group` marks a named group only.

### PauseGroupBody (wire body of `PauseGroup`, tag 52, #771)

The consumer PAUSE/RESUME control (V2-M1, the NATS-2.11 `PauseUntil` counterpart): an operator
suspends a work-group's delivery for a window, or resumes it early, as an EXPLICIT typed verb.
This is the capability the draft `Flow` `pause` field gestured at and #292 deliberately
dropped; the real `Flow` (tag 10) stays a bare u32 credit, and pause is GROUP state, not
connection flow control — it survives consumer reconnects (but, like the other in-memory group
modes `broadcast`/`key_shared`/`streaming`/`filter`, not a broker restart; re-apply after one).
Rides the same `body_version: u8` + `field_len: u16` outer framing as the explicit-stream-id
verbs (#588); trailing block bytes after `pause_ms` are tolerated (a future field appends
there).

| field       | type  | width | notes |
|-------------|-------|-------|-------|
| `body_version` | u8 | 1     | `1`; an unknown version is rejected (`BadHandshakeVersion`) |
| `field_len` | u16   | 2     | length of the v1 block below, little-endian |
| `stream_id` | bytes | u16-len + n | the addressed stream (empty = the default stream); capped at the stream-id wire limit BEFORE any read |
| `group`     | bytes | u16-len + n | the work-group to pause/resume; the default/empty group is REFUSED server-side (`ERR_INVALID_GROUP_NAME`) — pause is a per-NAMED-group control |
| `pause_ms`  | u64   | 8     | the pause window in milliseconds, little-endian; REQUIRED (a block that stops after `group` is `Truncated`, fail-closed); `0` = RESUME immediately |

Semantics: while paused, the group's Tier-W poll (`Flow`/`Fetch`) and Tier-S fetch
(`StreamFetch`, per-record or raw `DeliverBatch`) deliver NOTHING — the committed cursor, the
acked-ahead set, the subscriptions, and every in-flight lease are untouched, and acks / nacks /
`progress` on already-delivered messages still apply. The in-flight LEASE CLOCK IS STOPPED for
the paused span: no lease can be observed to expire mid-pause, and on resume every lease's
deadline (and its per-attempt hard-cap budget) shifts by exactly the paused span, so a message
with 10 s of visibility left before the pause has 10 s left after it (no pause-manufactured
redelivery, no pause-extended loss of the redelivery contract). The window AUTO-RESUMES at its
deadline with no further frame; a `pause_ms = 0` re-issue resumes early; a re-issue mid-pause
re-arms the deadline without restarting the stop-the-clock accounting. A paused group is never
idle-evicted (#277) mid-pause; once the window elapses the ordinary idle policy applies again.
In a stream with partitions or priority levels, the group is paused in all of them. If that is
not possible, because one of them has too many groups, it is paused in none.
A pause does not count as reading: where a group has no consumers and has never asked for messages,
retention does not keep any for it.
Replies: a body-less `Ok`, or a typed `Err` — `ERR_INVALID_GROUP_NAME` for the default/empty or
a malformed group, `ERR_UNKNOWN_STREAM` for a never-declared stream, `ERR_TOO_MANY_GROUPS` at
the group cap (the verb CREATES an absent group, so a pause may precede the group's first
consumer). Under auth the verb is `admin`-scoped (#631: it mutates consumer state); addressing
a NAMED stream additionally requires the negotiated streams capability (#588), while a
default-stream pause is not capability-gated (the tag itself is new; an old client never sends
it).

### Ephemeral consumer groups (#771, V2-M1)

Source: `message.rs` (`SUBTO_FLAG_EPHEMERAL`, `CONNECT_FLAG2_WANTS_EPHEMERAL_GROUPS`,
`INFO_FLAG2_EPHEMERAL_GROUPS`), `engine/members.rs` (who joins and leaves), `engine.rs` (the
checkpoint-writer gates, the reap). NO new frame tag and NO on-disk format change: the mode rides EXISTING bodies
as additive, capability-gated fields.

An EPHEMERAL consumer group is a work-group that leaves NO durable artifacts and is REAPED in
full the moment its last subscriber disconnects or unsubscribes — the NATS-ephemeral-consumer
counterpart for a throwaway/monitoring reader that should never pin broker state.

- **Wire.** The subscribe rides `SubTo` (tag 31): an appended `sub_flags: u8` whose bit 0
  (`SUBTO_FLAG_EPHEMERAL`) marks the subscription ephemeral. The flags byte always FOLLOWS the
  (possibly absent) `partition: u32` in the body's additive tail; the tail is disambiguated by
  LENGTH (`0` = neither, `1` = flags, `4` = partition, `>= 5` = partition then flags), so every
  historical body decodes bit-identically and a durable subscribe emits byte-for-byte the
  pre-#771 bytes. The EMPTY stream id addresses the default stream (the plain-`Sub` body cannot
  carry the flag, so the negotiated streams capability is required). A `SubSubject` can carry it,
  too, if the broker [says so](#where-a-new-group-starts).
  Capability-gated BOTH ways, mirroring the #594 filter gate: the server honors the flag only on
  a connection that advertised `CONNECT_FLAG2_WANTS_EPHEMERAL_GROUPS` (else a typed reject), and
  the server confirms support via a new appended `Info` `flags2` byte
  (`INFO_FLAG2_EPHEMERAL_GROUPS` — the historical `Info` flags byte is full), which a client MUST
  require before sending the flag: an OLD server tolerates the appended byte and would otherwise
  silently bind a DURABLE group. The default/empty group is refused
  (`ERR_INVALID_GROUP_NAME`), and so is an ephemeral group of a stream with partitions or priority
  levels (`ERR_UNSUPPORTED_SUBSCRIPTION`).
- **No durable artifacts.** Every checkpoint writer is suppressed for the group — the cursor
  (`cursor-<hex>.ckpt`) and attempt-count (`attempts-<hex>.ckpt`) files are never written on ANY
  cadence: the interval gate, the #547 redelivery-driven attempts trigger, the clean-disconnect
  flush, the shutdown `checkpoint_all_groups`, and the #565 stream-eviction flush. The group's
  whole lifecycle leaves the data directory's file set untouched. (Dead-lettering is unchanged:
  a DLQ capture is MESSAGE data, deliberately durable, not group state. One churn vector to know:
  the per-group DLQ exact-offset dedup set is in-memory per group incarnation, so an ephemeral
  group that repeatedly reaps and re-subscribes in one long-lived process can dead-letter the
  SAME poison once per incarnation — bounded per-incarnation, at-least-once-legal duplicates in
  the DLQ, never a lost capture.)
- **Reap on last departure.** The engine removes the in-memory group (cursor, leases, modes),
  releases its retention-floor entries (no ghost), frees its DLQ dedup slots, and —
  belt-and-suspenders — deletes any stray `cursor-<hex>.ckpt`/`attempts-<hex>.ckpt` under the
  name (none can exist via the suppressed writers; the delete covers state persisted by an
  older, flag-ignorant server before a crash — which a NEW subscribe also fail-closed refuses,
  `ERR_EPHEMERAL_GROUP_CONFLICT`). Reap and subscribe are serialized on the engine actor, so a
  reap can never race a re-subscribe into a half-state.
- **Never resurrected.** Recovery resumes groups from their durable checkpoints; an ephemeral
  group has none, so after a restart the name simply does not exist.
- **At-least-once WITHIN the subscription's lifetime only.** Leases, redelivery, `MaxDeliver`,
  and dead-lettering behave exactly as a durable group's while subscribed; a reap (or crash)
  discards the cursor, and a re-subscribe binds a FRESH group, which [starts](#where-a-new-group-starts)
  at the earliest retained offset, or with the new messages if its consumer asks for that.
- **Retention floor.** A CONNECTED ephemeral group pins the consumer-safe retention floor
  exactly like any live reader (retention must not reap unread records out from under a live
  consumer); a reaped one pins NOTHING — no live entry, no ghost, no checkpoint — so an
  ephemeral consumer can never wedge retention after it is gone. This is deliberately asymmetric
  with durable groups, whose checkpoints (and #432 ghosts) keep pinning while disconnected.
  A [silent](#how-long-a-client-can-be-silent) client is still connected.
  The pin also survives when the stream is closed to stay within `--max-open-streams` (#565): the
  group stays in memory until its last member leaves, because its checkpoint writes are suppressed
  and nothing on the disk could stand in.
- **Bounds and mode conflicts.** An ephemeral group counts against `max_groups` (per stream,
  like any group; the reap frees the slot immediately). A name can be ephemeral or durable,
  never both: an ephemeral subscribe onto a live durable group / a durable checkpoint / a ghost
  floor entry, and a durable subscribe onto a live ephemeral group, are BOTH fail-closed
  `ERR_EPHEMERAL_GROUP_CONFLICT`.
- **Storage modes.** Named + default streams, in per-stream-log AND shared-WAL (#597) modes (the
  writer gates and the reap resolve the same mode-aware filesystem the checkpoint writers use).
  Streams with partitions or priority levels cannot have ephemeral groups.

### Where a new group starts

Source: `message.rs` (`SUBTO_FLAG_ONLY_NEW`, `INFO_FLAG2_ONLY_NEW`),
`engine/members.rs` (`Engine::begin_at_end`).

A new group starts with the first message that the stream still has. A consumer can ask for the new
messages only, in a `SubTo` or `SubSubject`. Then the group starts at the end that the stream has
when the broker gets the request. This works for every kind of stream; if the stream has priority
levels, it applies to each of them.

- It only counts if nobody has used the group yet, in any priority level. Otherwise, the group goes on
  where it is. So a consumer can ask for it each time it starts, and misses nothing. But if the broker
  has removed the group because nobody has used it for a long time (`--group-expiry-ms`), it is a new
  one.
- The broker saves the start before it answers, unless the group is ephemeral or the broker keeps
  everything in memory. If that fails, it refuses the subscription, and nobody has used the group.
  This way, the group does not start at a later end after a crash.
- The group stays when its consumers leave, even if they have not read anything, and retention keeps
  its messages from the start on.
- The groups that `--broadcast-group` names are in use from the start of the broker, so it does not
  count for them.
- A broker that knows this says so in every `Info`, with bit 1 of the second flags byte. An older one
  ignores the wish, so a client must not send it there. The same bit says that the broker knows the
  flags of a `SubSubject`, also the one for an ephemeral group.

### Which message an offset means

Source: `message.rs` (`StreamInfoBody`, `StreamInfoResponseBody`), `engine/history.rs`
(`Engine::stream_history`), `crates/ironbus-storage/src/history.rs`.

The broker keeps the positions of the groups, and corrects them if a stream has lost messages at its
end, because others get their offsets then. A program that keeps offsets itself, for example because
it copies a stream to another place, has to notice this too. Otherwise it would take the new messages
for the ones that it already has.

So each stream has a history with a random id of 16 bytes. As long as the id stays the same, an offset
of the stream means the same message. A client asks for it with bit 0 of the flags byte that can follow
the name in a `StreamInfo`. An older broker ignores this, and answers without an id.

There is another id

- after a backup was restored, because the backup does not have the id,
- if the stream was removed and made again,
- if the end of the log was damaged when the broker started, and not just an unfinished write, or if a
  group had already got messages that are not there any more. This also goes for a stream that the
  broker has closed (`--max-open-streams`) and opens again,
- after each start for the default stream if the durability level is a relaxed one, and for all streams
  if everything is in memory,
- if the file with the id is damaged.

The id stays if messages are deleted, whoever does it, because their offsets are not given out again.
It also stays if another broker of a cluster goes on.

- A stream with partitions or priority levels has no id, because each of them counts its messages itself.
- With `--storage-mode shared-wal`, all named streams are in one log. If its end is lost, all of them get
  another id.
- The broker makes the id when a client asks for the first time. It is in the file `history.id` in the
  directory of the log: the 16 bytes, and their CRC-32C (u32, little-endian).
- The broker cannot notice if a disk has lost the last messages without a trace, unless the saved position
  of a group is after them. And it does not know if somebody has copied its files, or has gone back
  to a snapshot of the disk ([RECOVERY.md](RECOVERY.md#85-backup-and-restore-a-point-consistent-snapshot-607)).

---

## Config models

Source: `crates/ironbus-server/src/engine.rs` (`EngineConfig`),
`crates/ironbus-storage/src/log.rs` (`LogConfig`, `RetentionBounds`),
`crates/ironbus-core/src/lease.rs` (`LeaseConfig`),
`crates/ironbus-core/src/delivery.rs` (`DeliveryConfig`) (issue #14).

Configuration is the `EngineConfig` struct (and its nested configs), populated from a
layered `flag > env > FILE > default` precedence (`docs/CONFIG.md`). The TOML config FILE
is now IMPLEMENTED (#382): `serve --config <path>` whole-reads, parses (the pure-Rust `toml`
crate), and strictly validates the document, then slots it between env and default. It has the
bare key `profile` and the sections `[durability]`, `[storage]`, `[retention]`, `[backpressure]`,
`[delivery]`, `[network]` (with `[network.tls]`), `[auth]`, `[encryption]`, `[compression]`,
`[observability]`, and `[cluster]`. The shared literal grammar (durations `{ms,s,m,h,d}`, binary byte sizes
`{B,KiB,MiB,GiB,TiB}`, unit-required, decimal-SI rejected, overflow-checked), the
reject-unknown-key-with-a-did-you-mean rule, `--allow-unknown-config`, and the coupled-set
validators live in `ironbus-core::config`. SIGHUP reads the file again
([CONFIG.md](CONFIG.md#what-a-reload-does), #380).
SIGINT/SIGTERM remain the graceful stop (#195). No request can change the configuration.

### EngineConfig (runtime config struct)

| field                | type            | default | notes |
|----------------------|-----------------|---------|-------|
| `log`                | `LogConfig`     | -       | storage log config (segment and total-byte caps) |
| `lease`              | `LeaseConfig`   | -       | visibility timeout and hard cap |
| `delivery`           | `DeliveryConfig`| -       | max-deliver and backoff |
| `max_in_flight`      | u32             | -       | max-ack-pending window per group; `0` is rejected at open (`ZeroMaxInFlight`) |
| `consumer_credit`    | u32             | `DEFAULT_CONSUMER_CREDIT` = 2048 (the auto-tune CEILING) | per-connection in-flight credit; the message-count window auto-tunes from a 64 floor toward this ceiling, RAM-bounded by `consumer_credit_bytes`; `0` is floored to 1 at open, a value `<= 64` pins the historical fixed window |
| `checkpoint_interval`| u64             | -       | save the position of a group once it has confirmed this many messages since the last time, in whatever order; `0` treated as 1 |
| `max_retained_bytes` | u64             | 0 (unlimited) | consumer-safe size retention bound |
| `max_age_ms`         | u64             | 0 (off) | consumer-safe age retention bound, in milliseconds |
| `max_messages`       | u64             | 0 (off) | consumer-safe count retention bound |
| `disk_full_policy`   | `DiskFullPolicy`| `DropNew` | overflow policy of every stream, at its byte cap and on a full disk: `DropNew` (default shed) or `DropOldest` (force-reap oldest) |
| `max_groups`         | usize           | `DEFAULT_MAX_GROUPS` = 1024 | cap on live work-groups including the default `""`; `0` = unlimited |

### LeaseConfig

| field              | type | default | notes |
|--------------------|------|---------|-------|
| `visibility_nanos` | u64  | 30 s (`DEFAULT_VISIBILITY_MS` = 30000) | how long a delivery stays in-flight before redelivery |
| `hard_cap_nanos`   | u64  | 5 min (`DEFAULT_HARD_CAP_MS` = 300000) | the most a single attempt's lease may be extended, from the attempt start |

### DeliveryConfig

| field           | type      | default | notes |
|-----------------|-----------|---------|-------|
| `max_deliver`   | u32       | `DEFAULT_MAX_DELIVER` = 5 | attempts before a message is poison; `0` or `u32::MAX` (unlimited) rejected unless explicitly opted in |
| `backoff_nanos` | list[u64] | -       | escalating nack-backoff schedule; clamps to the last entry, empty = no delay |

---

## Runtime models

Source: `crates/ironbus-server/src/engine.rs`, `crates/ironbus-core/src/lease.rs`.
These are in-memory, not on-disk; they have no frozen byte layout.

### WorkGroup (in-memory)

Per work-group consumer state over the shared log: an independent committed `AckCursor`
plus its own in-flight `LeaseTable`. The lease generation space is per-group, so a
`LeaseToken` is only meaningful within the group it was delivered from. The default group
is `""` (durable, `cursor.ckpt`); named groups are durable to their own
`cursor-<hex>.ckpt`. A NAMED stream's per-group cursors are durable the same way, in the
stream's own subdir (`streams/<hex(stream)>/cursor-<hex(group)>.ckpt`, #681), so a
named-stream consumer resumes at its committed offset after a restart. The `LeaseTable`'s
per-message delivery-attempt counts are ALSO durable (#358): each group's in-flight
`{offset -> attempt}` map is checkpointed (default `attempts.ckpt`, named group
`attempts-<hex>.ckpt`) so `MaxDeliver` survives an unclean restart. On open the table
seeds its carried attempt counts so a redelivered message resumes at its true attempt number
instead of resetting to 1. A NAMED stream now carries this the same way — its per-group attempt
counts persist to `streams/<hex(stream)>/attempts-<hex(group)>.ckpt` and its poison messages
dead-letter to its own `streams/<hex(stream)>/dlq/` sink (#681 DLQ follow-up), bringing named
streams to full DLQ/`MaxDeliver` parity with the default stream. Partitions and priority levels
do the same, each in its own directory.

### LeaseToken (in-memory fencing token)

| field        | type   | notes |
|--------------|--------|-------|
| `offset`     | Offset | the leased message's log offset |
| `generation` | u64    | the generation this lease was granted under |

On restart the lease table starts empty, so anything merely in flight (delivered but
unacked) at a crash redelivers (at-least-once safe).

### Delivery (in-memory, the result of a poll)

| field        | type        | notes |
|--------------|-------------|-------|
| `offset`     | Offset      | the log offset of the message |
| `token`      | LeaseToken  | the token to ack with |
| `deliveries` | u32         | how many times this message has now been delivered (starts at 1) |
| `record`     | OwnedRecord | the message itself |

### Poll (in-memory poll outcome)

A tagged enum: `Message(Delivery)`, `Parked { offset, record }` (poison, dead-lettered),
`Truncated { earliest_retained, skipped }` (cursor fell below the oldest retained record),
`Damaged { from, to, bytes }` (the next messages are damaged on disk and the group was moved past them),
`Compacted` and `Filtered` (the group was moved past records that compaction removed, or that its filter
does not let through), `Passed` (the group was moved past expired records, and more records follow, so the
session polls again), or `Idle` (nothing deliverable now). `Truncated` and `Damaged` are engine-internal
and consumer capability-agnostic: the SESSION maps them to the wire `Truncated` frame (tag 18) for a legacy consumer,
or to the richer `GapMarker` frame (tag 21) for a consumer that negotiated gap-marker support (#346),
so the choice of wire frame is a session concern, not an engine one.

### Counters (in-memory operational metrics)

Monotonic per-process counters, reset to zero on restart, exposed via `/metrics`. They
are statistics, not durable state: `produced`, `produced_bytes`, `produce_rejected`,
`delivered`, `redelivered`, `dead_lettered`, `acks`, `segments_reaped`,
`segments_force_reaped`.

---

### Delayed delivery (#555): the visibility gate and its operator-facing consequences

Source: `crates/ironbus-core/src/delay.rs`, the four work-group delivery scans in
`crates/ironbus-server/src/engine.rs`.

A publish may carry a `DLY1` headers-prefix delay request (`magic(4) + delay_ms u64 LE`, the
per-message `TTL1` precedent — no record-format or frame change). The BROKER resolves it against
ITS OWN wall clock at append time into a stored absolute `DUE1` due-instant; until that instant the
record is INVISIBLE to queue (work-group) delivery, and every scan HOLDS at the first un-due record
without advancing the group cursor, so due records release strictly in LOG-SEQUENCE order
(FIFO-with-delays). Three consequences an operator MUST know:

- **Bounded head-of-line stall on a shared stream (by design, and bounded by `max_delay_ms`).**
  Because the scan holds at the earliest un-due record, one delayed record at a stream's head
  delays every record BEHIND it for EVERY consumer group on that stream — including other
  producers' records. Any principal with publish access to a stream therefore holds a per-stream
  delivery lever of up to `max_delay_ms` (default 3 days; the knob is the guard — tighten it per
  deployment, and isolate scheduling-heavy producers onto their own streams, where the stall is
  self-inflicted). An out-of-order-release due-index sidecar that removes the head-of-line property
  is the named follow-up.
- **Tier-S / streaming readers BYPASS the delay entirely.** A streaming (`stream_fetch`) or replay
  reader is a LOG reader: it sees a delayed record IMMEDIATELY, with its `DUE1` block intact in the
  delivered headers, exactly as it sees retention- and compaction-level views. Delayed delivery is
  a QUEUE semantic only. Do not put embargo-sensitive payloads behind a delay on a stream that also
  has streaming readers; the delay is a scheduling tool, not a confidentiality control.
- **Only the broker mints `DUE1`.** A wire produce must carry the `DLY1` RELATIVE request; a raw
  `DUE1` block in wire headers is rejected fail-closed (`ERR_INVALID_DELAY_HEADER`) because a
  producer-chosen absolute instant would bypass both the `max_delay_ms` bound and the broker-clock
  anchoring (self-scheduling `u64::MAX` would stall every group on the stream forever). Internal
  already-minted `DUE1` records (dead letters, copies of another cluster's messages)
  re-inject via verbatim `Log::append`-level copies below the resolution seam and are unaffected.

## Report models

Source: `crates/ironbus-storage/src/loss.rs` (issues #120, #8, #7, #16).

The implementation has ONE structured recovery/loss report: `LossReport`. The draft's
separate `RecoveryReport` and `SkipEvent` shapes are NOT implemented; `LossReport` plus
`LossEvent` is the actual artifact (it is the schema both the metrics endpoint and the
offline inspector read). It derives `serde::{Serialize, Deserialize}`; the concrete JSON
format (`serde_json`) is a dev-only dependency, so the static edge binary does not carry it.
There is NO frozen byte layout for the report (it is serde-serialized, not a fixed binary
frame), so only the field set and the frozen numeric reason codes are normative here.

This report is the versioned, externally-frozen `ironbus.loss-report.v1` schema; the
[loss-report.v1 schema doc](schemas/loss-report.v1.md) is its standalone normative reference
(the canonical JSON form, the golden tests that freeze it, and the versioning policy). The
tables below are the in-catalog summary.

### LossReport

| field            | type            | notes |
|------------------|-----------------|-------|
| `schema_version` | u16             | `SCHEMA_VERSION` = 1 |
| `events`         | list[LossEvent] | loss spans in the order recovery encountered them; empty = clean recovery |

Caps (constants, enforced at recovery): `PER_EVENT_BYTE_CAP` = 64 MiB; the global cap is
1% of durable bytes (`GLOBAL_LOSS_CAP_NUMERATOR` = 1 over `GLOBAL_LOSS_CAP_DENOMINATOR` = 100),
or the per-event cap if that is more. Events with the reason `TornTail` do not count.

### LossEvent

| field                  | type     | notes |
|------------------------|----------|-------|
| `segment_id`           | u64      | the segment the loss occurred in |
| `byte_offset_start`    | u64      | byte offset within the segment where the lost span begins |
| `byte_offset_end`      | u64      | byte offset within the segment where the lost span ends (exclusive) |
| `bytes_skipped`        | u64      | the span length (`end - start`, saturating) |
| `records_lost_estimate`| u64      | best-effort lower bound on records lost in this span |
| `reason_code`          | ReasonCode | why the span was dropped |

### ReasonCode (frozen numeric codes)

Pinned by `reason_codes_are_stable_and_distinct` in `loss.rs`. A new reason is appended
with a new number; existing numbers never change.

| code | variant                | metric label              |
|------|------------------------|---------------------------|
| 1    | `TornTail`             | `torn_tail`               |
| 2    | `CorruptRecordHeader`  | `corrupt_record_header`   |
| 3    | `CorruptRecordBody`    | `corrupt_record_body`     |
| 4    | `CorruptSegmentHeader` | `corrupt_segment_header`  |
| 5    | `SequenceGap`          | `sequence_gap`            |
| 6    | `ScrubberSuspect`      | `scrubber_suspect`        |

Code 6 (`ScrubberSuspect`) is reserved for the at-rest scrubber (#92): silent bit rot found on a
background integrity pass. It was APPENDED per #59 without bumping `schema_version` (the
append-only rule: a new reason gets a new number, name, and label; existing codes never change).
A torn tail (code 1) is a reported skip but NOT data loss, so it is excluded from the
data-loss-bytes total (`LossReport::data_loss_bytes()`, the `ironbus_recovery_data_loss_bytes`
gauge); every other reason, including `ScrubberSuspect`, counts as data loss. See the
[loss-report.v1 schema doc](schemas/loss-report.v1.md) for the SkipEvent reconciliation (the
shipped `LossEvent` IS the canonical per-skip SkipEvent) and the v1-stays decision.

---

## Semantics error codes (the conformance taxonomy)

Source: `crates/ironbus-server/src/codes.rs` (issue #35).

The engine names a small set of OBSERVABLE outcomes the behavioral contract pins: a verb the
engine refuses, or a non-error signal a consumer must react to. `ErrorCode` formalizes them as
STABLE, NORMATIVE string tokens. The spelling is FROZEN: the conformance vectors (below) and any
external client assert against exactly these strings. The mapping from the engine's typed outcomes
to a code is the single source of truth (`ErrorCode::of_engine_error` plus `EngineError::code`).

An `Err` frame carries the code in front of its message (#883), so that a client can act on it. Some
refusals have only a message, for example a malformed request, a failed login, a failed fetch and a
fatal storage error. The Rust clients have a name for each code in `ServerErrorCode`, the Go SDK in
`sdk/go/errors.go`.

| code                              | observable outcome | source |
|-----------------------------------|--------------------|--------|
| `OK`                              | a verb succeeded (ack committed, cumulative ack advanced or a no-op, fresh produce appended) | generic success |
| `DUPLICATE`                       | a benign dedup hit: the `msg_id` was in the window, so the ORIGINAL offset is returned with no second append, or a numbered message is there already, and the offset of the producer's last one is returned (`duplicate = true`, `rc = 0`, never an error) | `AppendOutcome::Duplicate` |
| `OFFSET_TRIMMED`                  | a read fell below the trim/retention horizon; the cursor reset up to `earliest_retained` and the skip is surfaced ONCE (as the wire `Truncated` frame, or, for a gap-marker consumer, the richer `GapMarker` frame with explicit `[from, to)` + reason, #346). A streaming consumer hears it each time it asks for them | `Poll::Truncated`, `StreamGap::Deleted` |
| `OFFSET_COMPACTED`                | a read crossed an INTERIOR key-compaction hole; the cursor advanced past the `[from, to)` run and the skip is surfaced ONCE as a `GapMarker(reason = COMPACTED)` to a gap-marker consumer (a non-capable consumer advances silently). NOT a loss: the latest-value-per-key view is intact, the cursor still reaches head, no `LossReport` (#337, #411) | `Poll::Compacted` |
| `OFFSET_DAMAGED`                  | the next messages are damaged on the broker's disk; the cursor advanced past them and the skip is surfaced ONCE (as a `GapMarker(reason = DAMAGED)`, or as a `Truncated` frame to a consumer without gap-marker support). A loss (#1074) | `Poll::Damaged`, `StreamGap::Damaged` |
| `ERR_CUMULATIVE_ACK_NOT_ALLOWED`  | a cumulative ack on a competing / `key_shared` / unknown / not-marked-broadcast group, or a streaming fetch or commit in a group that has no streaming consumers (#544) | `EngineError::CumulativeAckOnWorkGroup`, `EngineError::NotStreaming` |
| `ERR_ACK_NOT_OWNED`               | an ack/nack/term/progress on a lease this consumer does not own (never delivered, or a stale generation) | `AckResult::Fenced` / `NackResult::Fenced` (wire status `0`) |
| `ERR_CUMULATIVE_ACK_OUT_OF_RANGE` | a broadcast cumulative ack whose `up_to` is past the durable head or below earliest-retained, or a streaming commit whose `up_to` is past the durable head | `EngineError::CumulativeAckOutOfRange` |
| `ERR_OFFSET_OUT_OF_RANGE`         | a streaming fetch starts after the end of the stream, so its consumer would miss the messages before that without a word (#544). The offset is from another stream, or the stream has lost its last messages: with a relaxed durability level, a power loss can do that | `EngineError::OffsetAfterEnd` |
| `ERR_BROADCAST_GROUP_BUSY`        | a second subscriber, or an unsafe flip to broadcast on a group with competing in-flight state | `EngineError::BroadcastGroupBusy` |
| `ERR_BROADCAST_GROUP_NOT_NAMED`   | a flip to broadcast named the default/empty group, which can never be broadcast | `EngineError::BroadcastGroupNotNamed` |
| `ERR_TOO_MANY_GROUPS`             | the stream has as many groups as it may have (`--max-groups`), or the group is for a tenant that reads the stream of another one, and such tenants have half of them (#1163) | `EngineError::TooManyGroups`, `EngineError::TooManyGuestGroups` |
| `ERR_EPHEMERAL_GROUP_CONFLICT`    | an ephemeral/durable mode conflict on a work-group name (#771): an ephemeral subscribe named a group that is live as durable or carries durable state (a checkpoint on disk, or a ghost retention-floor entry), or a durable subscribe named a group that is live as ephemeral | `EngineError::EphemeralGroupConflict` |
| `ERR_INVALID_GROUP_NAME`          | a group name was empty, too long, or non-graphic ASCII | `EngineError::InvalidGroupName` |
| `ERR_TOO_MANY_STREAMS`            | a request needs a new stream, but the broker has as many as it may have (`max_streams`), or a new stream has more partitions than there is room for. Each partition or priority level counts as one | `EngineError::TooManyStreams` and `EngineError::TooManyPartitions` |
| `ERR_INVALID_STREAM_NAME`         | a stream name was empty, too long, or non-graphic ASCII, or the stream exists with another number of partitions or priority levels | `EngineError::InvalidStreamName` and `EngineError::StreamExists` |
| `ERR_UNKNOWN_STREAM`              | a consumer named a stream that does not exist | `EngineError::UnknownStream` |
| `ERR_UNSUPPORTED_SUBSCRIPTION`    | a consumer cannot subscribe to this stream like that: it named no partition of a stream that has some, one that does not exist, or one of a stream without partitions, or it wanted an ephemeral group or a filter where there are partitions or priority levels, or to stream (bit 1 of the flags of `SubTo`) there, in a group with a filter, or where the streams share a log. | `EngineError::UnsupportedSubscription` |
| `ERR_INVALID_SUBJECT`             | a subject or a pattern breaks the grammar | `EngineError::InvalidSubject` |
| `ERR_BIND_REJECTED`               | with this pattern, looking up a subject could take too long (the fork bound, #568); the bindings stay as they are | `EngineError::BindRejected` |
| `ERR_BINDING_TABLE_FULL`          | with this pattern, the table of all bindings would no longer fit in its file (#1106); the bindings stay as they are | `EngineError::BindingTableFull` |
| `ERR_NO_STREAM_FOR_SUBJECT`       | no stream is bound to the subject of a publish or subscription, or to any subject of a filter; nothing was stored, and the consumer has not joined | `EngineError::NoStreamForSubject` |
| `ERR_AMBIGUOUS_SUBJECT`           | several streams are bound to the subject of a publish or subscription, or to the subjects of a filter; nothing was stored, and the consumer has not joined | `EngineError::AmbiguousSubject` |
| `ERR_SUBJECT_NOT_BOUND`           | the pattern that a client wants to unbind is not bound to this stream | `EngineError::SubjectNotBound` |
| `ERR_PRODUCER_FENCED`             | a produce presented a STALE producer epoch (a zombie session) | `AppendOutcome::Fenced` |
| `ERR_OUT_OF_ORDER_SEQUENCE`       | a numbered produce skipped a number; nothing was stored, and the text says which number is next, or is the first one that can be lost | `AppendOutcome::OutOfOrder` |
| `ERR_AT_CAPACITY`                 | a produce was shed at the durable-log byte cap (drop-new), or the disk is full | at-capacity `EngineError::Storage` |
| `ERR_OVERLOADED`                  | the broker has too much to do at the moment, so it has refused a new message: messages wait too long (`--codel-target-ms`, #68), or too many bytes wait for the disk (`--wal-fsync-headroom-bytes`, #378). Nothing was stored. A producer should publish it again after a short time, and wait longer each time that this happens again | the session |
| `ERR_GENERATION_EXHAUSTED`        | the lease generation space is exhausted (unreachable in practice) | `EngineError::GenerationExhausted` |
| `ERR_MISSING_RECORD`              | an internal invariant broke (a deliverable offset had no record) | `EngineError::MissingRecord` |
| `ERR_ZERO_MAX_IN_FLIGHT`          | `max_in_flight` was zero, rejected at open | `EngineError::ZeroMaxInFlight` |
| `ERR_STORAGE`                     | a residual storage error (neither the byte-cap shed nor a full disk) | `EngineError::Storage` |
| `ERR_DELAY_TOO_LONG`              | a publish carried a `DLY1` delayed-delivery request over the broker's `max_delay_ms` (#555): rejected fail-closed, nothing appended, never silently clamped | `EngineError::DelayTooLong` |
| `ERR_INVALID_DELAY_HEADER`        | a publish carried a raw broker-only `DUE1` due-instant block in its wire headers (#555 injection hardening): only the broker mints `DUE1`; send a `DLY1` relative request | `EngineError::DueTimeInjected` |
| `ERR_TXN`                         | a transaction cannot be prepared, committed or rolled back: its id is unknown, too long, used already or in use for another message, it ended the other way, or too many are open | `EngineError::Txn` |
| `ERR_TXN_CHECK_UNAUTHORIZED`      | the answer to a check of a transaction came from a connection that does not listen for its group | `EngineError::TxnCheckUnauthorized` |
| `ERR_TENANT_MAX_CONNECTIONS`      | the tenant of the user has as many connections as it may have (#765); the broker closes this one | the login of the session |
| `ERR_TENANT_MAX_STREAMS`          | a request needs a new stream, but the tenant has as many as it may have (#765). At the login this is the default stream of the tenant, and the broker closes the connection | `EngineError::TooManyTenantStreams` |
| `ERR_TENANT_MAX_STORAGE_BYTES`    | the tenant may not store more bytes (#765); nothing was stored | `EngineError::TenantStorageFull` |
| `ERR_TENANT_MAX_BINDINGS`         | no more subjects may be bound to the streams of the tenant (#765); the bindings stay as they are | `EngineError::TooManyTenantBindings` |
| `ERR_TENANT_MAX_TRANSACTIONS`     | the tenant has as many open transactions as it may have (#765); it can prepare another one as soon as one of them has ended | `EngineError::TooManyTenantTransactions` |
| `ERR_IMPORT_NOT_GRANTED`          | the tenant imports a stream or subject that the other tenant does not export to it, or not for this use (#1163); or a message names a stream and a subject of different tenants | the session |
| `ERR_CANNOT_REMOVE_NODE`          | a node cannot be removed from the cluster, or not yet, or there is no cluster; the message says why | the session |

## Semantics conformance vectors (the executable spec)

Source: `crates/ironbus-server/tests/vectors/semantics.json` plus the harness
`crates/ironbus-server/tests/conformance_vectors.rs` (issue #35).

The vectors are a LANGUAGE-AGNOSTIC, checked-in data file of input-sequence to observable-output
cases that pin every observable behavior the parent #3 contract promises, so any IronBus
implementation or client can be checked against the same suite. They are the NORMATIVE executable
spec for the queue semantics; the prose contract above is the human-readable companion.

This is the BEHAVIORAL semantics suite, DISTINCT from the on-disk FORMAT corpus
(`ironbus-core/tests/conformance_corpus.rs`, #45): the corpus pins record/segment BYTES, these
vectors pin observable QUEUE BEHAVIOR.

Each vector is a `name`, a `category`, a `setup` (engine config), and an ordered list of `steps`.
Each step is one input operation (`produce`, `produce_dedup`, `poll`, `ack`, `nack`,
`cumulative_ack`, `set_broadcast`, `set_key_ordering`, `join_member`, `subscribe`,
`expect_committed`, ...) plus its EXPECTED observable output (an assigned offset, a delivery count,
a stable error/signal code from the table above, a committed cursor position, a dedup `duplicate`
flag, or a trim signal). The categories cover: ORDERING (monotonic offsets, no gaps; out-of-order
ack advances only the contiguous prefix); REDELIVERY (an expired lease redelivers, an acked message
does not, a nack requeues); DEDUP (a duplicate `msg_id` returns the original offset, an evicted id
is fresh, a stale epoch is fenced); ACK REJECTION (`ERR_CUMULATIVE_ACK_NOT_ALLOWED`,
`ERR_ACK_NOT_OWNED`, `ERR_CUMULATIVE_ACK_OUT_OF_RANGE` with the named codes); KEY ROUTING (per-key
head-of-line order, distinct keys do not block each other); BROADCAST (independent per-group
cursors, the cumulative-ack verb, the group-of-one cap); and TRIM (`OFFSET_TRIMMED` after retention
reaps).

The harness DRIVES THE REAL ENGINE: it loads each vector, runs the operation sequence against an
`Engine` over an `InMemoryFs`, and asserts the observed outputs match EXACTLY (a mismatch fails the
test, so the vectors gate the semantics). It is DETERMINISTIC: all time flows through an injected
logical clock (the clock seam, `ManualClock`); every poll carries an explicit monotonic `now`, so
lease expiry, dedup-window age-out, and trim are driven by ADVANCING LOGICAL TIME with NO real
sleeps, and the suite is reproducible bit-for-bit on a slow edge CI box. The harness has teeth: a
deliberately-wrong vector fails it, so it cannot silently degrade into a rubber stamp. An external
client harness can drive the same vector file over the wire to check a second implementation against
this one suite.

---

## What there is not

- **No version of the protocol, and no longest frame, that client and broker agree on** (#762). They tell
  each other what they can do with single flags in `Connect` and `Info`.
- **No flow control towards producers.** [FLOW_CONTROL.md](FLOW_CONTROL.md), part 2, is a design for it.
- **No request that changes the settings of the broker.** It reads its file again with SIGHUP
  ([CONFIG.md](CONFIG.md#what-a-reload-does)).
- **No history of what consumers have done.** The broker saves what a group has confirmed, and how often
  it has got a message, but not the single steps.
- **No other files next to a log** than those above. [WAL.md](WAL.md#what-there-is-not) says what one could
  look for there.
