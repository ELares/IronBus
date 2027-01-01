#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Seed the committed, content-addressed fuzz REGRESSION corpus (#385, residual of #121).
#
# Why a tracked regression corpus exists:
#   fuzz/.gitignore ignores the volatile working `corpus/` and crash `artifacts/` that
#   cargo-fuzz writes, so without this directory a crash found once would never be carried
#   forward. `corpus-regression/<target>/<sha256>` is a SMALL, committed, content-addressed
#   set of permanent seeds: the frozen #45 conformance vectors plus a handful of crafted
#   hostile inputs, one file per target. The per-PR smoke (ci.yml) and the nightly soak both
#   feed it as seeds, and the deterministic replay test
#   (crates/ironbus-server/tests/fuzz_regression_replay.rs) drives every file through the same
#   decoders the fuzz targets call and asserts no panic. A nightly-found crasher is minimized
#   (cargo fuzz tmin) and PROMOTED here by dropping its file under the right target dir; its
#   content-addressed name makes promotion idempotent (re-adding the same bytes is a no-op).
#
# Mechanism (deterministic, host-independent, no network):
#   - Each input is written to `corpus-regression/<target>/<sha256-of-bytes>`. The filename
#     is the SHA-256 of the file's own bytes, the libFuzzer corpus convention, so identical
#     inputs collapse to one file and the set is reproducible byte-for-byte on any host.
#   - `--check` re-derives the set into a temp dir and diffs it against what is committed,
#     exiting non-zero on drift (used by CI). Files that only the committed set has are inputs
#     that a fuzzer has found; the regression replay test checks their names. Default rewrites
#     the committed tree in place, and keeps these files.
#
# Usage:
#   sh fuzz/seed-regression-corpus.sh           # (re)write the committed corpus
#   sh fuzz/seed-regression-corpus.sh --check    # assert the committed corpus is up to date
set -eu

# Resolve the repo-relative paths from this script's own location, so it runs from anywhere.
# A clear CDPATH keeps `cd` from echoing or jumping to a CDPATH entry.
unset CDPATH
here=$(cd -- "$(dirname -- "$0")" && pwd)
fuzz_dir=$here
repo_root=$(cd -- "$fuzz_dir/.." && pwd)
conformance=$repo_root/crates/ironbus-core/tests/corpus

mode="write"
if [ "${1:-}" = "--check" ]; then
  mode="check"
elif [ "$#" -gt 0 ]; then
  echo "usage: $0 [--check]" >&2
  exit 2
fi

# Portable SHA-256 of a file -> bare lowercase hex digest (sha256sum on Linux/CI,
# `shasum -a 256` on macOS). One of the two is always present on the supported hosts.
sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

# A scratch file used to stage each input's bytes before its content hash is known. Binary
# inputs contain NUL bytes, which a shell variable cannot hold, so the bytes NEVER pass
# through a variable: they go stdin -> staging file -> content-addressed destination. In
# check mode a scratch output tree is also created; one trap removes both.
stage=$(mktemp)
if [ "$mode" = check ]; then
  out_root=$(mktemp -d)
  trap 'rm -rf "$stage" "$out_root"' EXIT INT TERM
else
  # The committed tree (write mode).
  out_root=$fuzz_dir/corpus-regression
  trap 'rm -f "$stage"' EXIT INT TERM
fi

# Place one input (read from stdin) into a target's corpus dir under its content hash. The
# bytes are staged to a file first so NUL-containing binary inputs survive intact, then the
# file is renamed to its SHA-256 (the libFuzzer corpus convention; identical inputs collapse).
place() {
  target=$1
  dir=$out_root/$target
  mkdir -p "$dir"
  cat >"$stage"
  digest=$(sha256_file "$stage")
  cp "$stage" "$dir/$digest"
}

# Copy a frozen #45 conformance fixture verbatim into a target's corpus dir under its hash.
seed_from_fixture() {
  target=$1
  fixture=$2
  src=$conformance/$fixture
  if [ ! -f "$src" ]; then
    echo "missing conformance fixture: $src" >&2
    exit 1
  fi
  place "$target" <"$src"
}

# --- record_codec: the frozen v1 record frames are exactly the decoder's valid space; the
#     version-reject fixture is the hostile space the fail-closed decoder must reject.
for fx in \
  record_minimal record_key_only record_key_headers_payload \
  record_compressed record_compressed_over_threshold record_newer_version_reject; do
  seed_from_fixture record_codec "$fx.bin"
done

# --- segment_scan: the full segment fixtures, including every torn/corrupt/zero-window case.
for fx in \
  segment_header segment_sealed_with_footer segment_active_no_footer \
  segment_torn_tail_mid_body segment_torn_tail_mid_trailer \
  segment_mid_log_bit_flip segment_zero_window_tail; do
  seed_from_fixture segment_scan "$fx.bin"
done

# --- Crafted hostile seeds for the decoders that have no conformance fixture. Each MUST be
#     handled by its decoder as a typed error, never a panic or an out-of-bounds read; they
#     are the "teeth" of the per-PR replay. printf octal escapes keep the bytes exact.

# frame_decode: `[ len:u32 LE ][ type:u8 ][ body ]`. A length that claims far more than is
# present must report "incomplete", and an oversize length must be rejected pre-allocation.
printf '\377\377\377\377\004' | place frame_decode                 # len=0xffffffff, lone type byte
printf '\000\000\000\000' | place frame_decode                     # len=0, no type byte
printf '\001\000\000\000\004' | place frame_decode                 # len=1, type only, empty body
printf '\005\000\000\000\004\000\000\000' | place frame_decode     # len=5 but only 3 body bytes
printf '' | place frame_decode                                      # empty input

# pub/ack/deliver/dead_letter bodies: each begins with little-endian length fields. A length
# that overruns the buffer, and an empty body, are the canonical hostile shapes.
printf '\377\377\377\377' | place pub_body                          # claimed key_len = 0xffffffff
printf '' | place pub_body
printf '\010\000\000\000\000\000\000\000' | place ack_body          # one offset claim, no payload
printf '' | place ack_body
printf '\377\377\377\377\000\000\000\000' | place deliver_body      # overlong leading length
printf '' | place deliver_body
printf '\003\000a.b' | place deliver_body                           # a subject, and nothing after it
printf '\003\000a.b\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\0001' | place deliver_body  # a message with the subject a.b
printf '\377\377\377\377' | place dead_letter_body                  # overlong leading length
printf '' | place dead_letter_body

# connect/info handshake bodies (#292): `[ version:u8 ][ field_len:u16 LE ][ block ][ trailing ]`.
# An EMPTY body is the historical old-peer no-fields case (valid); an unknown version, and a declared
# field_len that overruns the body, are the canonical hostile shapes a typed error must catch.
printf '' | place connect_body                                      # empty = old-client no request
printf '\011\000\000' | place connect_body                          # version 9 (unknown), zero block
printf '\001\377\377' | place connect_body                          # version 1, field_len=0xffff, no block
printf '' | place info_body                                         # empty = old-server no advert
printf '\011\000\000' | place info_body                             # version 9 (unknown), zero block
printf '\001\377\377' | place info_body                             # version 1, field_len=0xffff, no block

# gap_marker body (#346): a fixed 25-byte layout `[ from:u64 ][ to:u64 ][ bytes_skipped:u64 ][ reason:u8 ]`.
# An empty body and a short/overlong body must each be a typed error, never a panic. A full 25-byte
# marker is the valid shape (`from=0, to=0, bytes_skipped=0, reason=1` = TRIMMED).
printf '' | place gap_marker_body                                   # empty = too short for from
printf '\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\001' | place gap_marker_body  # 25 bytes, reason=TRIMMED
printf '\377\377\377\377\377\377\377\377' | place gap_marker_body   # 8 bytes: short (truncated)

# deliver_batch body (#541, #850): `[ version:u8 ][ field_len:u16 LE ][ block ][ record bytes ]`, the
# client-side raw-framed batch decoder. Hostile shapes (empty, unknown version, an over-declared
# field_len that overruns the body) must each be a typed BodyError, never a panic / over-read; a
# short block defaults the missing fields (still Ok, empty record run). The VALID seed is a real
# 2-record batch (first_offset=100, gen=0, record_count=2) carrying two on-disk record frames — the
# body an `encode_deliver_batch` produces — so the fuzzer reaches the on-disk `codec::decode` loop
# with a well-formed run to mutate from. (Regenerate with the gen helper if the layout changes.)
printf '' | place deliver_batch_body                                # empty = not a valid DeliverBatch
printf '\011\000\000' | place deliver_batch_body                    # version 9 (unknown) -> BadHandshakeVersion
printf '\001\377\377' | place deliver_batch_body                    # version 1, field_len=0xffff overruns body
printf '\001\000\000' | place deliver_batch_body                    # version 1, empty block -> defaulted header, no records
printf '\001\024\000\144\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\002\000\000\000\102\111\001\002\000\000\000\000\000\000\000\000\350\003\000\000\000\000\000\000\002\000\000\000\000\000\000\000\014\000\000\000\335\372\273\377\153\060\160\141\171\154\157\141\144\055\172\145\162\157\146\146\374\172\072\000\000\000\102\111\001\000\001\000\000\000\000\000\000\000\351\003\000\000\000\000\000\000\000\000\000\000\002\000\000\000\013\000\000\000\013\214\055\151\150\061\160\141\171\154\157\141\144\055\157\156\145\023\101\205\125\071\000\000\000' | place deliver_batch_body  # valid 2-record batch

# cursor_snapshot: a torn/hostile durable checkpoint payload must never crash recovery.
printf '' | place cursor_snapshot                                   # empty snapshot
printf '\001' | place cursor_snapshot                               # one stray byte
printf '\377\377\377\377\377\377\377\377' | place cursor_snapshot   # all-ones header bytes

# seq_snapshot (#834): a torn/hostile producer-sequence high-water checkpoint must never crash
# recovery. Layout `[ version:u8 ][ count:u32 LE ][ entry* ][ crc32c:u32 LE ]`, each entry
# `[ plen:u16 LE ][ pid ][ epoch:u64 ][ last_seq:u64 ][ last_offset:u64 ]`. The overlong-plen seed
# aims the fuzzer at the `pos + plen + 24` slicing math (the BadLength path), the stub seed at the
# `pos + 2` length-prefix guard.
printf '' | place seq_snapshot                                      # empty snapshot
printf '\001' | place seq_snapshot                                  # one stray byte (< min len)
printf '\377\377\377\377\377\377\377\377' | place seq_snapshot      # all-ones header bytes
printf '\001\001\000\000\000\377\377\000\000\000\000\000' | place seq_snapshot  # v1, count=1, plen=0xffff overruns
printf '\001\000\000\000\000\000\000\000\000' | place seq_snapshot  # v1, count=0, lone stub byte before crc
# Version 2 has no checksum of its own: `[ version:u8 ][ covered:u64 LE ][ count:u32 LE ][ entry* ]`, each entry
# `[ plen:u32 LE ][ pid ][ epoch:u64 ][ has_last:u8 ][ last_seq:u64 ][ last_offset:u64 ]`.
printf '\002\005\000\000\000\000\000\000\000\001\000\000\000\001\000\000\000p\001\000\000\000\000\000\000\000\001\004\000\000\000\000\000\000\000\004\000\000\000\000\000\000\000' | place seq_snapshot  # v2, one producer
printf '\002\000\000\000\000\000\000\000\000\377\377\377\377' | place seq_snapshot  # v2, 2^32 - 1 producers, none there
printf '\002\000\000\000\000\000\000\000\000\001\000\000\000\377\377\377\377p' | place seq_snapshot  # v2, plen=2^32 - 1 overruns
# The mark behind the headers of a numbered message is read from its end:
# `[ pid ][ xxh3:u64 LE, only with kind 2 ][ body_crc:u32 LE ][ epoch:u64 LE ][ seq:u64 LE ][ plen:u32 LE ][ kind:u8 ]`.
printf 'hdpCRC.\001\000\000\000\000\000\000\000\004\000\000\000\000\000\000\000\001\000\000\000\001' | place seq_snapshot  # a mark behind headers
printf 'hdpXXH3-64.CRC.\001\000\000\000\000\000\000\000\004\000\000\000\000\000\000\000\001\000\000\000\002' | place seq_snapshot  # the longer kind
printf 'pCRC.\001\000\000\000\000\000\000\000\004\000\000\000\000\000\000\000\377\377\377\377\001' | place seq_snapshot  # a mark, plen=2^32 - 1 overruns

# segment_scan_compacted (#847): the target PREPENDS a valid v2 COMPACTED header, then treats the
# input as `[ 12-byte control ][ trailing survivor-body + footer + meta ]`, where the control drives
# the arbitrary `scan_compacted_range` args (start_byte/read_end u32 LE, max/max_bytes u16 LE). The
# short seeds (empty, all-ones control, control + stub) leave the trailing region SHORTER than the
# 32-byte footer + 44-byte meta block, so they land squarely in the length-guard / underflow
# arithmetic (`block_start - footer_len`, `footer_start.saturating_sub(header_end)`) that must
# short-circuit to Ok(None) rather than panic.
printf '' | place segment_scan_compacted                                             # empty: header-only file
printf '\377\377\377\377\377\377\377\377\377\377\377\377' | place segment_scan_compacted  # all-ones control, no body
printf '\000\000\000\000\000\000\000\000\000\000\000\000' | place segment_scan_compacted  # zero control, no body
printf '\000\000\000\000\100\000\000\000\010\000\001\000\001\002\003\004\005' | place segment_scan_compacted  # control + 5 garbage body bytes

# crafted_log: each byte decides something about the files of a log, and 0 is what a log would write.
printf '' | place crafted_log  # a finished file without messages
printf '\000\000\000\002\000\000\000\000\000\003\000\000\001\005\000\000\000\001\005\000\000\000\001\005\000\000\000\000\000\000\000\000\000\001\000\000\000\003\001\000\000\001\005\000\000\000\000\001\005\000\002\000\000\001\005\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\000\002\000\000\001\005\000\000\000\001\005\000\000\000\000\000\000\000\000\002\000\000\005' | place crafted_log  # three files, the second one is compacted; two new messages, and another compaction
printf '\001\001\000\001\000\000\000\000\000\004\000\000\001\005\000\000\000\001\005\000\000\000\001\005\007\055\000\000\000\001\005\000\000\000\000\000\000\000\000\000\000\000\000\000\003\000\000\001\005\000\000\000\001\005\000\000\000\001\005\000\007\000\000\000\004' | place crafted_log  # a damaged message, and the last file has no end; the log is cut off

# Bodies that begin with `[ version:u8 ][ field_len:u16 LE ][ block ]`. Most of the blocks begin with a name,
# `[ len:u16 LE ][ bytes ]`.
for target in pub_to_body sub_to_body txn_prepare_body pub_subject_body sub_subject_body bind_subject_body other_bodies; do
  printf '' | place "$target"
  printf '\011\000\000' | place "$target"           # version 9 (unknown)
  printf '\001\377\377' | place "$target"           # the block has 65,535 bytes, and none is there
  printf '\001\003\000\377\377s' | place "$target"  # the name in the block has 65,535 bytes
done
printf '\001\021\000\001\000s\002\004\000\000\000\000\000\000\000\003\000a.b\000\005\000\000\000\000\000\000\000\001\000k\001\000hp' | place pub_to_body  # to level 2 of a stream, after number 4, with a subject
printf '\001\003\000\001\000s\000\005\000\000\000\000\000\000\000\377\377k' | place pub_to_body  # the key of the message has 65,535 bytes
printf '\001\013\000\001\000s\001\000g\003\000\000\000\007' | place sub_to_body  # to partition 3, with all flags
printf '\001\006\000\001\000t\001\000s\000\005\000\000\000\000\000\000\000\001\000k\001\000hp' | place txn_prepare_body  # a message for a stream
printf '\001\005\000\003\000a.b\000\005\000\000\000\000\000\000\000\001\000k\001\000hp' | place pub_subject_body  # a message
printf '\001\012\000\003\000a.>\001\000g\001\005' | place sub_subject_body  # a filter, with all flags
printf '\001\010\000\001\000s\003\000a.*' | place bind_subject_body  # a pattern

# other_bodies: valid ones for each decoder there.
printf 'g' | place other_bodies  # Sub
printf '\005\000\000\000\000\000\000\000g' | place other_bodies  # CumulativeAck, StreamCommit
printf '\001\025\000\001\005\000\000\000\006\000\000\000\000\000\000\000\007\000\000\000\000\000\000\000' | place other_bodies  # Fetch
printf '\001\055\000\005\000\000\000\000\000\000\000\006\000\000\000\007\000\000\000\000\000\000\000\010\000\000\000\000\000\000\000\011\000\000\000\000\000\000\000\001\012\000\000\000\000\000\000\000' | place other_bodies  # StreamFetch
printf '\001\010\000\001\000s\004\000\000\000\001' | place other_bodies  # StreamDeclare
printf '\001\004\000\001\000s\001' | place other_bodies  # StreamInfo, TxnCheckResult
printf '\001\046\000\001\005\000\000\000\000\000\000\000\004\000\000\000\000\000\000\000\003\000\000\000\001ironbus-history-' | place other_bodies  # the answer to StreamInfo
printf '\001\003\000\001\000t' | place other_bodies  # TxnCommit, TxnRollback, TxnListen
printf '\001\016\000\001\000s\001\000g\005\000\000\000\000\000\000\000' | place other_bodies  # PauseGroup
printf '\001\010\000\003\000\000\000\000\000\000\000' | place other_bodies  # RemoveNode
printf '\000\013ERR_STORAGEno' | place other_bodies  # Err with a code
printf '\000\377ERR_STORAGE' | place other_bodies  # its code has 255 bytes
printf '\005\000\000\000\000\000\000\000' | place other_bodies  # PubAck
printf '\005\000\000\000\000\000\000\000\006\000\000\000\000\000\000\000' | place other_bodies  # Truncated
printf '\005\000\000\000\000\000\000\000\000' | place other_bodies  # ProduceConfirm
printf '\001\003\000a.b' | place other_bodies  # NotLeader
printf '\005\000\000\000\006\000\000\000\000\000\000\000' | place other_bodies  # FlowEnd

# connect_auth_section: the login follows the block of a `Connect` body, `[ 0xa7 ][ mechanism:u8 ][ len:u16 LE ][ bytes ]`.
# These bytes come from anybody who can connect.
printf '' | place connect_auth_section
printf '\001\000\000' | place connect_auth_section                         # no login
printf '\001\000\000\247' | place connect_auth_section                     # nothing after the mark
printf '\001\000\000\247\377\001\000t' | place connect_auth_section        # mechanism 255 (unknown)
printf '\001\000\000\247\001\377\377t' | place connect_auth_section        # a token of 65,535 bytes
printf '\001\015\000\001\005\000\000\000\000\000\000\000\000\000\000\000\247\001\005\000token' | place connect_auth_section  # a valid one

# password_material: `[ len:u16 LE ][ name ][ len:u16 LE ][ password ]`, from anybody who can connect.
printf '' | place password_material
printf '\003\000op' | place password_material                              # the name is cut off
printf '\003\000ops\377\377secret' | place password_material               # a password of 65,535 bytes
printf '\003\000ops\006\000secretly' | place password_material             # more after the password
printf '\003\000ops\006\000secret' | place password_material               # a valid one

# compressed_unit: `[ codec:u8 ][ dict_id:u32 LE ][ uncompressed_len:u32 LE ][ compressed ]`.
printf '' | place compressed_unit
printf '\001\000\000\000\000\377\377\377\377' | place compressed_unit      # says that it gets 4 GiB
printf '\377\000\000\000\000\001\000\000\000a' | place compressed_unit     # codec 255 (unknown)
printf '\001\007\000\000\000\001\000\000\000a' | place compressed_unit     # needs dictionary 7
printf '\001\000\000\000\000\010\000\000\000\004\001\000' | place compressed_unit  # copies from before its beginning
printf '\001\000\000\000\000\054\001\000\000\037a\001\000\377\023' | place compressed_unit  # cut off
printf '\001\000\000\000\000\054\001\000\000\037a\001\000\377\023\140aaaaaa' | place compressed_unit  # 300 times the letter a

# Final report / drift check.
if [ "$mode" = check ]; then
  committed=$fuzz_dir/corpus-regression
  if [ ! -d "$committed" ]; then
    echo "committed corpus-regression/ is missing; run: sh fuzz/seed-regression-corpus.sh" >&2
    exit 1
  fi
  if diff -r "$committed" "$out_root" | grep -vF "Only in $committed/" >&2; then
    echo "::error::the committed fuzz regression corpus is stale" >&2
    echo "re-run: sh fuzz/seed-regression-corpus.sh   (then commit the result)" >&2
    exit 1
  fi
  echo "ok: committed fuzz regression corpus is up to date"
else
  total=$(find "$out_root" -type f | wc -l | tr -d ' ')
  echo "ok: wrote $total regression-corpus seeds under $out_root"
fi
