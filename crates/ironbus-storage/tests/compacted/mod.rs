// SPDX-License-Identifier: MIT OR Apache-2.0
//! Writes compacted segments where a test wants them, without the code that is tested.

use ironbus_core::codec::RecordView;
use ironbus_core::format::SEGMENT_FLAG_COMPACTED;
use ironbus_core::segment::{CompactionMeta, SegmentFooter, SegmentHeader};
use ironbus_storage::fs::{Filesystem, InMemoryFs};
use ironbus_storage::naming::segment_file_name;
use ironbus_storage::segment::{OwnedRecord, SegmentReader, SegmentWriter};

/// Puts what a compaction leaves of the segments `sources` into the new segment `id`. Deletions before `deletions_before_ms`
/// go, too. The old segments are still there after this, as if the compaction was interrupted before it deleted them.
pub fn compact(fs: &InMemoryFs, sources: &[u64], id: u64, deletions_before_ms: u64) {
    let scan = |id: &u64| {
        let file = fs.open(&segment_file_name(*id)).unwrap();
        SegmentReader::open(file).unwrap().scan().unwrap()
    };
    let sources: Vec<_> = sources.iter().map(scan).collect();
    let all: Vec<&OwnedRecord> = sources.iter().flat_map(|scan| &scan.records).collect();
    let stays = |record: &OwnedRecord| {
        let mut later = all.iter().filter(|other| other.offset > record.offset);
        let is_old = record.payload.is_empty() && record.timestamp_ms < deletions_before_ms;
        record.key.is_empty() || !is_old && later.all(|later| later.key != record.key)
    };
    let left: Vec<&OwnedRecord> = all.iter().copied().filter(|r| stays(r)).collect();

    let (first, last) = (left[0], left[left.len() - 1]);
    let header = SegmentHeader {
        segment_id: id,
        base_seq: first.seq,
        base_offset: first.offset,
        created_unix_ms: 0,
        flags: SEGMENT_FLAG_COMPACTED,
        key: None,
    };
    let file = fs.create_new(&segment_file_name(id)).unwrap();
    let mut writer = SegmentWriter::create_compacted(file, header).unwrap();
    for record in &left {
        let view = RecordView {
            seq: record.seq,
            timestamp_ms: record.timestamp_ms,
            flags: record.flags,
            key: &record.key,
            headers: &record.headers,
            payload: &record.payload,
        };
        writer
            .append_at(record.offset, &view, record.subject())
            .unwrap();
    }
    let (start, end) = (all[0].offset.get(), all[all.len() - 1].offset.get() + 1);
    let footer = SegmentFooter {
        segment_id: id,
        last_seq: last.seq,
        record_count: u32::try_from(left.len()).unwrap(),
        damaged_records: 0,
    };
    let covers = CompactionMeta {
        covered_base_offset: start,
        covered_end_offset: end,
        covered_base_seq: start,
        covered_end_seq: end,
        highest_covered_source_id: sources.iter().map(|s| s.header.segment_id).max().unwrap(),
    };
    writer.seal_compacted(&footer, &covers).unwrap();
    fs.sync_dir().unwrap();
}
