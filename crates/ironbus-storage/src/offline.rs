// SPDX-License-Identifier: MIT OR Apache-2.0
//! A read-only reader for a stopped broker's data directory (#15, #90): decode and inspect the
//! durable records with no server running, reusing exactly the recovery decode path
//! ([`SegmentReader`]) so there is one authoritative interpretation of the bytes.
//!
//! Unlike [`crate::log::Log::open`], opening an [`OfflineReader`] NEVER mutates the directory:
//! it does not truncate a torn tail, roll a sealed segment forward, or create a new segment. It
//! bounds every read to the durable high-water mark (the end of the last record that the broker
//! keeps when it starts), so a torn or unsynced tail past that mark is reported as loss but never
//! read as a record, even when the file is physically longer. Damaged records before it are
//! reported too, and left out. The report applies recovery's zero-tail rule
//! (`docs/PREALLOCATION.md`): the active segment of every cleanly-stopped preallocating broker
//! ends in a large all-zero logical extension, which is unwritten space (silent, not loss), and
//! a non-zero tail's reported span is bounded at one past its last non-zero byte — so `verify`
//! on a healthy stopped directory reports ZERO loss. It also does NOT fail closed on excessive
//! loss (the I3 cap that [`crate::log::Log`] recovery enforces): an inspector must be able to
//! show a badly corrupted directory, not refuse to open it. This backs the offline `peek` /
//! `dump` / `info` verbs (#92).

use crate::cold::COLD_ORPHANS_SUBDIR;
use crate::damage::DamagedRange;
use crate::fs::Filesystem;
use crate::log::{AtRestCrypto, Log, StoredSize};
use crate::loss::LossReport;
use crate::naming::{segment_file_name, segment_ids};
use crate::segment::{OwnedRecord, RecoveryScan, SegmentReader, StorageError};
use ironbus_core::clock::Clock;
use ironbus_core::types::Offset;
use std::io;

/// Finds every log in and below a data directory, and returns the path of each, relative to `root`, and its
/// directory. The log of `root` itself comes first, with an empty path. The others are those of named streams,
/// dead letters, transactions and whatever else a broker has written: every directory that has a
/// segment in it, except for the segments that were put aside ([`COLD_ORPHANS_SUBDIR`]).
///
/// A directory that somebody removes meanwhile is left out.
///
/// # Errors
/// Propagates an IO error.
pub fn find_logs<F: Filesystem>(root: F) -> Result<Vec<(String, F)>, StorageError> {
    let mut logs = Vec::new();
    let mut dirs = vec![(String::new(), root)];
    // This comes to an end because `list_subdirs` does not follow links.
    while let Some((path, fs)) = dirs.pop() {
        let is_root = path.is_empty();
        let is_gone = |e: &io::Error| !is_root && e.kind() == io::ErrorKind::NotFound;
        let names = match fs.list_subdirs() {
            Err(e) if is_gone(&e) => continue,
            names => names?,
        };
        for name in names.iter().rev() {
            if name == COLD_ORPHANS_SUBDIR {
                continue;
            }
            let below = if is_root {
                name.clone()
            } else {
                format!("{path}/{name}")
            };
            dirs.extend(fs.existing_subdir(name)?.map(|dir| (below, dir)));
        }
        let ids = match segment_ids(&fs) {
            Err(e) if is_gone(&e) => continue,
            ids => ids?,
        };
        if is_root || !ids.is_empty() {
            logs.push((path, fs));
        }
    }
    Ok(logs)
}

/// Stands in for the clock of a log that is only looked at, and so never needs one.
pub(crate) enum NoClock {}

impl Clock for NoClock {
    fn now_unix_millis(&self) -> u64 {
        match *self {}
    }

    fn now_monotonic_nanos(&self) -> u64 {
        match *self {}
    }
}

/// A read-only view of a data directory's durable records (#90).
#[derive(Debug)]
pub struct OfflineReader<F: Filesystem> {
    fs: F,
    /// The ids of the segments, in the order of their records.
    segment_ids: Vec<u64>,
    /// The segment that was written to last, which the broker goes on with.
    newest: Option<u64>,
    /// The durable high-water mark: the offset just past the last durable record. Every record
    /// the reader yields has an offset strictly below this; no durable record exists at or
    /// above it.
    durable_head: Offset,
    /// The oldest retained offset: the base offset of the first (lowest-id) segment, the low end
    /// of the durable range `[earliest_retained, durable_head)`. Equal to `durable_head` for an
    /// empty directory (the range is empty). Reaped segments raise this above zero, so an offline
    /// consumer-reset (#299) clamps a chosen offset into the records that still exist.
    earliest_retained: Offset,
    /// How many records the segments have, damaged ones included.
    record_count: u64,
    /// The bytes of these records.
    record_bytes: u64,
    /// What opening the log would drop, in the same shape recovery reports. Empty for a clean directory.
    loss_report: LossReport,
    /// The segments that have damaged records or a damaged footer.
    flawed: Vec<RecoveryScan>,
    /// The key of the records, if there is one (#780).
    at_rest: AtRestCrypto,
}

impl<F: Filesystem> OfflineReader<F> {
    /// Opens a data directory read-only, validating the segment chain and computing the durable
    /// high-water mark and the loss report WITHOUT modifying anything.
    ///
    /// The chain is read and validated by the function that recovery uses ([`Log::scan_recover_chain`]), so the
    /// offline view and online recovery agree on what is a valid directory. A broken chain returns the same
    /// typed [`StorageError`]. Damaged records in a finished segment do not: recovery may refuse them, but they
    /// can be shown ([`OfflineReader::damaged`]). A last segment that a crash has left without anything in it is
    /// left out, because recovery replaces it, and so are the files that an interrupted compaction has left behind.
    /// The records are decoded only on demand by [`OfflineReader::read_segment`].
    ///
    /// # Errors
    /// Propagates an IO error, or a chain error ([`StorageError::SegmentIdMismatch`],
    /// [`StorageError::SegmentChainBroken`], [`StorageError::UnsealedPredecessor`]).
    pub fn open(fs: F) -> Result<OfflineReader<F>, StorageError> {
        Self::open_as(fs, false)
    }

    /// Like [`OfflineReader::open`], for a log that the broker opens with this
    /// [`LogConfig::cut_at_damage`](crate::log::LogConfig::cut_at_damage).
    ///
    /// # Errors
    /// The same as [`OfflineReader::open`].
    pub fn open_as(fs: F, cut_at_damage: bool) -> Result<OfflineReader<F>, StorageError> {
        let mut ids = segment_ids(&fs)?;
        let mut reader = OfflineReader {
            segment_ids: Vec::new(),
            newest: None,
            fs,
            durable_head: Offset::ZERO,
            earliest_retained: Offset::ZERO,
            record_count: 0,
            record_bytes: 0,
            loss_report: LossReport::new(),
            flawed: Vec::new(),
            at_rest: AtRestCrypto::default(),
        };
        let nothing_in_it = Log::<F, NoClock>::bad_trailing_segment(&reader.fs, &ids, false)?;
        if nothing_in_it.is_some() {
            ids.pop();
        }
        if ids.is_empty() {
            return Ok(reader);
        }
        let chain = Log::<F, NoClock>::scan_recover_chain(&reader.fs, &ids, cut_at_damage, None)?;
        reader.segment_ids = chain.segment_ids();
        reader.durable_head = Offset::new(chain.next_base_offset);
        reader.earliest_retained = Offset::new(chain.earliest_offset());
        reader.record_count = chain.total_record_count;
        reader.record_bytes = chain.durable_bytes;
        // Only the newest segment can end in something that is not a record.
        let newest = chain.newest;
        let tail_loss = newest.as_ref().and_then(RecoveryScan::tail_loss);
        reader.newest = newest.as_ref().map(|scan| scan.header.segment_id);
        reader.flawed = chain.flawed;
        reader.flawed.extend(newest.filter(RecoveryScan::is_flawed));
        let new_damage = reader.flawed.iter().filter(|scan| scan.has_new_damage());
        let losses = new_damage.flat_map(|scan| &scan.damaged);
        for loss in losses.map(DamagedRange::loss).chain(tail_loss) {
            reader.loss_report.push(loss);
        }
        Ok(reader)
    }

    /// Lets [`OfflineReader::read_segment`] decrypt the records. Everything else works without the key.
    #[must_use]
    pub fn with_at_rest(self, at_rest: AtRestCrypto) -> OfflineReader<F> {
        OfflineReader { at_rest, ..self }
    }

    /// The oldest retained offset: the low end of the durable range `[earliest_retained,
    /// durable_head)`. Zero for a never-reaped directory; raised by segment reaping. Equal to the
    /// durable head for an empty directory (the range is empty). The offline consumer-reset (#299)
    /// clamps a chosen offset to `[earliest_retained, durable_head]` so a reset never lands in a
    /// reaped hole or past the head.
    #[must_use]
    pub fn earliest_retained(&self) -> Offset {
        self.earliest_retained
    }

    /// The durable high-water mark: the offset just past the last durable record. Every record
    /// the reader yields has an offset strictly below this.
    #[must_use]
    pub fn durable_head(&self) -> Offset {
        self.durable_head
    }

    /// What opening the log would drop, in the same structured shape recovery reports: the damaged records, if
    /// it is told to give up those in finished segments, and the end of the newest segment if that is torn or
    /// corrupt. Empty for a clean directory. Unlike recovery, the offline reader does not fail closed on
    /// excessive loss.
    ///
    /// Damaged records that were given up earlier are not in it, because recovery reports them only once. See
    /// [`OfflineReader::damaged`].
    #[must_use]
    pub fn loss_report(&self) -> &LossReport {
        &self.loss_report
    }

    /// The damaged records, in order. The flag says whether the broker refuses to start because of them, unless
    /// it is told to give them up. It does not if they were given up earlier, or are in the newest segment,
    /// where opening the log always gives them up.
    pub fn damaged(&self) -> impl Iterator<Item = (&DamagedRange, bool)> {
        self.flawed.iter().flat_map(|scan| {
            let is_newest = self.newest == Some(scan.header.segment_id);
            let refused = scan.has_new_damage() && !is_newest;
            scan.damaged.iter().map(move |range| (range, refused))
        })
    }

    /// Fails where recovery does if it is not told to give damaged records up. For what changes the log or
    /// copies it, so that a loss that nobody has accepted yet does not spread.
    ///
    /// # Errors
    /// [`StorageError::Damaged`] with the first run of damaged records because of which recovery fails.
    pub fn refuse_new_damage(&self) -> Result<(), StorageError> {
        match self.damaged().find(|(_, refused)| *refused) {
            Some((range, _)) => Err(StorageError::Damaged(*range)),
            None => Ok(()),
        }
    }

    /// How many records can be read. Those that compaction has dropped are not among them.
    #[must_use]
    pub fn intact_records(&self) -> u64 {
        self.record_count.saturating_sub(self.damaged_records())
    }

    /// How many records are damaged, given up or not.
    #[must_use]
    pub fn damaged_records(&self) -> u64 {
        self.damaged().map(|(range, _)| range.records).sum()
    }

    /// The finished segments whose footer is damaged while all their records are intact. That costs nothing:
    /// recovery writes the footer again.
    pub fn damaged_footers(&self) -> impl Iterator<Item = u64> + '_ {
        let footers = self.flawed.iter().filter(|scan| scan.stale_footer);
        let intact = footers.filter(|scan| scan.damaged.is_empty());
        intact.map(|scan| scan.header.segment_id)
    }

    /// The segments whose header is damaged. That alone costs nothing either: recovery restores it.
    pub fn damaged_headers(&self) -> impl Iterator<Item = u64> + '_ {
        let headers = self.flawed.iter().filter(|scan| scan.stale_header);
        headers.map(|scan| scan.header.segment_id)
    }

    /// How much the records take, damaged ones included. A broker that opens the log says the same ([`Log::stored_size`]).
    #[must_use]
    pub fn stored_size(&self) -> StoredSize {
        StoredSize {
            bytes: self.record_bytes,
            segments: self.segment_ids.len() as u64,
        }
    }

    /// The ids of the segments, in the order of their records. Iterate them to read the whole directory one
    /// segment at a time via [`OfflineReader::read_segment`]. A compacted segment has a higher id than the ones after it.
    #[must_use]
    pub fn segment_ids(&self) -> &[u64] {
        &self.segment_ids
    }

    /// Decodes the durable records of one segment, in order, reusing the recovery decode path
    /// ([`SegmentReader::scan`]). The records stop at the segment's durable valid prefix, so a
    /// torn or unsynced tail is never returned. Damaged records are left out, see
    /// [`OfflineReader::damaged`]. Reading one segment at a time bounds memory to
    /// a single segment's records rather than the whole directory.
    ///
    /// # Errors
    /// Propagates an IO error (including a segment id not present in the directory), a decode error from the segment header, or
    /// that the records are encrypted and this is not the key ([`OfflineReader::with_at_rest`]).
    pub fn read_segment(&self, id: u64) -> Result<Vec<OwnedRecord>, StorageError> {
        let file = self.fs.open(&segment_file_name(id))?;
        let mut flawed = self.flawed.iter();
        let Some(scan) = flawed.find(|scan| scan.header.segment_id == id) else {
            let reader = self.at_rest.unlock(SegmentReader::open(file)?);
            return if reader.header().is_compacted() {
                reader.intact_records(&[], reader.records_end())
            } else {
                Ok(reader.scan()?.records)
            };
        };
        let reader = if scan.stale_header {
            SegmentReader::open_with_header(file, scan.header)?
        } else {
            SegmentReader::open(file)?
        };
        let reader = self.at_rest.unlock(reader);
        reader.intact_records(&scan.damaged, scan.valid_end)
    }

    /// The filesystem of the directory.
    #[must_use]
    pub fn filesystem(&self) -> &F {
        &self.fs
    }

    /// Consumes the reader and returns its filesystem, so the caller (e.g. a test or a later
    /// online open) can reuse it.
    #[must_use]
    pub fn into_filesystem(self) -> F {
        self.fs
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::InMemoryFs;
    use crate::io::RandomAccessFile;
    use crate::log::{Append, Log, LogConfig};
    use crate::loss::{LossEvent, ReasonCode};
    use ironbus_core::clock::ManualClock;
    use ironbus_core::types::RecordFlags;

    fn append(log: &mut Log<InMemoryFs, ManualClock>, payload: &[u8]) {
        log.append(&Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload,
        })
        .unwrap();
    }

    /// Reads every durable record across the reader's segments, in order.
    fn all_records(reader: &OfflineReader<InMemoryFs>) -> Vec<OwnedRecord> {
        let mut out = Vec::new();
        for &id in reader.segment_ids() {
            out.extend(reader.read_segment(id).unwrap());
        }
        out
    }

    #[test]
    fn every_log_is_found_once() {
        let fs = InMemoryFs::new();
        fs.subdir("empty").unwrap();
        let orphans = format!("streams/62/{COLD_ORPHANS_SUBDIR}");
        for path in ["txn", "streams/61/dlq", "streams/61", &orphans] {
            let dirs = path.split('/');
            let dir = dirs.fold(fs.clone(), |dir, name| dir.subdir(name).unwrap());
            Log::open(dir, ManualClock::new(), LogConfig::default()).unwrap();
        }
        let logs = find_logs(fs).unwrap();
        let paths: Vec<_> = logs.iter().map(|(path, _)| path.as_str()).collect();
        assert_eq!(paths, ["", "streams/61", "streams/61/dlq", "txn"]);
        assert!(logs[1..]
            .iter()
            .all(|(_, fs)| segment_ids(fs).unwrap() == [0]));
    }

    /// A crash can leave the last segment with nothing in it. Recovery replaces it (#868).
    #[test]
    fn a_last_segment_with_nothing_in_it_is_left_out() {
        for len in [0, 10, 64, 5_000] {
            let fs = InMemoryFs::new();
            let config = LogConfig::default();
            let mut log = Log::open(fs.clone(), ManualClock::new(), config).unwrap();
            append(&mut log, b"message");
            log.seal_active_segment().unwrap();
            let last = fs.open(&segment_file_name(1)).unwrap();
            last.set_len(0).unwrap();
            last.set_len(len).unwrap();

            let reader = OfflineReader::open(fs.clone()).unwrap();
            assert_eq!(reader.segment_ids(), [0]);
            assert_eq!(reader.durable_head(), Offset::new(1));
            assert!(reader.loss_report().is_empty());
            assert_eq!(last.len().unwrap(), len);
            let log = Log::open(fs, ManualClock::new(), config).unwrap();
            assert_eq!(log.next_offset(), Offset::new(1));
            assert!(!log.loss_report().events.iter().any(LossEvent::is_data_loss));
        }
    }

    #[test]
    fn an_empty_directory_reads_nothing() {
        let reader = OfflineReader::open(InMemoryFs::new()).unwrap();
        assert_eq!(reader.durable_head(), Offset::ZERO);
        // The durable range is empty: earliest == head == 0.
        assert_eq!(reader.earliest_retained(), Offset::ZERO);
        assert!(reader.segment_ids().is_empty());
        assert!(reader.loss_report().is_empty());
        assert!(all_records(&reader).is_empty());
    }

    #[test]
    fn earliest_retained_is_zero_for_a_never_reaped_log_and_below_the_head() {
        let mut log =
            Log::open(InMemoryFs::new(), ManualClock::new(), LogConfig::default()).unwrap();
        for i in 0..5u8 {
            append(&mut log, &[i; 4]);
        }
        log.sync().unwrap();
        let head = log.flushed_offset();
        let fs = log.into_filesystem();

        let reader = OfflineReader::open(fs).unwrap();
        // A log that has never been reaped retains from offset 0 up to the head.
        assert_eq!(reader.earliest_retained(), Offset::ZERO);
        assert_eq!(reader.durable_head(), head);
        assert!(reader.earliest_retained() <= reader.durable_head());
    }

    #[test]
    fn it_reads_a_clean_multi_segment_log_in_order() {
        // A tiny segment cap forces several rolls, so the reader must stitch the chain.
        let config = LogConfig::new(LogConfig::MIN_MAX_SEGMENT_BYTES).unwrap();
        let mut log = Log::open(InMemoryFs::new(), ManualClock::new(), config).unwrap();
        for i in 0..8u8 {
            append(&mut log, &[i; 8]);
        }
        log.sync().unwrap();
        let expected_head = log.flushed_offset();
        let fs = log.into_filesystem();

        let reader = OfflineReader::open(fs).unwrap();
        assert!(
            reader.segment_ids().len() > 1,
            "the tiny cap should have rolled several segments, got {}",
            reader.segment_ids().len()
        );
        assert_eq!(reader.durable_head(), expected_head);
        assert!(
            reader.loss_report().is_empty(),
            "a clean log reports no loss"
        );
        let records = all_records(&reader);
        assert_eq!(u64::try_from(records.len()).unwrap(), expected_head.get());
        for (i, r) in records.iter().enumerate() {
            let want = u8::try_from(i).unwrap();
            assert_eq!(
                r.offset,
                Offset::new(u64::from(want)),
                "offsets are contiguous"
            );
            assert_eq!(r.payload, vec![want; 8]);
        }
    }

    #[test]
    fn the_reader_agrees_with_online_recovery_on_the_same_bytes() {
        let config = LogConfig::new(LogConfig::MIN_MAX_SEGMENT_BYTES).unwrap();
        let mut log = Log::open(InMemoryFs::new(), ManualClock::new(), config).unwrap();
        // Enough records under the tiny cap to roll several segments, so agreement is
        // proven across the chain stitch, not just within one segment.
        for i in 0..8u8 {
            append(&mut log, &[i; 8]);
        }
        log.sync().unwrap();
        let fs = log.into_filesystem();

        // Read offline first (read-only), capturing its view.
        let reader = OfflineReader::open(fs).unwrap();
        assert!(
            reader.segment_ids().len() > 1,
            "agreement must span multiple segments, got {}",
            reader.segment_ids().len()
        );
        let offline_head = reader.durable_head();
        let offline_records = all_records(&reader);
        let offline_loss = reader.loss_report().clone();
        let offline_size = reader.stored_size();
        let fs = reader.into_filesystem();

        // Now recover online on the very same bytes; the durable prefix, the records, and the
        // loss must match, so the offline reader and recovery interpret the bytes identically.
        let recovered = Log::open(fs, ManualClock::new(), config).unwrap();
        assert_eq!(offline_head, recovered.flushed_offset());
        assert_eq!(offline_loss, *recovered.loss_report());
        assert_eq!(offline_size, recovered.stored_size());
        let online_records = recovered
            .read_from(Offset::ZERO, usize::try_from(offline_head.get()).unwrap())
            .unwrap();
        assert_eq!(offline_records, online_records);
    }

    #[test]
    fn a_torn_tail_is_bounded_reported_and_left_untouched() {
        let mut log =
            Log::open(InMemoryFs::new(), ManualClock::new(), LogConfig::default()).unwrap();
        for i in 0..4u8 {
            append(&mut log, &[i; 8]);
        }
        log.sync().unwrap();
        let fs = log.into_filesystem();

        // Tear three bytes off the last record so its frame no longer parses: the durable
        // prefix is the first three records, and the file is physically longer than that.
        let file = fs.open(&segment_file_name(0)).unwrap();
        let torn_len = file.len().unwrap() - 3;
        file.set_len(torn_len).unwrap();
        file.sync_data().unwrap();

        let reader = OfflineReader::open(fs).unwrap();
        // The reader bounds to the durable prefix: the torn record (offset 3) is excluded.
        assert_eq!(reader.durable_head(), Offset::new(3));
        let records = all_records(&reader);
        assert_eq!(records.len(), 3);
        assert_eq!(records[2].offset, Offset::new(2));

        // The dropped span is reported, exactly as recovery would: one torn-tail event in
        // segment 0. Its end is bounded at one past the tail's last NON-ZERO byte (the shared
        // zero-tail rule), so it never claims past the physical (torn) length and may exclude
        // trailing zero bytes of the torn frame.
        let report = reader.loss_report();
        assert_eq!(report.events.len(), 1);
        let e = report.events[0];
        assert_eq!(e.reason_code, ReasonCode::TornTail);
        assert_eq!(e.segment_id, 0);
        assert!(e.byte_offset_end <= torn_len);
        assert!(e.byte_offset_start < e.byte_offset_end);

        // Read-only: the reader did NOT truncate the torn tail (online recovery would have).
        // The file is still its physically-torn length, proving the inspector never wrote.
        let after_len = reader
            .into_filesystem()
            .open(&segment_file_name(0))
            .unwrap()
            .len()
            .unwrap();
        assert_eq!(
            after_len, torn_len,
            "the offline reader must not mutate the file"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_healthy_directory_with_a_preallocated_extension_reports_zero_loss() {
        // THE `ironbus verify` REGRESSION (perf/r5 review): the production `StdFile::preallocate`
        // extends the active segment's LOGICAL length ahead of its records, so EVERY healthy,
        // cleanly-stopped broker directory ends in a large all-zero tail. That tail is unwritten
        // space, not loss: the offline reader (which backs `verify`/`info`/`scrub`) must report
        // ZERO loss for it — an unbounded report would claim ~a roll size of "data loss" (a
        // corrupt-header reason, exit 3) for every healthy directory. The in-memory backend
        // models the reservation only, so the extension is written out for real here with the
        // same set_len-up the production preallocate performs.
        let cfg = LogConfig {
            max_segment_bytes: 4 * 1024 * 1024,
            ..LogConfig::default()
        };
        let mut log = Log::open(InMemoryFs::new(), ManualClock::new(), cfg).unwrap();
        for i in 0..5u8 {
            append(&mut log, &[i; 8]);
        }
        log.sync().unwrap(); // a clean shutdown: everything acked is synced
        let head = log.flushed_offset();
        let fs = log.into_filesystem();
        let file = fs.open(&segment_file_name(0)).unwrap();
        let valid_end = file.len().unwrap();
        file.set_len(cfg.max_segment_bytes).unwrap();
        file.sync_all().unwrap();

        let reader = OfflineReader::open(fs).unwrap();
        assert!(
            reader.loss_report().is_empty(),
            "a healthy stopped directory reports ZERO loss, got {:?}",
            reader.loss_report().events
        );
        assert_eq!(reader.durable_head(), head);
        assert_eq!(all_records(&reader).len(), 5);
        // Read-only: the extension is still on disk, untouched.
        assert_eq!(
            reader
                .into_filesystem()
                .open(&segment_file_name(0))
                .unwrap()
                .len()
                .unwrap(),
            cfg.max_segment_bytes,
            "the inspector never truncates"
        );
        assert!(valid_end < cfg.max_segment_bytes, "the tail existed");
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_torn_byte_inside_a_preallocated_extension_is_reported_bounded_to_its_real_span() {
        // A non-zero byte after the valid prefix of an EXTENDED active segment is real discarded
        // data and must be reported — but bounded at one past the last non-zero byte, never to
        // the roll-size file length (which would inflate one torn byte into megabytes of
        // reported "loss").
        let cfg = LogConfig {
            max_segment_bytes: 4 * 1024 * 1024,
            ..LogConfig::default()
        };
        let mut log = Log::open(InMemoryFs::new(), ManualClock::new(), cfg).unwrap();
        append(&mut log, b"durable!");
        log.sync().unwrap();
        let fs = log.into_filesystem();
        let file = fs.open(&segment_file_name(0)).unwrap();
        let valid_end = file.len().unwrap();
        file.write_all_at(&[0xAB], valid_end).unwrap();
        file.set_len(cfg.max_segment_bytes).unwrap();
        file.sync_all().unwrap();

        let reader = OfflineReader::open(fs).unwrap();
        assert_eq!(reader.durable_head(), Offset::new(1));
        let report = reader.loss_report();
        assert_eq!(report.events.len(), 1, "the torn byte is reported");
        let e = report.events[0];
        assert_eq!(e.byte_offset_start, valid_end);
        assert_eq!(
            e.byte_offset_end,
            valid_end + 1,
            "the span is the ONE written byte, not the extension"
        );
        assert_eq!(e.bytes_skipped, 1);
    }
}
