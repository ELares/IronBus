// SPDX-License-Identifier: MIT OR Apache-2.0
//! Offline mutating admin operations on a STOPPED broker's data directory (#299): the parts of the
//! mutating admin surface that are SAFE WITHOUT auth because they have no network surface.
//!
//! Issue #299 tracks a mutating admin surface (consumer reset, DLQ redrive, force-reap). A mutating
//! surface OVER THE WIRE must be auth-gated (an unauthenticated remote data-destruction endpoint is
//! an RCE-class hole); that authed wire surface is deferred to #380 / #106. This module is the
//! AUTH-FREE subset: operations an operator who already has filesystem access runs against the data
//! directory while the broker is STOPPED. There is no remote surface to authenticate, so the safety
//! boundary is "the broker is stopped and the operator owns the bytes", enforced by the CLI taking
//! the same exclusive data-dir lock `serve` holds before calling in here. What there is for dead
//! letters is in [`dead_letter_tools`](crate::dead_letter_tools).
//!
//! - [`reset_consumer`]: rewrite a work-group's durable cursor checkpoint to a chosen offset,
//!   clamped to the durable range `[earliest_retained, head]`. It reuses the EXACT codecs the
//!   broker writes: the dual-slot CRC [`Checkpoint`] and the
//!   [`AckCursor`] snapshot, so the file is byte-for-byte one the broker's recovery resumes from,
//!   not a new variant. An out-of-range target is rejected before any write.
//! - [`drop_group`], [`create_stream`], [`purge_log`], [`remove_stream`]: what `ironbus group` and `ironbus stream` do.
//!
//! They work on the logs of all kinds of streams, which [`StreamLog::with_ranges`] finds.
//!
//! Force-reap (reaping stuck LEASES on a LIVE broker) is inherently online: offline there are no
//! live leases to reap, and on a live broker it needs the running engine plus auth, so it is
//! deferred to the authed admin surface (#380).
//!
//! Every operation is crash-safe via the reused atomic discipline (the dual-slot checkpoint, the
//! log's write-temp+fsync+rename segment writes): a crash mid-operation leaves a recoverable data
//! directory, never a corrupt log. The CLI maps the typed [`AdminError`] onto the frozen exit-code
//! scheme.

use crate::checkpoint::{Checkpoint, RecoveredCheckpoint};
use crate::dlq::DLQ_SUBDIR;
use crate::fs::Filesystem;
use crate::history::HISTORY_FILE;
use crate::io::{last_nonzero_end, RandomAccessFile};
use crate::layout::{
    check_layout_marker, mark_unfinished_restore, LAYOUT_MARKER_FILE, PARTITIONED_STREAMS_SUBDIR,
    PRIORITY_STREAMS_SUBDIR, SHARED_WAL_SUBDIR,
};
use crate::log::{AtRestCrypto, Log, LogConfig};
use crate::naming::{
    attempts_checkpoint_name, cursor_checkpoint_name, cursor_checkpoint_names,
    is_valid_stream_name, parse_segment_file_name, segment_file_name, segment_ids,
    stream_subdir_name, MAX_GROUP_NAME_LEN,
};
use crate::offline::{find_logs, OfflineReader};
use crate::partitioned::{partition_count_in, PartitionedStream, MAX_PARTITIONS, PRIORITY_LEVELS};
use crate::segment::StorageError;
use crate::stream_logs::{LogRange, StreamLog};
use crate::streamset::{StreamId, StreamSet};
use crate::written::WRITTEN_FILE;
use ironbus_core::clock::Clock;
use ironbus_core::cursor::AckCursor;
use ironbus_core::partition::PartitionCount;
use ironbus_core::producer_seq::SeqConfig;
use ironbus_core::types::Offset;
use std::io;

/// A target offset for an offline consumer reset: an explicit offset, the earliest retained record,
/// or the durable head. `Earliest` and `Latest` resolve against the live durable range so an
/// operator need not know the exact numbers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResetTarget {
    /// Reset to this explicit committed offset (the next offset to deliver). Rejected if outside
    /// the durable range `[earliest_retained, head]`.
    Offset(u64),
    /// Reset to the earliest retained offset (redeliver every record still on disk).
    Earliest,
    /// Reset to the durable head (skip everything; the group is fully caught up).
    Latest,
}

/// The outcome of a successful [`reset_consumer`]: what the cursor was rewritten to, plus the
/// durable range it was clamped against, so the caller can report exactly what happened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResetOutcome {
    /// The committed offset the cursor checkpoint now holds (the resolved, clamped target).
    pub committed: u64,
    /// The previous committed offset the durable cursor held, or `None` if the group had no durable
    /// cursor before (a fresh reset of a never-checkpointed group).
    pub previous_committed: Option<u64>,
    /// The earliest retained offset the target was clamped against (the low end of the range).
    pub earliest_retained: u64,
    /// The durable head the target was clamped against (the high end of the range).
    pub head: u64,
}

/// A failure of an offline admin operation (#299), kept typed so the CLI maps it onto the frozen
/// exit-code scheme with no stringly-typed leakage.
#[derive(Debug)]
pub enum AdminError {
    /// A consumer reset target is outside the durable range `[earliest_retained, head]`, so the
    /// reset is refused rather than writing a cursor the broker could not resume from. Carries the
    /// requested offset and the range, so the operator sees exactly why.
    OutOfRange {
        /// The requested target offset.
        requested: u64,
        /// The earliest retained offset (the low end of the valid range).
        earliest_retained: u64,
        /// The durable head (the high end of the valid range, inclusive for a reset).
        head: u64,
    },
    /// The group name is one the broker would never resume: a reset to it would write a cursor the
    /// engine's group discovery skips, so it is refused rather than silently no-op. A name must be
    /// the empty default group, which only the default stream has, or 1 to [`MAX_GROUP_NAME_LEN`] graphic-ASCII
    /// bytes (the engine's `validate_group_name` rule). Carries the rejected name.
    InvalidGroup(String),
    /// A storage error reading or writing the data directory (the cursor checkpoint, the DLQ sink,
    /// or the main log). Carries the underlying [`StorageError`] so the CLI classifies a missing
    /// directory, a corrupt chain, or an IO fault exactly as the read-only verbs do.
    Storage(StorageError),
}

impl core::fmt::Display for AdminError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            AdminError::OutOfRange {
                requested,
                earliest_retained,
                head,
            } => write!(
                f,
                "reset target {requested} is outside the durable range [{earliest_retained}, {head}]"
            ),
            AdminError::InvalidGroup(name) => write!(
                f,
                "invalid work-group name {name:?} (1 to {MAX_GROUP_NAME_LEN} graphic-ASCII bytes, or \"\" for the default group, which only the default stream has)"
            ),
            AdminError::Storage(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for AdminError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            AdminError::Storage(e) => Some(e),
            AdminError::OutOfRange { .. } | AdminError::InvalidGroup(_) => None,
        }
    }
}

/// Validates a work-group name against the broker's rule: the empty default group is always valid;
/// any other name must be 1 to [`MAX_GROUP_NAME_LEN`] graphic-ASCII bytes. A name the engine would
/// reject is refused here so a reset never writes a cursor the broker silently ignores.
fn validate_group(group: &str) -> Result<(), AdminError> {
    if group.is_empty() {
        return Ok(());
    }
    let len = group.len();
    if len > MAX_GROUP_NAME_LEN || !group.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(AdminError::InvalidGroup(group.to_string()));
    }
    Ok(())
}

impl From<StorageError> for AdminError {
    fn from(e: StorageError) -> AdminError {
        AdminError::Storage(e)
    }
}

/// Resolves a [`ResetTarget`] against the durable range and validates it. `Earliest` and `Latest`
/// resolve to the range ends (always valid). An explicit `Offset` outside `[earliest_retained,
/// head]` is REJECTED (not clamped): an operator who asks for a specific offset that does not exist
/// has made a mistake the tool surfaces, rather than silently snapping to a different offset.
fn resolve_target(
    target: ResetTarget,
    earliest_retained: u64,
    head: u64,
) -> Result<u64, AdminError> {
    match target {
        ResetTarget::Earliest => Ok(earliest_retained),
        ResetTarget::Latest => Ok(head),
        ResetTarget::Offset(o) => {
            if o < earliest_retained || o > head {
                Err(AdminError::OutOfRange {
                    requested: o,
                    earliest_retained,
                    head,
                })
            } else {
                Ok(o)
            }
        }
    }
}

/// Reads a group's CURRENT durable committed offset from its cursor checkpoint, or `None` if the
/// group has no durable cursor yet or if it cannot be read ([`unreadable_cursors`]). Reuses the broker's
/// exact decode path (the dual-slot [`Checkpoint`] plus the [`AckCursor`] snapshot), so the "before" value
/// the reset reports is the one the broker would itself recover.
fn read_committed<F: Filesystem>(fs: &F, group: &str) -> Result<Option<u64>, StorageError> {
    let name = cursor_checkpoint_name(group);
    if !fs.exists(&name)? {
        return Ok(None);
    }
    let (_, recovered) = Checkpoint::open(fs.open(&name)?)?;
    let payload = recovered.into_option();
    let cursor = payload.and_then(|payload| AckCursor::from_checkpoint(&payload));
    Ok(cursor.map(|cursor| cursor.committed().get()))
}

/// A cursor checkpoint that has something in it, but no offset that can be read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnreadableCursor {
    /// The work-group name (the empty string is the default group).
    pub group: String,
    /// Whether an offset is lost, because of damage or because a newer version has written it. The broker then
    /// gives the group all messages again. If not, a crash has torn the first write to the checkpoint, so that
    /// there was never an offset in it.
    pub is_damaged: bool,
}

/// The cursors in the directory of a log that [`cursors_of`] leaves out because they cannot be read (#1206).
/// A file with nothing but zeros is not one of them: the broker creates it, and reserves its space, before it has
/// something to write.
///
/// # Errors
/// [`StorageError`] for an IO fault.
pub fn unreadable_cursors<F: Filesystem>(fs: &F) -> Result<Vec<UnreadableCursor>, StorageError> {
    let mut found = Vec::new();
    for (group, name) in cursor_checkpoint_names(fs)? {
        let file = fs.open(&name)?;
        if last_nonzero_end(&file, 0, file.len()?)? == 0 {
            continue;
        }
        let is_damaged = match Checkpoint::open(file)?.1 {
            RecoveredCheckpoint::Valid(payload)
                if AckCursor::from_checkpoint(&payload).is_some() =>
            {
                continue;
            }
            RecoveredCheckpoint::Valid(_) | RecoveredCheckpoint::Damaged => true,
            RecoveredCheckpoint::Empty => false,
        };
        found.push(UnreadableCursor { group, is_damaged });
    }
    Ok(found)
}

/// The position of a work group in a log (#586, #601), as the broker would read it, and where that is against the
/// messages that the log has. Before the oldest one is not an error: a purge or `drop-oldest` has deleted records that
/// the group had not confirmed, or retention did not wait for a group that had unsubscribed. The group is told so when it
/// comes back. Past the end is a cursor-vs-log MISMATCH, because the log has lost records that the group had confirmed.
/// The broker corrects that at its next start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorStatus {
    /// The work-group name (the empty string is the default group).
    pub group: String,
    /// The offset up to which the group has confirmed all messages, which is the next one to deliver.
    pub committed: u64,
    /// How many offsets there are from there to the end of the log.
    pub lag: u64,
    /// `true` when `committed` is within `[earliest_retained, durable_head]`.
    pub in_range: bool,
    /// `true` when `committed` is above `durable_head`, which is a mismatch.
    pub is_past_end: bool,
}

/// The positions of all work groups in the directory `dir` of a log that has the messages `range`, sorted by the names
/// of their files. Changes nothing.
///
/// A cursor whose checkpoint is present but undecodable is left out: [`unreadable_cursors`] has those. If a crash has torn
/// a write, the offset before it is still there and counts.
///
/// # Errors
/// [`StorageError`] for an IO fault.
pub fn cursors_of<F: Filesystem>(
    dir: &F,
    range: &LogRange,
) -> Result<Vec<CursorStatus>, StorageError> {
    let (earliest, head) = (range.earliest_retained, range.durable_head);
    let mut statuses = Vec::new();
    for (group, _file) in cursor_checkpoint_names(dir)? {
        // Decode the committed watermark with the broker's exact codec.
        if let Some(committed) = read_committed(dir, &group)? {
            statuses.push(CursorStatus {
                group,
                committed,
                lag: head.saturating_sub(committed),
                in_range: (earliest..=head).contains(&committed),
                is_past_end: committed > head,
            });
        }
    }
    Ok(statuses)
}

/// Rewrites the position of a work group in the log `log` of the data directory `data`, which has the messages `range`
/// (#299, the offline consumer reset). The broker must be STOPPED; the caller holds the exclusive data-dir lock so this
/// never races a live writer.
///
/// The write reuses the BROKER'S EXACT codecs: the rewritten cursor is the
/// `AckCursor::resume(target)` snapshot (committed watermark, no acked-ahead set, since a reset
/// makes the group resume cleanly from the chosen offset) stored through the dual-slot CRC
/// [`Checkpoint`]. The checkpoint's two-slot discipline is crash-safe: a crash mid-write reverts to
/// the prior durable slot, never a torn cursor. The cursor file is created (and its directory
/// fsynced) on first use exactly as the broker creates it.
///
/// A stream in a shared log can be without a directory, because a backup leaves out empty ones. Then this creates it, as
/// the broker does at its next start.
///
/// # Errors
/// [`AdminError::InvalidGroup`] for a name that the broker would never resume, and [`AdminError::OutOfRange`] if an
/// explicit target is not in `range`: the broker would resume past the head or inside a reaped hole. Nothing is written
/// then. [`AdminError::Storage`] for an IO fault.
pub fn reset_consumer<F: Filesystem + Clone>(
    data: &F,
    log: &StreamLog,
    range: &LogRange,
    group: &str,
    target: ResetTarget,
) -> Result<ResetOutcome, AdminError> {
    // Reject a name the broker would never resume BEFORE any IO, so a reset never writes a cursor
    // the engine's group discovery silently skips.
    validate_group(group)?;
    if group.is_empty() && *log != StreamLog::Default {
        return Err(AdminError::InvalidGroup(String::new()));
    }
    let (earliest_retained, head) = (range.earliest_retained, range.durable_head);
    let committed = resolve_target(target, earliest_retained, head)?;
    let fs = log.dir_or_create(data).map_err(StorageError::Io)?;
    let previous_committed = read_committed(&fs, group)?;

    // Build the cursor payload EXACTLY as the broker would for a clean resume at `committed`: an
    // AckCursor with that watermark and no acked-ahead set, snapshot-encoded. This is the same byte
    // sequence `Engine::checkpoint_cursor` writes, so the broker's recovery reads it natively.
    let cursor = AckCursor::resume(Offset::new(committed));
    let mut payload = Vec::new();
    cursor.encode_snapshot(&mut payload);

    // What the group gets from here on counts as new, also if it was delivered before.
    remove_if_exists(&fs, &attempts_checkpoint_name(group))?;
    // Open (creating + dir-syncing on first use) the cursor checkpoint and write through the
    // dual-slot CRC checkpoint, exactly as `Engine::write_position` does.
    write_cursor_checkpoint(&fs, group, &payload)?;

    Ok(ResetOutcome {
        committed,
        previous_committed,
        earliest_retained,
        head,
    })
}

/// Writes `payload` to a work-group's cursor checkpoint via the dual-slot CRC [`Checkpoint`],
/// creating the file (and fsyncing the directory) on first use. This mirrors the broker's
/// `write_position` open-and-write sequence so the file is the one the broker resumes from.
fn write_cursor_checkpoint<F: Filesystem>(
    fs: &F,
    group: &str,
    payload: &[u8],
) -> Result<(), StorageError> {
    let name = cursor_checkpoint_name(group);
    let file = if fs.exists(&name)? {
        fs.open(&name)?
    } else {
        let f = fs.create_new(&name)?;
        // The new file's directory entry must be durable before its contents, exactly as the broker
        // orders it, so a power loss right after creation cannot lose the file.
        fs.sync_dir()?;
        f
    };
    let (mut cp, _) = Checkpoint::open(file)?;
    cp.write(payload)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Group + stream lifecycle management (#586): the offline subset of the nats-CLI
// `consumer`/`stream` management verbs an operator runs against a STOPPED broker's
// data directory. Every op reuses the same broker-stopped, data-dir-owned safety
// boundary as `reset_consumer` (the CLI holds the exclusive lock).
// ---------------------------------------------------------------------------

/// The outcome of dropping a work-group's durable state offline (#586, `group purge`/`group rm`):
/// whether there was such a group, so the CLI reports "removed" vs "no such group" (the not-found path is
/// the caller's, mapped to exit 2). `purge` and `rm` do the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GroupDropOutcome {
    /// `true` when the group had a position or delivery counts on the disk; `false` when the group had no
    /// durable footprint (the caller surfaces this as not-found so a typo is never a silent success).
    pub existed: bool,
}

/// Removes a work-group from the directory of a log (#586, `group purge`/`group rm`): its cursor
/// checkpoint, and the one with its delivery counts. The broker must be STOPPED and the caller holds the
/// exclusive data-dir lock, exactly as [`reset_consumer`]. The group name is validated against the broker's rule
/// FIRST (an invalid name is refused before any IO), so this never deletes a foreign file.
///
/// The broker's next start sees nothing of the group then and treats it as fresh: it starts at the log's earliest
/// retained offset on its first poll, exactly as a never-seen group, and until then retention does not keep
/// anything for it. `existed == false` means there was nothing to remove; the caller decides whether that is
/// not-found.
///
/// # Errors
/// [`AdminError::InvalidGroup`] for a name the broker would never resume; [`AdminError::Storage`]
/// for an IO fault removing a checkpoint or fsyncing the directory.
pub fn drop_group<F: Filesystem>(fs: &F, group: &str) -> Result<GroupDropOutcome, AdminError> {
    // Reject a name the broker would never resume BEFORE any IO, so a drop never targets a foreign
    // file (the empty default group is always valid). This mirrors `reset_consumer`'s ordering.
    validate_group(group)?;
    // The position goes last. With delivery counts alone, the broker takes a group for one that has not confirmed
    // anything yet, and retention keeps all messages for it.
    let had_attempts = remove_if_exists(fs, &attempts_checkpoint_name(group))?;
    let had_cursor = remove_if_exists(fs, &cursor_checkpoint_name(group))?;
    Ok(GroupDropOutcome {
        existed: had_attempts || had_cursor,
    })
}

/// Removes a file for good, and returns whether there was one.
fn remove_if_exists<F: Filesystem>(fs: &F, name: &str) -> Result<bool, StorageError> {
    let exists = fs.exists(name)?;
    if exists {
        fs.remove(name)?;
        fs.sync_dir()?;
    }
    Ok(exists)
}

/// How the messages of a named stream are stored. This is said when the stream is created, and never changes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamLayout {
    /// In one log.
    Single,
    /// In so many partitions, 2 to [`MAX_PARTITIONS`]. Each has a log of its own.
    Partitions(u32),
    /// In a log for each priority level. There are 2 to 256 ([`PRIORITY_LEVELS`]).
    Levels(u32),
}

impl core::fmt::Display for StreamLayout {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            StreamLayout::Single => f.write_str("without partitions or priority levels"),
            StreamLayout::Partitions(count) => write!(f, "with {count} partitions"),
            StreamLayout::Levels(count) => write!(f, "with {count} priority levels"),
        }
    }
}

impl StreamLayout {
    /// The directory for the streams with such parts, and how many parts this one has. `None` if it has none.
    fn parts(self) -> Result<Option<(&'static str, PartitionCount)>, StorageError> {
        let (parent, count, range, parts) = match self {
            StreamLayout::Single => return Ok(None),
            StreamLayout::Partitions(count) => {
                let range = 2..=MAX_PARTITIONS;
                (PARTITIONED_STREAMS_SUBDIR, count, range, "partitions")
            }
            StreamLayout::Levels(count) => {
                let parts = "priority levels";
                (PRIORITY_STREAMS_SUBDIR, count, PRIORITY_LEVELS, parts)
            }
        };
        let valid = PartitionCount::new(count).filter(|_| range.contains(&count));
        let valid = valid.ok_or_else(|| {
            let (least, most) = range.into_inner();
            let text = format!("a stream can have {least} to {most} {parts}, not {count}");
            io::Error::new(io::ErrorKind::InvalidInput, text)
        })?;
        Ok(Some((parent, valid)))
    }

    /// That of the stream with this name, if it has partitions or priority levels. Creates nothing.
    fn of_parts<F: Filesystem>(data: &F, stream: &str) -> Result<Option<Self>, StorageError> {
        let dir = stream_subdir_name(stream);
        let parts_in = |parent| {
            if !(data.subdir_exists(parent)? && data.subdir(parent)?.subdir_exists(&dir)?) {
                return Ok::<_, StorageError>(None);
            }
            let count = partition_count_in(&data.subdir(parent)?.subdir(&dir)?)?;
            Ok(count.map(PartitionCount::get))
        };
        if let Some(count) = parts_in(PARTITIONED_STREAMS_SUBDIR)? {
            return Ok(Some(StreamLayout::Partitions(count)));
        }
        Ok(parts_in(PRIORITY_STREAMS_SUBDIR)?.map(StreamLayout::Levels))
    }
}

/// Creates a named stream (#586, `stream create`) exactly as the broker does when a client declares one, so that a message can go
/// there as soon as the broker runs. The broker must be stopped, and the caller holds the exclusive lock on the data directory.
///
/// Returns `None` if the stream is new. If there is one with this name already, nothing changes, and this returns its layout, which
/// can be another one than `layout`.
///
/// If all streams share one log (#597), this only creates the directory of the stream, by which the broker knows a stream
/// without messages. With a log in there, it would not start in any storage mode.
///
/// If `at_rest` has the key of the data directory (#780), the new log is encrypted with it. Without it, an encrypted directory
/// is an error.
///
/// The DEFAULT stream `""` cannot be "created": it is the root log and always exists, so passing it
/// is an [`AdminError::InvalidGroup`]-shaped name rejection here via [`StreamId::named`] (the empty
/// name is not a valid NAMED stream).
///
/// # Errors
/// [`StorageError`] for an IO fault. Then nothing of the stream stays, unless that cannot be removed either. An IO error of the
/// kind `InvalidInput` for an invalid name, or a number of partitions or priority levels that no stream can have.
/// `Unsupported` if the stream is to have some, but all streams share one log.
pub fn create_stream<F: Filesystem + Clone, C: Clock + Clone>(
    fs: &F,
    clock: C,
    config: LogConfig,
    at_rest: &AtRestCrypto,
    stream: &str,
    layout: StreamLayout,
) -> Result<Option<StreamLayout>, StorageError> {
    let id = StreamId::named(stream).map_err(|_| {
        StorageError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid stream name {stream:?}"),
        ))
    })?;
    let parts = layout.parts()?;
    // Open the default stream, which checks the data directory, then the target if it exists, and declare the
    // target: damage in any other stream does not matter here. `declare` is idempotent and materializes
    // `streams/<hex>/` on first use, exactly as the broker does. The set is dropped after; only the durable
    // directory persists.
    drop(Log::open_with_at_rest(
        fs.clone(),
        clock.clone(),
        config,
        at_rest.clone(),
    )?);
    let log = StreamLog::Named(stream.to_string());
    if let Some(streams) = StreamLog::in_shared_log(fs, at_rest)? {
        if parts.is_some() {
            let text = "all streams share one log here (--storage-mode shared-wal), so a stream cannot have partitions \
                        or priority levels";
            return Err(io::Error::new(io::ErrorKind::Unsupported, text).into());
        }
        log.dir_or_create(fs)?;
        return Ok(streams.contains_key(&log).then_some(StreamLayout::Single));
    }
    if let Some(existing) = StreamLayout::of_parts(fs, stream)? {
        return Ok(Some(existing));
    }
    let Some((parent, count)) = parts else {
        let ((mut set, _recoveries), _damaged) =
            StreamSet::open_named(fs, clock, config, at_rest.clone(), 0, |name| name == stream)?;
        // If the target itself is damaged, it is not open yet, and this returns the reason.
        let is_new = set.declare(&id)?;
        return Ok((!is_new).then_some(StreamLayout::Single));
    };
    if log.dir(fs)?.is_some() {
        return Ok(Some(StreamLayout::Single));
    }
    let (streams, dir) = (fs.subdir(parent)?, stream_subdir_name(stream));
    let root = streams.subdir(&dir)?;
    let created = PartitionedStream::open_with_at_rest(&root, clock, config, count, at_rest);
    if created.is_err() {
        // The partitions are gone again, so the directory is empty. If it stays, that does no harm.
        let _ = streams.remove_subdir(&dir);
    }
    created.map(|_| None)
}

/// What [`purge_log`] has deleted, so that the CLI can say it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LogPurgeOutcome {
    /// The number of records that the log had.
    pub records: u64,
    /// The number of segment files that were removed from it.
    pub segments_removed: u64,
}

/// What [`remove_stream`] has deleted, so that the CLI can say it.
#[derive(Debug)]
pub struct StreamRemoval {
    /// The number of records that the stream had, or why a log of it could not be read.
    pub records: Result<u64, StorageError>,
    /// The number of segment files that were removed.
    pub segments_removed: u64,
}

/// Checks that `stream` can have logs of its own that can be deleted.
fn check_has_own_logs<F: Filesystem>(fs: &F, stream: &str) -> Result<(), StorageError> {
    let error = |kind, text: String| Err(StorageError::Io(std::io::Error::new(kind, text)));
    if !is_valid_stream_name(stream) {
        return error(
            std::io::ErrorKind::InvalidInput,
            format!("invalid stream name {stream:?}"),
        );
    }
    if fs.subdir_exists(SHARED_WAL_SUBDIR)? {
        return error(
            std::io::ErrorKind::Unsupported,
            "all streams share one log here (--storage-mode shared-wal), so the records of a single stream \
             cannot be deleted"
                .to_string(),
        );
    }
    Ok(())
}

fn no_such_stream(stream: &str) -> StorageError {
    let text = format!("no stream {stream:?}");
    StorageError::Io(std::io::Error::new(std::io::ErrorKind::NotFound, text))
}

/// Deletes all records in the log of a NAMED stream, or in that of one of its partitions or levels (#586, `stream
/// purge`), under the exclusive data-dir lock on a STOPPED broker. DESTRUCTIVE: the caller gates it behind an explicit
/// `--force`/`--yes` and a message that says how much will be deleted.
///
/// The log goes on where it was: the next record gets the same offset as without this. So the positions of
/// consumers stay right, whether the broker keeps them or they do so themselves, and offsets are not used twice
/// (I5). Its dead letters and what was quarantined of it stay as well. The broker still recognises a numbered message that
/// it has got before, although the message itself is gone now.
///
/// This works without the encryption key, and also if records are damaged. If the damage is so bad that the broker
/// would not open the log with [`DamagedSegments::Accept`](crate::log::DamagedSegments::Accept) either, there is
/// still [`remove_stream`].
///
/// # Errors
/// [`StorageError::Io`] of the kind `InvalidInput` for the default stream or an invalid name, `NotFound` for a
/// missing log, and `Unsupported` if all streams share one log. As [`Log::open`] if the log cannot be opened,
/// before anything is deleted. If a segment cannot be deleted, or if there is no space for the next one, the
/// log still has the records that were not deleted before that.
pub fn purge_log<F: Filesystem + Clone, C: Clock>(
    fs: &F,
    clock: C,
    log: &StreamLog,
) -> Result<LogPurgeOutcome, StorageError> {
    check_has_own_logs(fs, log.stream())?;
    let dir = || log.dir(fs)?.ok_or_else(|| no_such_stream(log.stream()));
    let range = LogRange::read(dir()?);
    let mut log = Log::open_to_purge(dir()?, clock)?;
    // The log also counts damaged records, but it can be opened if its only segment is blank.
    let records = range.map_or_else(|_| log.durable_record_count(), |range| range.records);
    // If the broker has crashed, the last numbers of the producers are only in the messages.
    let all = SeqConfig {
        max_producers: usize::MAX,
    };
    let saved = log.track_producers(all, |_| true);
    if let Err(e) = saved.and_then(|()| log.save_producers()) {
        // That is no reason to keep the messages: they can be encrypted, and there is no key here.
        tracing::warn!(error = %e, "the last numbers of the producers are not saved");
    }
    let segments_removed = log.purge()?.segments_reaped;
    Ok(LogPurgeOutcome {
        records,
        segments_removed,
    })
}

/// Deletes a NAMED stream with everything that belongs to it (#586, `stream rm`): its records, its partitions or levels,
/// the positions of its consumer groups, its dead letters, and what was quarantined of it. Under the exclusive data-dir
/// lock on a STOPPED broker, and gated like [`purge_log`].
///
/// It does not have to read the log, so it can delete a stream that the broker cannot open any more. If it is
/// interrupted, the stream still exists with some of its records, and doing it again finishes it.
///
/// # Errors
/// [`StorageError::Io`] of the kind `InvalidInput` for an invalid name or the default stream, `NotFound` for a
/// missing stream, `Unsupported` if all streams share one log, or an IO fault.
pub fn remove_stream<F: Filesystem + Clone>(
    fs: &F,
    stream: &str,
) -> Result<StreamRemoval, StorageError> {
    check_has_own_logs(fs, stream)?;
    // Each stream has its own logs here, so this takes no key.
    let logs = StreamLog::with_ranges(fs, &AtRestCrypto::default(), Some(stream), None)?;
    if logs.is_empty() {
        return Err(no_such_stream(stream));
    }
    let mut removal = StreamRemoval {
        records: Ok(0),
        segments_removed: 0,
    };
    // The last partition goes last, because its number tells the broker how many there are.
    for (log, range) in logs {
        removal.records = match (removal.records, range) {
            (Ok(records), Ok(range)) => Ok(records + range.records),
            (Err(error), _) | (_, Err(error)) => Err(error),
        };
        let Some(dir) = log.dir(fs)? else {
            continue;
        };
        let segments = segment_ids(&dir)?;
        // The positions of consumers go first. Without its segments, a log starts anew, and they would be wrong.
        clear_dir(&dir, &|name| parse_segment_file_name(name).is_some())?;
        for &id in &segments {
            dir.remove(&segment_file_name(id))?;
            // The disk may write the changes in any order. With a gap, nobody could open what is left after a power loss.
            dir.sync_dir()?;
        }
        log.remove_dir(fs)?;
        removal.segments_removed += segments.len() as u64;
    }
    Ok(removal)
}

// ---------------------------------------------------------------------------
// Point-consistent backup / restore (V2-M6 #607): a single snapshot of the
// data dir — the log + the consumer cursors + the DLQ together — captured at
// ONE logical point (the broker STOPPED, the CLI holding the exclusive lock),
// and a fail-closed restore that materializes a data dir a restored verify
// passes. Reuses the broker-stopped, data-dir-owned safety boundary as the
// other offline admin ops (the CLI holds the exclusive lock around these).
// ---------------------------------------------------------------------------

/// The name of the manifest file at the root of a backup directory tree. It records the backup
/// FORMAT version, a CRC32C + length of every captured file, and the captured durable offsets, so a
/// restore can validate the backup is complete and uncorrupted before materializing a byte of it.
/// Deliberately NOT a `seg-*.log`/`cursor*.ckpt`/`layout.meta` name, so it is inert to log recovery.
pub const BACKUP_MANIFEST_FILE: &str = "MANIFEST";

/// The subdirectory of a backup tree that holds the faithful copy of the source data directory. The
/// manifest sits at the backup root; the captured tree lives under here, so the manifest and the data
/// never share a namespace (a manifest can never be mistaken for a captured file, or vice versa).
pub const BACKUP_DATA_SUBDIR: &str = "data";

/// The magic prefix of the manifest payload (IronBus `BacKuP`), distinguishing a real IronBus backup
/// manifest from an unrelated file a foreign tool might leave: a restore refuses a `MANIFEST` whose
/// payload does not start with this, fail-closed, rather than materializing an arbitrary tree.
const BACKUP_MAGIC: &str = "IBBKP";

/// The backup FORMAT version this build writes and understands. It versions the BACKUP artifact
/// layout (the manifest grammar + the `data/` tree), distinct from both the per-segment
/// `FORMAT_VERSION` and the data-dir `LAYOUT_VERSION` it captures. A restore of a backup whose format
/// version is GREATER than this is refused fail-closed (a newer backup is never half-interpreted by an
/// older binary), exactly as an unknown layout marker is refused.
pub const BACKUP_FORMAT_VERSION: u32 = 1;

/// The CLI-layer single-broker lock file (`LOCK`, #89): an `flock(2)` advisory lock the broker/CLI
/// holds, NOT storage state. It is EXCLUDED from a backup (capturing it would let a restore carry a
/// foreign lock token into a fresh dir) and is never required for `verify`/recovery, so its absence
/// from a restored dir is correct. Named here so the snapshot skips exactly it at the data-dir root.
pub const LOCK_FILE_NAME: &str = "LOCK";

/// A failure of a backup or restore operation (#607), kept typed so the CLI maps it onto the frozen
/// exit-code scheme. Distinct from [`AdminError`] because restore adds validation-failure cases
/// (a corrupt, incomplete, or wrong-version backup) that are neither an out-of-range reset nor a
/// plain storage fault: they are fail-closed REJECTIONS of an untrustworthy backup.
#[derive(Debug)]
pub enum BackupError {
    /// The backup's `MANIFEST` is absent, unreadable, or not a well-formed IronBus backup manifest
    /// (wrong magic or malformed grammar). The backup is rejected fail-closed; nothing is restored.
    /// Carries a human reason.
    InvalidManifest(String),
    /// The backup declares a FORMAT version this build does not understand (greater than
    /// [`BACKUP_FORMAT_VERSION`]). Refused fail-closed — a newer backup is never half-interpreted by
    /// an older binary. Carries the found version and the supported version.
    IncompatibleVersion {
        /// The backup-format version found in the manifest.
        found: u32,
        /// The backup-format version this build supports (the maximum it can restore).
        supported: u32,
    },
    /// A captured file is missing from the backup tree, or its bytes do not match the manifest's
    /// CRC32C/length (a truncated or corrupted backup). Refused fail-closed BEFORE any byte is
    /// written to the target dir, so a corrupt backup never yields a partial restore. Carries the
    /// offending relative path and a reason.
    CorruptBackup(String),
    /// There is a backup already where the new one is to be, or a part of one.
    BackupExists,
    /// The target data directory is NON-EMPTY and `--force` was not given, so the restore refuses to
    /// clobber it. Carries the count of existing entries so the CLI can report what it would have
    /// overwritten.
    TargetNotEmpty(usize),
    /// The broker would refuse to start with one of the logs below the data directory, so it is not backed up
    /// either.
    Log {
        /// The directory of the log, relative to the data directory.
        path: String,
        /// Why the broker would refuse it.
        error: StorageError,
    },
    /// A storage/IO error reading the source dir or the backup. Carries the underlying [`StorageError`] so the CLI
    /// classifies it exactly as the other offline verbs do.
    Storage(StorageError),
    /// The backup, or the restored data directory, cannot be written. Often, its disk is full.
    Write(StorageError),
}

impl core::fmt::Display for BackupError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            BackupError::InvalidManifest(m) => write!(f, "invalid backup manifest: {m}"),
            BackupError::IncompatibleVersion { found, supported } => write!(
                f,
                "backup format version {found} is newer than this build supports ({supported})"
            ),
            BackupError::CorruptBackup(m) => write!(f, "corrupt or incomplete backup: {m}"),
            BackupError::BackupExists => f.write_str(
                "there already is a backup in the directory for the new one, or a part of one; choose another directory",
            ),
            BackupError::TargetNotEmpty(n) => write!(
                f,
                "target data directory is not empty ({n} existing entr{}); pass --force to overwrite",
                if *n == 1 { "y" } else { "ies" }
            ),
            BackupError::Log { path, error } => write!(f, "in {path}: {error}"),
            BackupError::Storage(e) => write!(f, "{e}"),
            BackupError::Write(e) => write!(f, "cannot write: {e}"),
        }
    }
}

impl std::error::Error for BackupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            BackupError::Log { error, .. }
            | BackupError::Storage(error)
            | BackupError::Write(error) => Some(error),
            BackupError::InvalidManifest(_)
            | BackupError::IncompatibleVersion { .. }
            | BackupError::CorruptBackup(_)
            | BackupError::BackupExists
            | BackupError::TargetNotEmpty(_) => None,
        }
    }
}

impl From<StorageError> for BackupError {
    fn from(e: StorageError) -> BackupError {
        BackupError::Storage(e)
    }
}

/// A convenience: lift a bare `io::Error` into a [`BackupError::Storage`] wrapping [`StorageError::Io`].
fn io_err(e: io::Error) -> BackupError {
    BackupError::Storage(StorageError::Io(e))
}

/// The same for what cannot be written.
fn write_err(e: io::Error) -> BackupError {
    BackupError::Write(StorageError::Io(e))
}

/// One captured file recorded in the manifest: its path RELATIVE to the captured `data/` root (with
/// `/` separators, so a nested `dlq/seg-...log` is one entry), the CRC32C of its bytes, and its byte
/// length. The restore re-reads each file from the backup and checks both against this before writing
/// anything to the target, so a truncated or bit-rotted backup is rejected fail-closed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupFileEntry {
    /// The file's path relative to the captured `data/` root, `/`-separated (e.g. `seg-0000…0.log`
    /// or `dlq/seg-0000…0.log`). Path-safe by construction: every component is a real on-disk name.
    pub rel_path: String,
    /// The CRC32C of the file's bytes, the integrity check the restore re-computes and compares.
    pub crc32c: u32,
    /// The file's length in bytes, checked alongside the CRC (a length mismatch is a truncation).
    pub len: u64,
}

/// The outcome of a successful [`snapshot_data_dir`]: how many files (and bytes) were captured, and
/// the durable offsets recorded for the consistency self-check, so the CLI reports exactly what the
/// point-consistent snapshot covered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupOutcome {
    /// The number of files captured across the whole tree (root + every subdir).
    pub files: usize,
    /// The total bytes captured (the sum of every file's length).
    pub bytes: u64,
    /// The durable head of the default-stream log at capture time (the high end of the durable range).
    pub durable_head: u64,
    /// The earliest retained offset of the default-stream log at capture time.
    pub earliest_retained: u64,
    /// The number of consumer cursor checkpoints captured (one per work-group with durable state).
    pub cursors: usize,
    /// The number of durable DLQ records captured (the DLQ depth at the snapshot point).
    pub dlq_records: usize,
}

/// The outcome of a successful [`restore_data_dir`]: how many files (and bytes) were materialized,
/// plus the durable offsets the manifest recorded (so the CLI can report the restored point and a
/// caller can cross-check it against a post-restore `verify`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreOutcome {
    /// The number of files materialized into the target data dir.
    pub files: usize,
    /// The total bytes materialized.
    pub bytes: u64,
    /// The durable head the manifest recorded at capture time (the restored log head).
    pub durable_head: u64,
    /// The earliest retained offset the manifest recorded at capture time.
    pub earliest_retained: u64,
    /// The number of consumer cursors the manifest recorded.
    pub cursors: usize,
    /// The number of DLQ records the manifest recorded.
    pub dlq_records: usize,
}

/// How much of a file is in memory at once while it is copied or checked.
const COPY_BYTES: usize = 1 << 20;

/// How much a backup keeps of the zeros at the end of a segment. The last record can end with up to three.
const KEPT_ZEROS: u64 = 4096;

/// Reads the first `len` bytes of `file`, gives them to `take` in pieces, each with its position, and returns their CRC32C.
fn read_in_pieces<F: RandomAccessFile>(
    file: &F,
    len: u64,
    mut take: impl FnMut(&[u8], u64) -> Result<(), BackupError>,
) -> Result<u32, BackupError> {
    let piece_len = |rest: u64| usize::try_from(rest).map_or(COPY_BYTES, |n| n.min(COPY_BYTES));
    let mut buffer = vec![0; piece_len(len)];
    let (mut at, mut crc32c) = (0, 0);
    while at < len {
        let piece = &mut buffer[..piece_len(len - at)];
        file.read_exact_at(piece, at).map_err(io_err)?;
        crc32c = crc32c::crc32c_append(crc32c, piece);
        take(piece, at)?;
        at += piece.len() as u64;
    }
    Ok(crc32c)
}

/// The paths of all files below `fs`, always in the same order, with those of one directory together. `prefix` is the path of
/// `fs` below the data directory, empty or with a `/` at its end.
///
/// These are all that there are, so nothing can be forgotten here when the broker gets a new kind of file. Only the `LOCK` of
/// the data directory is left out, because it says who uses that one, the ids for the histories of the logs, because a log that is
/// restored has a history of its own ([`crate::history`]), and how much was written to this disk ([`WRITTEN_FILE`]).
fn list_tree<F: Filesystem>(fs: &F, prefix: &str, paths: &mut Vec<String>) -> io::Result<()> {
    for name in fs.list()? {
        let is_about_this_dir =
            prefix.is_empty() && [LOCK_FILE_NAME, WRITTEN_FILE].contains(&name.as_str());
        if !is_about_this_dir && name != HISTORY_FILE {
            paths.push(format!("{prefix}{name}"));
        }
    }
    for dir in fs.list_subdirs()? {
        list_tree(&fs.subdir(&dir)?, &format!("{prefix}{dir}/"), paths)?;
    }
    Ok(())
}

/// Splits the path of a file into that of its directory, which is empty for the data directory itself, and its name.
fn split_path(path: &str) -> (&str, &str) {
    path.rsplit_once('/').unwrap_or(("", path))
}

/// The directory `path` below `root`. It is created if it does not exist.
fn dir_at<F: Filesystem + Clone>(root: &F, path: &str) -> io::Result<F> {
    let mut dirs = path.split('/').filter(|name| !name.is_empty());
    dirs.try_fold(root.clone(), |dir, name| dir.subdir(name))
}

/// Copies the file `path` below the data directory from the directory `from` to `to`. The content of the new file is durable
/// then, but its entry in the directory is not yet.
fn back_up_file<S: Filesystem, D: Filesystem>(
    from: &S,
    to: &D,
    path: &str,
) -> Result<BackupFileEntry, BackupError> {
    let (_, name) = split_path(path);
    let file = from.open(name).map_err(io_err)?;
    let mut len = file.len().map_err(io_err)?;
    if parse_segment_file_name(name).is_some() {
        // A log reserves space for its next records, up to the size of a segment. It is full of zeros, and no log needs it
        // when it is opened.
        let end = last_nonzero_end(&file, 0, len).map_err(io_err)?;
        len = len.min(end.saturating_add(KEPT_ZEROS));
    }
    let copy = to.create_new(name).map_err(write_err)?;
    let crc32c = read_in_pieces(&file, len, |piece, at| {
        copy.write_all_at(piece, at).map_err(write_err)
    })?;
    copy.sync_all().map_err(write_err)?;
    Ok(BackupFileEntry {
        rel_path: path.to_string(),
        crc32c,
        len,
    })
}

/// Captures the consistency self-check fields (the durable range, the cursor count, the DLQ depth)
/// from a STOPPED data dir, the same read-only reads `verify` performs. Because the broker is stopped
/// and the caller holds the exclusive lock, these are settled values: the snapshot they describe is a
/// single consistent point (no cursor can be past this head, no DLQ entry can dangle). Returns the
/// four fields; on a freshly-empty or unopenable-as-a-log dir the durable range is `(0, 0)` (an empty
/// log is a valid point). Fails if the broker would refuse to start with one of the logs in the directory.
fn capture_consistency_fields<F: Filesystem + Clone>(
    fs: &F,
) -> Result<(u64, u64, usize, usize), BackupError> {
    // The default-stream durable range, read-only. An empty/fresh dir opens as an empty log (range
    // 0..0); a structurally-corrupt dir surfaces its typed error here, refusing to back up a dir that
    // does not even open (fail-closed: a backup of an unreadable dir would be useless).
    let reader = OfflineReader::open(fs.clone())?;
    let earliest_retained = reader.earliest_retained().get();
    let durable_head = reader.durable_head().get();
    // Nobody has accepted new damage yet, so the backup must not take the place of an intact one.
    reader.refuse_new_damage()?;
    let mut dlq_records = 0;
    for (path, fs) in find_logs(fs.clone())? {
        if path.is_empty() {
            continue;
        }
        let checked = OfflineReader::open(fs).and_then(|reader| {
            reader.refuse_new_damage()?;
            Ok(reader.intact_records())
        });
        let is_dlq = path == DLQ_SUBDIR;
        let records = checked.map_err(|error| BackupError::Log { path, error })?;
        if is_dlq {
            dlq_records = usize::try_from(records).unwrap_or(usize::MAX);
        }
    }
    let cursors = cursor_checkpoint_names(fs).map_err(io_err)?.len();
    Ok((earliest_retained, durable_head, cursors, dlq_records))
}

/// Serializes the manifest payload: a magic + version header, the captured durable offsets / cursor /
/// DLQ counts (the consistency self-check), then one line per captured file (`crc32c len rel_path`).
/// A line-oriented, std-only grammar (no serde, no new dep) whose every field is ASCII; the `rel_path`
/// is the last field so a `/` in it (a nested file) is unambiguous (the first two fields never contain
/// a space). The reader splits the first two fields off and takes the rest verbatim as the path.
fn encode_manifest(
    files: &[BackupFileEntry],
    earliest_retained: u64,
    durable_head: u64,
    cursors: usize,
    dlq_records: usize,
) -> Vec<u8> {
    use std::fmt::Write as _;
    let mut s = String::new();
    // Header: magic + format version, then the self-check fields. A writeln into a String is infallible.
    let _ = writeln!(s, "{BACKUP_MAGIC} {BACKUP_FORMAT_VERSION}");
    let _ = writeln!(
        s,
        "range {earliest_retained} {durable_head} cursors {cursors} dlq {dlq_records}"
    );
    let _ = writeln!(s, "files {}", files.len());
    for e in files {
        // `crc len rel_path`: the two numeric fields are space-free, so the path (which may contain a
        // `/`) is the unambiguous remainder of the line. A path never contains a newline (a filesystem
        // name component cannot), so one entry is exactly one line.
        let _ = writeln!(s, "{} {} {}", e.crc32c, e.len, e.rel_path);
    }
    s.into_bytes()
}

/// The decoded manifest: the format version, the four self-check fields, and the per-file entries.
struct DecodedManifest {
    version: u32,
    earliest_retained: u64,
    durable_head: u64,
    cursors: usize,
    dlq_records: usize,
    files: Vec<BackupFileEntry>,
}

/// Parses a manifest payload, returning a typed [`BackupError`] for anything that is not a well-formed
/// IronBus backup manifest (wrong magic, a malformed header, a bad file line, or a file-count
/// mismatch). It does NOT yet check the format version against this build's support — the caller does
/// that — so this is a pure grammar check that fail-closes on any structural problem.
fn decode_manifest(payload: &[u8]) -> Result<DecodedManifest, BackupError> {
    let text = std::str::from_utf8(payload)
        .map_err(|_| BackupError::InvalidManifest("manifest is not valid UTF-8".to_string()))?;
    let mut lines = text.lines();

    // Header line: `IBBKP <version>`.
    let header = lines
        .next()
        .ok_or_else(|| BackupError::InvalidManifest("empty manifest".to_string()))?;
    let mut hp = header.split(' ');
    if hp.next() != Some(BACKUP_MAGIC) {
        return Err(BackupError::InvalidManifest(
            "missing IronBus backup magic".to_string(),
        ));
    }
    let version: u32 = hp
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| BackupError::InvalidManifest("malformed format version".to_string()))?;

    // Self-check line: `range <earliest> <head> cursors <n> dlq <n>`.
    let range_line = lines
        .next()
        .ok_or_else(|| BackupError::InvalidManifest("missing range line".to_string()))?;
    // `range <earliest> <head> cursors <n> dlq <n>` — 7 space-delimited tokens.
    let rp: Vec<&str> = range_line.split(' ').collect();
    let bad_range = || BackupError::InvalidManifest("malformed range line".to_string());
    if rp.len() != 7 || rp[0] != "range" || rp[3] != "cursors" || rp[5] != "dlq" {
        return Err(bad_range());
    }
    let earliest_retained: u64 = rp[1].parse().map_err(|_| bad_range())?;
    let durable_head: u64 = rp[2].parse().map_err(|_| bad_range())?;
    let cursors: usize = rp[4].parse().map_err(|_| bad_range())?;
    let dlq_records: usize = rp[6].parse().map_err(|_| bad_range())?;

    // File-count line: `files <n>`.
    let files_line = lines
        .next()
        .ok_or_else(|| BackupError::InvalidManifest("missing files line".to_string()))?;
    let declared: usize = files_line
        .strip_prefix("files ")
        .and_then(|n| n.parse().ok())
        .ok_or_else(|| BackupError::InvalidManifest("malformed files line".to_string()))?;

    // One entry per remaining line: `<crc> <len> <rel_path>`.
    let mut files = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(3, ' ');
        let crc32c: u32 = parts
            .next()
            .and_then(|c| c.parse().ok())
            .ok_or_else(|| BackupError::InvalidManifest("malformed file CRC".to_string()))?;
        let len: u64 = parts
            .next()
            .and_then(|l| l.parse().ok())
            .ok_or_else(|| BackupError::InvalidManifest("malformed file length".to_string()))?;
        let rel_path = parts
            .next()
            .ok_or_else(|| BackupError::InvalidManifest("missing file path".to_string()))?
            .to_string();
        files.push(BackupFileEntry {
            rel_path,
            crc32c,
            len,
        });
    }
    if files.len() != declared {
        return Err(BackupError::InvalidManifest(format!(
            "manifest declares {declared} files but lists {}",
            files.len()
        )));
    }
    Ok(DecodedManifest {
        version,
        earliest_retained,
        durable_head,
        cursors,
        dlq_records,
        files,
    })
}

/// Writes `bytes` to a fresh file `name` under `fs`, creating it, fsyncing its content, and fsyncing
/// the directory so the new entry is crash-durable — the same write-then-dir-sync discipline the
/// segment/checkpoint writers use. `create_new` is used so that it can never silently clobber a file.
fn write_durable_file<F: Filesystem>(fs: &F, name: &str, bytes: &[u8]) -> io::Result<()> {
    let file = fs.create_new(name)?;
    file.write_all_at(bytes, 0)?;
    file.sync_all()?;
    fs.sync_dir()
}

/// Reads the manifest of a backup. One that is missing or foreign, or that a newer version has written, is refused.
fn read_manifest<B: Filesystem>(backup: &B) -> Result<DecodedManifest, BackupError> {
    if !backup.exists(BACKUP_MANIFEST_FILE).map_err(io_err)? {
        return Err(BackupError::InvalidManifest(
            "no MANIFEST at the backup root".to_string(),
        ));
    }
    let file = backup.open(BACKUP_MANIFEST_FILE).map_err(io_err)?;
    let len = usize::try_from(file.len().map_err(io_err)?)
        .map_err(|_| BackupError::InvalidManifest("manifest too large".to_string()))?;
    let mut bytes = vec![0; len];
    file.read_exact_at(&mut bytes, 0).map_err(io_err)?;
    let manifest = decode_manifest(&bytes)?;
    if manifest.version > BACKUP_FORMAT_VERSION {
        return Err(BackupError::IncompatibleVersion {
            found: manifest.version,
            supported: BACKUP_FORMAT_VERSION,
        });
    }
    Ok(manifest)
}

/// Opens the file `path` of a backup. `None` if it is not there.
fn open_captured<B: Filesystem + Clone>(data: &B, path: &str) -> io::Result<Option<B::File>> {
    let (dirs, name) = split_path(path);
    let mut dir = data.clone();
    for name in dirs.split('/').filter(|name| !name.is_empty()) {
        if !dir.subdir_exists(name)? {
            return Ok(None);
        }
        dir = dir.subdir(name)?;
    }
    if dir.exists(name)? {
        dir.open(name).map(Some)
    } else {
        Ok(None)
    }
}

/// Reads a file of a backup, gives it to `take` in pieces, each with its position, and checks that it is what the manifest
/// says.
fn read_captured<B: Filesystem + Clone>(
    data: &B,
    entry: &BackupFileEntry,
    take: impl FnMut(&[u8], u64) -> Result<(), BackupError>,
) -> Result<(), BackupError> {
    let path = &entry.rel_path;
    let Some(file) = open_captured(data, path).map_err(io_err)? else {
        return Err(BackupError::CorruptBackup(format!(
            "file {path} listed in the manifest is missing from the backup"
        )));
    };
    let len = file.len().map_err(io_err)?;
    if len != entry.len {
        return Err(BackupError::CorruptBackup(format!(
            "file {path} has length {len}, manifest says {}",
            entry.len
        )));
    }
    let crc32c = read_in_pieces(&file, len, take)?;
    if crc32c != entry.crc32c {
        return Err(BackupError::CorruptBackup(format!(
            "file {path} failed CRC check (got {crc32c:#010x}, manifest {:#010x})",
            entry.crc32c
        )));
    }
    Ok(())
}

/// Copies files of a backup, which are all of the same directory, to where they belong below `target`. All of it is durable
/// when this returns.
fn restore_files<B: Filesystem + Clone, D: Filesystem + Clone>(
    data: &B,
    target: &D,
    files: &[&BackupFileEntry],
) -> Result<(), BackupError> {
    let Some(first) = files.first() else {
        return Ok(());
    };
    let dir = dir_at(target, split_path(&first.rel_path).0).map_err(write_err)?;
    for entry in files {
        let (_, name) = split_path(&entry.rel_path);
        let file = dir.create_new(name).map_err(write_err)?;
        read_captured(data, entry, |piece, at| {
            file.write_all_at(piece, at).map_err(write_err)
        })?;
        file.sync_all().map_err(write_err)?;
    }
    dir.sync_dir().map_err(write_err)
}

/// Takes a POINT-CONSISTENT snapshot of a STOPPED broker's data directory (#607): the log + the
/// consumer cursors + the DLQ (and every other durable artifact) captured together at ONE logical
/// point. The broker MUST be STOPPED and the caller MUST hold the exclusive data-dir lock — that is
/// what makes the on-disk state a consistent point (the writer's checkpoints are settled), so the
/// capture reads all artifacts under one quiescent image and a restore of it cannot reintroduce
/// divergence (a cursor past the head, a dangling DLQ ref).
///
/// `src` is the data-dir filesystem; `dst` is the (empty) backup-tree filesystem. The backup is a
/// DIRECTORY TREE (no tar, no new dep): the source tree is copied verbatim under `dst`'s
/// [`BACKUP_DATA_SUBDIR`] (`data/`), and a [`BACKUP_MANIFEST_FILE`] (`MANIFEST`) at `dst`'s root
/// records the format version, a CRC32C + length of every captured file, and the captured durable
/// offsets / cursor / DLQ counts (the consistency self-check a restore re-validates). The CLI `LOCK`
/// file is excluded (it is a transient advisory lock, not storage state).
///
/// The space that a log reserves for its next records is left out. The files are copied in pieces, so it does not matter for
/// the memory how much data there is.
///
/// # Errors
/// [`BackupError::BackupExists`] if there already is a backup in `dst`. [`BackupError::Storage`] for a source that cannot be
/// read, or that does not even open as a log, because a backup of it would be useless. The same goes for one that a restore
/// has left unfinished. [`BackupError::Write`] if the backup cannot be written; it has no manifest then.
pub fn snapshot_data_dir<S, D>(src: &S, dst: &D) -> Result<BackupOutcome, BackupError>
where
    S: Filesystem + Clone,
    D: Filesystem + Clone,
{
    if dst.exists(BACKUP_MANIFEST_FILE).map_err(io_err)?
        || dst.subdir_exists(BACKUP_DATA_SUBDIR).map_err(io_err)?
    {
        return Err(BackupError::BackupExists);
    }
    check_layout_marker(src)?;
    // The consistency self-check fields, read under the quiescent (stopped + locked) image. These also
    // validate the source opens as a log: a corrupt source is refused here before anything is written.
    let (earliest_retained, durable_head, cursors, dlq_records) = capture_consistency_fields(src)?;

    // The whole list first, because the backup can be somewhere below the data directory.
    let mut paths = Vec::new();
    list_tree(src, "", &mut paths).map_err(io_err)?;
    let data = dst.subdir(BACKUP_DATA_SUBDIR).map_err(write_err)?;
    let mut entries = Vec::with_capacity(paths.len());
    for paths in paths.chunk_by(|a, b| split_path(a).0 == split_path(b).0) {
        let (dir, _) = split_path(&paths[0]);
        let from = dir_at(src, dir).map_err(io_err)?;
        let to = dir_at(&data, dir).map_err(write_err)?;
        for path in paths {
            entries.push(back_up_file(&from, &to, path)?);
        }
        to.sync_dir().map_err(write_err)?;
    }

    // Write the manifest LAST (after every captured file is durable), so a crash mid-backup leaves a
    // backup with no manifest — which a restore rejects as invalid (fail-closed), never a manifest
    // that promises files not yet on disk.
    let manifest = encode_manifest(
        &entries,
        earliest_retained,
        durable_head,
        cursors,
        dlq_records,
    );
    write_durable_file(dst, BACKUP_MANIFEST_FILE, &manifest).map_err(write_err)?;

    Ok(BackupOutcome {
        files: entries.len(),
        bytes: entries.iter().map(|entry| entry.len).sum(),
        durable_head,
        earliest_retained,
        cursors,
        dlq_records,
    })
}

/// A backup of which every file is there and as the manifest says.
pub struct CheckedBackup<B> {
    /// The directory with the files.
    data: B,
    manifest: DecodedManifest,
}

impl<B: Filesystem + Clone> CheckedBackup<B> {
    /// Reads the whole backup, and checks it.
    ///
    /// # Errors
    /// As those of [`restore_data_dir`] about the backup.
    pub fn open(backup: &B) -> Result<CheckedBackup<B>, BackupError> {
        Self::check(backup, read_manifest(backup)?)
    }

    fn check(backup: &B, manifest: DecodedManifest) -> Result<CheckedBackup<B>, BackupError> {
        let data = if backup.subdir_exists(BACKUP_DATA_SUBDIR).map_err(io_err)? {
            backup.subdir(BACKUP_DATA_SUBDIR).map_err(io_err)?
        } else if manifest.files.is_empty() {
            // A backup of an empty data directory may be without the directory for the files.
            backup.clone()
        } else {
            return Err(BackupError::CorruptBackup(
                "manifest lists files but the backup has no data/ subtree".to_string(),
            ));
        };
        check_layout_marker(&data)?;
        for entry in &manifest.files {
            read_captured(&data, entry, |_, _| Ok(()))?;
        }
        Ok(CheckedBackup { data, manifest })
    }

    /// Makes `target` a data directory with exactly the files of the backup. Whatever else is there gets deleted, except the lock.
    ///
    /// # Errors
    /// [`BackupError::Write`], or an error of the backup if somebody has changed it since. The target cannot be used then.
    pub fn restore_to<D: Filesystem + Clone>(
        &self,
        target: &D,
    ) -> Result<RestoreOutcome, BackupError> {
        // From here on, a broker refuses the target until it is complete. Otherwise, it would start with whatever is there if
        // the restore is interrupted, and nobody would notice what is missing.
        mark_unfinished_restore(target).map_err(BackupError::Write)?;
        let stays = |name: &str| name == LOCK_FILE_NAME || name == LAYOUT_MARKER_FILE;
        clear_dir(target, &stays).map_err(write_err)?;

        // The files are not in memory any more since they were checked, so this checks them again.
        let manifest = &self.manifest;
        let (marker, files): (Vec<_>, Vec<_>) = manifest
            .files
            .iter()
            .partition(|entry| entry.rel_path == LAYOUT_MARKER_FILE);
        let is_same_dir = |a: &&BackupFileEntry, b: &&BackupFileEntry| {
            split_path(&a.rel_path).0 == split_path(&b.rel_path).0
        };
        for files in files.chunk_by(is_same_dir) {
            restore_files(&self.data, target, files)?;
        }

        // Everything is there and durable, so the marker of the backup takes the place of the other one. The target is good
        // without any, too, because the broker then writes a new one.
        target.remove(LAYOUT_MARKER_FILE).map_err(write_err)?;
        target.sync_dir().map_err(write_err)?;
        restore_files(&self.data, target, &marker)?;

        Ok(RestoreOutcome {
            files: manifest.files.len(),
            bytes: manifest.files.iter().map(|entry| entry.len).sum(),
            durable_head: manifest.durable_head,
            earliest_retained: manifest.earliest_retained,
            cursors: manifest.cursors,
            dlq_records: manifest.dlq_records,
        })
    }
}

/// Validates a backup and MATERIALIZES a data directory from it (#607), fail-closed. The backup is
/// validated WHOLE before a single byte is written to `dst`: the manifest must be a well-formed
/// IronBus backup manifest of a supported format version, and EVERY listed file must be present in the
/// backup with bytes whose CRC32C + length match the manifest. A corrupt, truncated, incomplete, or
/// wrong-version backup is REJECTED (a typed [`BackupError`]) with NOTHING written, so a restore is
/// never partial.
///
/// `backup` is the backup-tree filesystem; `dst` is the target data-dir filesystem. The target must be
/// EMPTY unless `force` is set: a restore refuses to clobber a non-empty data dir without an explicit
/// `--force` ([`BackupError::TargetNotEmpty`]). With `force`, an existing target is CLEARED first (its
/// files and subtrees removed) so the restored tree is exactly the backup's, never a merge.
///
/// If it is interrupted after that, no broker starts with the incomplete target
/// ([`UNFINISHED_RESTORE`](crate::layout::UNFINISHED_RESTORE)). Running it again with `force` completes it.
///
/// The files are copied in pieces, so it does not matter for the memory how much data there is. `dst` must not be a directory
/// above `backup` or below it, because the backup would be cleared with it.
///
/// After this returns the target holds a byte-faithful copy of the captured data dir, so it PASSES
/// `verify` (point-consistent: every cursor ≤ the log head, every DLQ entry resolvable) and a broker
/// resumes from the restored cursors exactly as it would from the source.
///
/// # Errors
/// [`BackupError::InvalidManifest`] / [`BackupError::IncompatibleVersion`] / [`BackupError::CorruptBackup`]
/// for an untrustworthy backup (fail-closed, nothing written); [`BackupError::TargetNotEmpty`] if the
/// target is non-empty without `force`; [`BackupError::Storage`] if the backup cannot be read, or if a newer version of the
/// broker has written its data directory; [`BackupError::Write`] if the target cannot be written.
pub fn restore_data_dir<B, D>(
    backup: &B,
    dst: &D,
    force: bool,
) -> Result<RestoreOutcome, BackupError>
where
    B: Filesystem + Clone,
    D: Filesystem + Clone,
{
    let manifest = read_manifest(backup)?;
    check_target(dst, force)?;
    // Before anything is written, so nothing is lost if the backup is damaged.
    CheckedBackup::check(backup, manifest)?.restore_to(dst)
}

/// Refuses a directory with something in it as the target of a restore, unless `force` is set. A lock does not count: whoever
/// restores something has one there.
///
/// # Errors
/// [`BackupError::TargetNotEmpty`], or [`BackupError::Storage`] if the directory cannot be read.
pub fn check_target<D: Filesystem>(target: &D, force: bool) -> Result<(), BackupError> {
    match non_lock_entries(target)?.len() {
        0 => Ok(()),
        _ if force => Ok(()),
        count => Err(BackupError::TargetNotEmpty(count)),
    }
}

/// Lists a data dir's entries (files + subdirs) at the ROOT, EXCLUDING the CLI `LOCK` file — the
/// content a restore's emptiness check considers. The lock is the CLI's own advisory-lock file (it
/// holds the restore lock on the target), not data; an otherwise-empty dir that holds only `LOCK` is
/// "empty" for the purpose of a clobber check.
fn non_lock_entries<F: Filesystem>(fs: &F) -> Result<Vec<String>, BackupError> {
    let mut out: Vec<String> = fs
        .list()
        .map_err(io_err)?
        .into_iter()
        .filter(|n| n != LOCK_FILE_NAME)
        .collect();
    out.extend(fs.list_subdirs().map_err(io_err)?);
    Ok(out)
}

/// Deletes everything in the directory `fs`, except the files and directories in it that `stays` returns `true` for, and makes
/// that durable. Any other directory only stays if there is something in it that is neither a file nor a directory.
///
/// # Errors
/// An error of the disk. Then some of it can still be there.
pub fn clear_dir<F: Filesystem>(fs: &F, stays: &dyn Fn(&str) -> bool) -> std::io::Result<()> {
    for dir in fs.list_subdirs()? {
        if stays(&dir) {
            continue;
        }
        clear_dir(&fs.subdir(&dir)?, &|_| false)?;
        // The broker takes an empty directory for a stream without records.
        let _ = fs.remove_subdir(&dir);
    }
    for name in fs.list()? {
        if !stays(&name) {
            fs.remove(&name)?;
        }
    }
    fs.sync_dir()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dead_letter_tools::{DeadLetterPlace, MessageTime};
    use crate::dlq::{read_dlq_entries, DlqSink};
    use crate::fault::FaultFs;
    use crate::fs::InMemoryFs;
    use crate::log::Append;
    use crate::naming::segment_file_name;
    use crate::segment::OwnedRecord;
    use bytes::Bytes;
    use ironbus_core::clock::ManualClock;
    use ironbus_core::codec::BodyChecksums;
    use ironbus_core::producer_mark::ProducerMark;
    use ironbus_core::producer_seq::SeqDecision;
    use ironbus_core::types::RecordFlags;
    use ironbus_core::types::Seq;

    fn cfg() -> LogConfig {
        LogConfig::default()
    }

    /// Appends `n` records to a fresh main log and returns the filesystem holding it, synced.
    fn log_with(n: u64) -> InMemoryFs {
        let mut log = Log::open(InMemoryFs::new(), ManualClock::new(), cfg()).unwrap();
        for i in 0..n {
            log.append(&Append {
                timestamp_ms: i,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &[u8::try_from(i % 256).unwrap(); 8],
            })
            .unwrap();
        }
        log.sync().unwrap();
        log.into_filesystem()
    }

    /// Creates a stream with the tools for a stopped broker.
    fn create<F: Filesystem + Clone>(
        fs: &F,
        stream: &str,
        layout: StreamLayout,
    ) -> Result<Option<StreamLayout>, StorageError> {
        let (clock, at_rest) = (ManualClock::new(), AtRestCrypto::default());
        create_stream(fs, clock, cfg(), &at_rest, stream, layout)
    }

    /// What a start of the broker finds of the stream `orders`.
    fn found<F: Filesystem + Clone>(fs: &F) -> Option<StreamLayout> {
        let logs = StreamLog::all(fs).unwrap();
        let logs: Vec<_> = logs.iter().filter(|log| log.stream() == "orders").collect();
        let parts = StreamLayout::of_parts(fs, "orders").unwrap();
        if parts.is_none() && !logs.is_empty() {
            assert_eq!(logs, [&StreamLog::Named("orders".to_string())]);
            return Some(StreamLayout::Single);
        }
        parts
    }

    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_stream_gets_the_layout_that_is_wanted() {
        let layouts = [
            StreamLayout::Single,
            StreamLayout::Partitions(2),
            StreamLayout::Partitions(5),
            StreamLayout::Levels(2),
            StreamLayout::Levels(256),
        ];
        for wanted in layouts {
            let fs = InMemoryFs::new();
            assert_eq!(create(&fs, "orders", wanted).unwrap(), None);
            let logs = StreamLog::with_ranges(&fs, &AtRestCrypto::default(), Some("orders"), None);
            let logs = logs.unwrap();
            let count = match wanted {
                StreamLayout::Single => 1,
                StreamLayout::Partitions(count) | StreamLayout::Levels(count) => count,
            };
            assert_eq!(logs.len(), count as usize, "{wanted:?}");
            assert!(logs.iter().all(|(_, range)| range.is_ok()), "{wanted:?}");
            // That is on the disk now, and nobody can change it.
            fs.simulate_power_loss();
            for other in layouts {
                assert_eq!(
                    create(&fs, "orders", other).unwrap(),
                    Some(wanted),
                    "{other:?}"
                );
                assert_eq!(found(&fs), Some(wanted), "{other:?}");
            }
        }
    }

    #[test]
    fn no_stream_gets_an_impossible_number_of_parts() {
        let fs = InMemoryFs::new();
        for (wrong, expected) in [
            (StreamLayout::Partitions(0), "2 to 4096 partitions, not 0"),
            (StreamLayout::Partitions(1), "2 to 4096 partitions, not 1"),
            (
                StreamLayout::Partitions(4_097),
                "2 to 4096 partitions, not 4097",
            ),
            (StreamLayout::Levels(1), "2 to 256 priority levels, not 1"),
            (
                StreamLayout::Levels(257),
                "2 to 256 priority levels, not 257",
            ),
        ] {
            let error = create(&fs, "orders", wrong).unwrap_err().to_string();
            assert!(error.contains(expected), "{error}");
        }
        assert!(fs.list().unwrap().is_empty() && fs.list_subdirs().unwrap().is_empty());
    }

    /// Whatever goes wrong: afterwards, there is no such stream, or the one that was wanted.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn a_stream_is_never_created_with_fewer_parts() {
        for wanted in [StreamLayout::Partitions(3), StreamLayout::Levels(3)] {
            let (fs, control) = FaultFs::new(InMemoryFs::new());
            create(&fs, "orders", wanted).unwrap();
            let steps = control.change_count();
            assert!(steps > 10, "{steps}");
            for step in 1..=steps {
                // One step fails, and the next ones work again.
                let (fs, control) = FaultFs::new(InMemoryFs::new());
                control.fail_change_on(step);
                let created = create(&fs, "orders", wanted);
                let expected = created.is_ok().then_some(wanted);
                assert_eq!(found(&fs), expected, "{wanted:?}, step {step}");
                assert_eq!(
                    create(&fs, "orders", wanted).unwrap(),
                    expected,
                    "{wanted:?}, step {step}"
                );

                // The command is killed at this step.
                let disk = InMemoryFs::new();
                let (fs, control) = FaultFs::new(disk.clone());
                control.stop_after(step);
                let _ = create(&fs, "orders", wanted);
                let left = found(&disk);
                assert!(
                    left.is_none() || left == Some(wanted),
                    "{left:?}, step {step}"
                );
                assert_eq!(
                    create(&disk, "orders", wanted).unwrap(),
                    left,
                    "step {step}"
                );
            }
        }
    }

    /// Resets a group of the default stream.
    fn reset(
        fs: &InMemoryFs,
        group: &str,
        target: ResetTarget,
    ) -> Result<ResetOutcome, AdminError> {
        reset_consumer(fs, &StreamLog::Default, &range_of(fs, ""), group, target)
    }

    /// The messages that a stream has in its only log.
    fn range_of(fs: &InMemoryFs, stream: &str) -> LogRange {
        let mut logs =
            StreamLog::with_ranges(fs, &AtRestCrypto::default(), Some(stream), None).unwrap();
        assert_eq!(logs.len(), 1);
        logs.remove(0).1.unwrap()
    }

    /// Reads back every durable main-log record across the directory, in order.
    fn main_records(fs: &InMemoryFs) -> Vec<OwnedRecord> {
        let reader = OfflineReader::open(fs.clone()).unwrap();
        let mut out = Vec::new();
        for &id in reader.segment_ids() {
            out.extend(reader.read_segment(id).unwrap());
        }
        out
    }

    fn source_record(offset: u64, key: &[u8], headers: &[u8], payload: &[u8]) -> OwnedRecord {
        OwnedRecord {
            offset: Offset::new(offset),
            seq: Seq::new(offset),
            timestamp_ms: 1000 + offset,
            flags: RecordFlags::EMPTY,
            key: Bytes::copy_from_slice(key),
            headers: Bytes::copy_from_slice(headers),
            payload: Bytes::copy_from_slice(payload),
            name: Bytes::new(),
            producer: Bytes::new(),
        }
    }

    /// Builds a data directory whose DLQ sink holds `poison` dead-lettered records (with a small
    /// existing main log), returning the filesystem.
    fn dir_with_dlq(main: u64, poison: u64) -> InMemoryFs {
        let fs = log_with(main);
        let mut sink = DlqSink::open(&fs, ManualClock::new(), cfg()).unwrap();
        for i in 0..poison {
            let src = source_record(100 + i, b"k", b"hdr", format!("poison-{i}").as_bytes());
            sink.append_poison("orders", &src, 6).unwrap();
        }
        fs
    }

    // --- consumer reset ---

    #[test]
    fn reset_to_an_explicit_offset_rewrites_the_cursor_the_broker_resumes_from() {
        let fs = log_with(10);
        let outcome = reset(&fs, "orders", ResetTarget::Offset(4)).unwrap();
        assert_eq!(outcome.committed, 4);
        assert_eq!(outcome.previous_committed, None);
        assert_eq!(outcome.earliest_retained, 0);
        assert_eq!(outcome.head, 10);

        // The written file is exactly a broker cursor checkpoint: dual-slot CRC checkpoint wrapping
        // an AckCursor snapshot whose committed watermark is 4.
        let name = cursor_checkpoint_name("orders");
        let (_, recovered) = Checkpoint::open(fs.open(&name).unwrap()).unwrap();
        let payload = recovered.into_option().expect("a cursor was written");
        let cursor = AckCursor::decode_snapshot(&payload).expect("the broker codec decodes it");
        assert_eq!(cursor.committed(), Offset::new(4));
        assert!(
            cursor.ahead_ranges().is_empty(),
            "a reset has no acked-ahead set"
        );
    }

    #[test]
    fn reset_earliest_and_latest_resolve_to_the_range_ends() {
        let fs = log_with(7);
        let earliest = reset(&fs, "g", ResetTarget::Earliest).unwrap();
        assert_eq!(earliest.committed, 0);
        let latest = reset(&fs, "g", ResetTarget::Latest).unwrap();
        assert_eq!(latest.committed, 7, "latest is the durable head");
        // The second reset reports the first as the previous committed value.
        assert_eq!(latest.previous_committed, Some(0));
    }

    #[test]
    fn reset_to_the_head_is_in_range_and_accepted() {
        // The head is INCLUSIVE for a reset (commit-past-everything == caught up).
        let fs = log_with(5);
        let outcome = reset(&fs, "g", ResetTarget::Offset(5)).unwrap();
        assert_eq!(outcome.committed, 5);
    }

    #[test]
    fn reset_past_the_head_is_rejected_out_of_range() {
        let fs = log_with(5);
        let err = reset(&fs, "g", ResetTarget::Offset(6)).unwrap_err();
        match err {
            AdminError::OutOfRange {
                requested,
                earliest_retained,
                head,
            } => {
                assert_eq!((requested, earliest_retained, head), (6, 0, 5));
            }
            other => panic!("expected OutOfRange, got {other:?}"),
        }
    }

    /// The first messages of a log can be deleted already.
    #[test]
    fn reset_before_the_oldest_message_is_rejected_out_of_range() {
        let fs = log_with(5);
        let range = LogRange {
            earliest_retained: 3,
            ..range_of(&fs, "")
        };
        let reset = |target| {
            let outcome = reset_consumer(&fs, &StreamLog::Default, &range, "g", target);
            outcome.map(|outcome| outcome.committed)
        };
        let refused = reset(ResetTarget::Offset(2)).unwrap_err();
        let is_expected = matches!(
            refused,
            AdminError::OutOfRange {
                requested: 2,
                earliest_retained: 3,
                head: 5
            }
        );
        assert!(is_expected, "{refused}");
        assert_eq!(reset(ResetTarget::Offset(3)).unwrap(), 3);
        assert_eq!(reset(ResetTarget::Earliest).unwrap(), 3);
    }

    #[test]
    fn cursors_of_reports_in_range_and_out_of_range_read_only() {
        // The read-only `ironbus verify` cursor pass: it enumerates every cursor, decodes the
        // committed watermark with the broker's codec, and flags one out of the durable range.
        let fs = log_with(5); // durable range [0, 5]

        // A VALID cursor (in range) via the real reset path.
        reset(&fs, "good", ResetTarget::Offset(3)).unwrap();
        // An OUT-OF-RANGE cursor: write a committed offset past the head directly (bypassing the
        // clamp), the cursor-vs-log mismatch verify must catch.
        let name = cursor_checkpoint_name("bad");
        let file = fs.create_new(&name).unwrap();
        fs.sync_dir().unwrap();
        let (mut ckpt, _) = Checkpoint::open(file).unwrap();
        let mut payload = Vec::new();
        AckCursor::resume(Offset::new(99)).encode_snapshot(&mut payload);
        ckpt.write(&payload).unwrap();

        // Snapshot the cursor files to prove cursors_of mutates nothing.
        let good_before = fs.open(&cursor_checkpoint_name("good")).unwrap();
        let bad_before = fs.open(&name).unwrap();
        let good_bytes_before = read_all(&good_before);
        let bad_bytes_before = read_all(&bad_before);

        let statuses = cursors_of(&fs, &range_of(&fs, "")).unwrap();
        let status = |group: &str| {
            let status = statuses.iter().find(|c| c.group == group).unwrap();
            (
                status.committed,
                status.lag,
                status.in_range,
                status.is_past_end,
            )
        };
        assert_eq!(status("good"), (3, 2, true, false));
        assert_eq!(
            status("bad"),
            (99, 0, false, true),
            "a cursor past the head is an out-of-range mismatch"
        );

        // READ-ONLY: the cursor files are byte-for-byte unchanged.
        assert_eq!(
            read_all(&fs.open(&cursor_checkpoint_name("good")).unwrap()),
            good_bytes_before
        );
        assert_eq!(read_all(&fs.open(&name).unwrap()), bad_bytes_before);
    }

    /// A damaged checkpoint must not look like a group that never existed (#1206).
    #[test]
    fn an_unreadable_cursor_is_not_just_left_out() {
        const SLOT: u64 = 78;
        let fs = log_with(5);
        let write = |group: &str, payloads: &[&[u8]]| {
            let file = fs.create_new(&cursor_checkpoint_name(group)).unwrap();
            let (mut checkpoint, _) = Checkpoint::open(file).unwrap();
            for payload in payloads {
                checkpoint.write(payload).unwrap();
            }
        };
        let flip = |group: &str, slot: u64| {
            let file = fs.open(&cursor_checkpoint_name(group)).unwrap();
            assert_eq!(file.len().unwrap(), 2 * SLOT);
            let mut byte = [0];
            file.read_exact_at(&mut byte, slot * SLOT + 10).unwrap();
            file.write_all_at(&[byte[0] ^ 1], slot * SLOT + 10).unwrap();
        };
        let snapshot = |offset| {
            let mut payload = Vec::new();
            AckCursor::resume(Offset::new(offset)).encode_snapshot(&mut payload);
            payload
        };
        // The first write goes to the second slot.
        let two = [&snapshot(2)[..], &snapshot(3)[..]];
        for group in ["", "damaged"] {
            write(group, &two);
            flip(group, 0);
            flip(group, 1);
        }
        write("newest-damaged", &two);
        flip("newest-damaged", 0);
        write("oldest-damaged", &two);
        flip("oldest-damaged", 1);
        write("first-write-torn", &two[..1]);
        flip("first-write-torn", 1);
        write("never-written", &[]);
        let reserved = fs.create_new(&cursor_checkpoint_name("reserved"));
        let (mut checkpoint, _): (Checkpoint<_>, _) = Checkpoint::open(reserved.unwrap()).unwrap();
        checkpoint.reserve();
        // The files in memory only note what is reserved.
        let reserved = fs.open(&cursor_checkpoint_name("reserved")).unwrap();
        reserved.set_len(reserved.preallocated_to()).unwrap();
        assert_eq!(reserved.len().unwrap(), 2 * SLOT);
        let mut newer = snapshot(2);
        newer[0] += 1;
        write("newer-version", &[&newer]);
        write("oldest-version", &[&4u64.to_le_bytes()]);
        write("too-short", &[b"short"]);

        let found = unreadable_cursors(&fs).unwrap();
        let mut found: Vec<_> = found
            .iter()
            .map(|cursor| (cursor.group.as_str(), cursor.is_damaged))
            .collect();
        found.sort_unstable();
        let expected = [
            ("", true),
            ("damaged", true),
            ("first-write-torn", false),
            ("newer-version", true),
            ("too-short", true),
        ];
        assert_eq!(found, expected);
        let expected = [
            ("newest-damaged".to_string(), 2),
            ("oldest-damaged".to_string(), 3),
            ("oldest-version".to_string(), 4),
        ];
        assert_eq!(cursor_map(&fs), expected);

        // An operator who knows where the group was can put it there again.
        let reset = reset(&fs, "damaged", ResetTarget::Offset(3)).unwrap();
        assert_eq!((reset.previous_committed, reset.committed), (None, 3));
        let found = unreadable_cursors(&fs).unwrap();
        assert!(found.iter().all(|cursor| cursor.group != "damaged"));
        assert!(cursor_map(&fs).contains(&("damaged".to_string(), 3)));
    }

    /// Reads a whole file's bytes (a test helper for the read-only assertions above).
    fn read_all<R: crate::io::RandomAccessFile>(f: &R) -> Vec<u8> {
        let len = f.len().unwrap();
        let mut buf = vec![0u8; usize::try_from(len).unwrap()];
        f.read_exact_at(&mut buf, 0).unwrap();
        buf
    }

    #[test]
    fn reset_to_an_invalid_group_name_is_rejected_before_any_write() {
        // A name the broker would never resume (non-graphic byte) is refused, so the reset never
        // writes a cursor the engine's group discovery silently skips. The empty default group and
        // a normal name are accepted.
        let fs = log_with(5);
        let bad = "bad name"; // a space is not graphic ASCII
        match reset(&fs, bad, ResetTarget::Offset(0)).unwrap_err() {
            AdminError::InvalidGroup(n) => assert_eq!(n, bad),
            other => panic!("expected InvalidGroup, got {other:?}"),
        }
        // Nothing was written for the rejected name.
        assert!(!fs.exists(&cursor_checkpoint_name(bad)).unwrap());
        // The default (empty) group and a graphic-ASCII name are valid.
        reset(&fs, "", ResetTarget::Offset(0)).unwrap();
        reset(&fs, "orders", ResetTarget::Offset(0)).unwrap();
    }

    #[test]
    fn reset_rewrites_an_existing_cursor_and_reports_the_previous_value() {
        let fs = log_with(20);
        let first = reset(&fs, "orders", ResetTarget::Offset(15)).unwrap();
        assert_eq!(first.committed, 15);
        assert_eq!(first.previous_committed, None);
        // A second reset (e.g. rewinding) reports the prior committed offset and rewrites the same
        // file, exercising the open-existing (not create) path.
        let second = reset(&fs, "orders", ResetTarget::Offset(3)).unwrap();
        assert_eq!(second.committed, 3);
        assert_eq!(second.previous_committed, Some(15));

        let name = cursor_checkpoint_name("orders");
        let (_, recovered) = Checkpoint::open(fs.open(&name).unwrap()).unwrap();
        let cursor = AckCursor::decode_snapshot(&recovered.into_option().unwrap()).unwrap();
        assert_eq!(cursor.committed(), Offset::new(3), "the latest write wins");
    }

    #[test]
    fn a_reset_to_an_invalid_offset_does_not_write_anything() {
        // A rejected reset must change nothing: no cursor file appears for the group.
        let fs = log_with(5);
        let name = cursor_checkpoint_name("g");
        assert!(!fs.exists(&name).unwrap());
        let _ = reset(&fs, "g", ResetTarget::Offset(99)).unwrap_err();
        assert!(
            !fs.exists(&name).unwrap(),
            "a rejected reset wrote no cursor file"
        );
    }

    // --- group + stream management (#586) ---

    /// Declares a named stream on `fs` and appends `n` records to it, returning the filesystem. Uses
    /// the real `StreamSet` declare+append path, so the on-disk shape is exactly the broker's.
    fn fs_with_named_stream(fs: InMemoryFs, stream: &str, n: u64) -> InMemoryFs {
        let (mut set, _) = StreamSet::open(&fs, ManualClock::new(), cfg()).unwrap();
        let id = StreamId::named(stream).unwrap();
        set.declare(&id).unwrap();
        let log = set.get_mut(&id).unwrap();
        for i in 0..n {
            log.append(&Append {
                timestamp_ms: i,
                flags: RecordFlags::EMPTY,
                key: b"",
                headers: b"",
                payload: &[u8::try_from(i % 256).unwrap(); 8],
            })
            .unwrap();
        }
        log.sync().unwrap();
        fs
    }

    #[test]
    fn drop_group_removes_an_existing_cursor_and_reports_existed() {
        // A group with a durable cursor: drop_group removes the checkpoint and reports existed=true;
        // a re-drop reports existed=false (idempotent, the not-found signal the CLI maps to exit 2).
        let fs = log_with(10);
        reset(&fs, "orders", ResetTarget::Offset(4)).unwrap();
        assert!(fs.exists(&cursor_checkpoint_name("orders")).unwrap());

        let first = drop_group(&fs, "orders").unwrap();
        assert!(first.existed, "an existing cursor is removed");
        assert!(
            !fs.exists(&cursor_checkpoint_name("orders")).unwrap(),
            "the cursor file is gone after a drop"
        );

        let second = drop_group(&fs, "orders").unwrap();
        assert!(!second.existed, "a re-drop is not-found (idempotent)");
    }

    #[test]
    fn drop_group_on_a_never_seen_group_reports_not_existed() {
        let fs = log_with(3);
        let outcome = drop_group(&fs, "ghost").unwrap();
        assert!(!outcome.existed, "no durable footprint -> not-found");
        assert!(!fs.exists(&cursor_checkpoint_name("ghost")).unwrap());
    }

    #[test]
    fn drop_group_rejects_an_invalid_name_before_any_io() {
        let fs = log_with(3);
        match drop_group(&fs, "bad name").unwrap_err() {
            AdminError::InvalidGroup(n) => assert_eq!(n, "bad name"),
            other => panic!("expected InvalidGroup, got {other:?}"),
        }
    }

    /// The default group is one of the default stream only.
    #[test]
    fn the_groups_of_a_stream_have_positions_of_their_own() {
        let fs = fs_with_named_stream(log_with(6), "orders", 4);
        let log = StreamLog::Named("orders".to_string());
        let reset_orders =
            |group, target| reset_consumer(&fs, &log, &range_of(&fs, "orders"), group, target);
        assert!(reset_orders("workers", ResetTarget::Offset(5)).is_err());
        assert_eq!(
            reset_orders("workers", ResetTarget::Latest)
                .unwrap()
                .committed,
            4
        );
        let refused = reset_orders("", ResetTarget::Earliest).unwrap_err();
        assert!(matches!(refused, AdminError::InvalidGroup(_)), "{refused}");

        let dir = log.dir(&fs).unwrap().unwrap();
        let positions = cursors_of(&dir, &range_of(&fs, "orders")).unwrap();
        let [workers] = positions.as_slice() else {
            panic!("{positions:?}");
        };
        assert_eq!((&*workers.group, workers.committed), ("workers", 4));
        assert_eq!(cursor_map(&fs), []);
        assert!(!drop_group(&fs, "workers").unwrap().existed);
        assert!(drop_group(&dir, "workers").unwrap().existed);
    }

    #[test]
    fn create_stream_materializes_a_named_stream_idempotently() {
        let fs = log_with(2);
        let single = StreamLayout::Single;
        assert_eq!(create(&fs, "events", single).unwrap(), None);
        // It is an empty stream now.
        assert_eq!(range_of(&fs, "events"), LogRange::default());
        // It is there now, and that is no error.
        assert_eq!(create(&fs, "events", single).unwrap(), Some(single));
    }

    /// Damage in another stream is no reason to refuse a new one.
    #[test]
    fn create_stream_only_minds_damage_in_the_stream_itself() {
        let fs = fs_with_named_stream(log_with(1), "orders", 3);
        let dir = StreamLog::Named("orders".to_string()).create_dir(&fs);
        let segment = dir.open(&segment_file_name(0)).unwrap();
        let len = usize::try_from(segment.len().unwrap()).unwrap();
        segment.write_all_at(&vec![b'?'; len], 0).unwrap();
        let single = StreamLayout::Single;
        assert_eq!(create(&fs, "events", single).unwrap(), None);
        let error = create(&fs, "orders", single).unwrap_err();
        assert!(error.is_damage(), "{error}");
    }

    /// It must not get a log next to its partitions or levels.
    #[test]
    fn create_stream_knows_streams_with_several_logs() {
        let (single, stream) = (StreamLayout::Single, "orders".to_string());
        // The broker creates the last one first.
        for (log, layout) in [
            (
                StreamLog::Partition(stream.clone(), 1),
                StreamLayout::Partitions(2),
            ),
            (StreamLog::Level(stream, 1), StreamLayout::Levels(2)),
        ] {
            let fs = log_with(1);
            Log::open(log.create_dir(&fs), ManualClock::new(), cfg()).unwrap();
            assert_eq!(create(&fs, "orders", single).unwrap(), Some(layout));
            assert_eq!(create(&fs, "jobs", single).unwrap(), None);
            let named = StreamLog::Named("jobs".to_string());
            let mut expected = [StreamLog::Default, named, log];
            expected.sort();
            assert_eq!(StreamLog::all(&fs).unwrap(), expected);
        }
    }

    /// With a log of its own for one of the streams, the broker would not start any more.
    #[cfg(all(unix, not(miri)))]
    #[test]
    fn create_stream_only_creates_a_directory_next_to_a_shared_log() {
        use crate::shared_wal::SharedWal;
        let dir = tempfile::tempdir().unwrap();
        // Real directories do not vanish with the last file in them.
        let fs = crate::fs::StdFs::new(dir.path().to_path_buf());
        let (mut shared, _) = SharedWal::open(&fs, ManualClock::new(), cfg()).unwrap();
        let orders = StreamId::named("orders").unwrap();
        shared.declare(&orders).unwrap();
        let message = Append {
            timestamp_ms: 0,
            flags: RecordFlags::EMPTY,
            key: b"",
            headers: b"",
            payload: b"",
        };
        shared.append_to(&orders, &message).unwrap();
        shared.sync().unwrap();
        for (stream, is_new) in [("orders", false), ("jobs", true), ("jobs", false)] {
            let existing = create(&fs, stream, StreamLayout::Single).unwrap();
            assert_eq!(existing.is_none(), is_new, "{stream}");
            // The other stream had messages, but no directory.
            let log = StreamLog::Named(stream.to_string());
            let dir = log.dir(&fs).unwrap().unwrap();
            assert_eq!(dir.list().unwrap(), [""; 0]);
            assert_eq!(dir.list_subdirs().unwrap(), [""; 0]);
        }
        // Parts would need logs of their own.
        for layout in [StreamLayout::Partitions(2), StreamLayout::Levels(2)] {
            let error = create(&fs, "more", layout).unwrap_err().to_string();
            assert!(
                error.contains("so a stream cannot have partitions"),
                "{error}"
            );
        }
        let streams = StreamLog::in_shared_log(&fs, &AtRestCrypto::default())
            .unwrap()
            .unwrap();
        let records = streams
            .iter()
            .map(|(log, range)| (log.stream(), range.records));
        assert_eq!(records.collect::<Vec<_>>(), [("jobs", 0), ("orders", 1)]);
    }

    #[test]
    fn create_stream_rejects_the_default_and_invalid_names() {
        let fs = log_with(1);
        // The empty (default) name is not a valid NAMED stream.
        assert!(create(&fs, "", StreamLayout::Single).is_err());
        // A non-graphic name is rejected.
        assert!(create(&fs, "bad name", StreamLayout::Single).is_err());
    }

    #[test]
    fn purge_log_drops_every_record_and_reports_the_counts() {
        let fs = log_with(2);
        let fs = fs_with_named_stream(fs, "orders", 5);
        // Before: the stream holds 5 records.
        assert_eq!(range_of(&fs, "orders").records, 5);

        let log = StreamLog::Named("orders".to_string());
        let outcome = purge_log(&fs, ManualClock::new(), &log).unwrap();
        assert_eq!(outcome.records, 5, "5 records were dropped");
        assert!(
            outcome.segments_removed >= 1,
            "at least one segment removed"
        );

        // After: the stream still exists, but it is empty.
        let after = range_of(&fs, "orders");
        assert_eq!(after.records, 0, "the stream is empty after a purge");
        assert_eq!((after.earliest_retained, after.durable_head), (5, 5));
        // The root log is untouched (blast-radius isolation).
        assert_eq!(range_of(&fs, "").records, 2);
    }

    /// After a crash the last numbers of the producers are only in the messages, and these go.
    #[test]
    fn a_purge_keeps_the_numbers_of_the_producers() {
        let fs = log_with(1);
        create(&fs, "orders", StreamLayout::Single).unwrap();
        let orders = StreamLog::Named("orders".to_string());
        let open = || {
            let dir = orders.dir(&fs).unwrap().unwrap();
            let mut log = Log::open(dir, ManualClock::new(), cfg()).unwrap();
            log.track_producers(SeqConfig::default(), |_| true).unwrap();
            log
        };
        let mark = |seq| ProducerMark {
            producer_id: b"p",
            epoch: 1,
            seq,
        };
        let mut log = open();
        for seq in 0..3 {
            let checksums = BodyChecksums::compute(b"", b"", b"payload");
            log.append(&Append {
                timestamp_ms: 0,
                flags: RecordFlags::HAS_PRODUCER,
                key: b"",
                headers: &mark(seq).behind(b"", checksums),
                payload: b"payload",
            })
            .unwrap();
        }
        log.sync().unwrap();
        drop(log);

        let purged = purge_log(&fs, ManualClock::new(), &orders).unwrap();
        assert_eq!(purged.records, 3);
        let mut log = open();
        let producers = log.producers_mut().unwrap();
        let offset = Offset::new(2);
        assert_eq!(
            producers.check(&mark(2), None),
            SeqDecision::Duplicate { offset }
        );
        assert_eq!(producers.check(&mark(3), None), SeqDecision::Fresh);
    }

    #[test]
    fn purge_log_refuses_the_default_stream_and_invalid_names() {
        let fs = log_with(4);
        // The default stream cannot be purged here (it is the root log), and an invalid name is refused before any IO.
        for log in [
            StreamLog::Default,
            StreamLog::Named("bad name".to_string()),
            StreamLog::Named("ghost".to_string()),
        ] {
            assert!(purge_log(&fs, ManualClock::new(), &log).is_err());
        }
        // The root log is untouched after the refusals.
        assert_eq!(range_of(&fs, "").records, 4);
        assert_eq!(fs.list_subdirs().unwrap(), [""; 0]);
    }

    // --- backup / restore (#607) ---

    /// Reads back every cursor's committed offset as a sorted `(group, committed)` map, for comparing a
    /// source dir and its restored copy.
    fn cursor_map(fs: &InMemoryFs) -> Vec<(String, u64)> {
        let mut out: Vec<(String, u64)> = cursors_of(fs, &range_of(fs, ""))
            .unwrap()
            .into_iter()
            .map(|c| (c.group, c.committed))
            .collect();
        out.sort();
        out
    }

    /// The complete sorted list of `(rel_path, bytes)` across a data dir's whole tree (root + subdirs),
    /// excluding the LOCK file, so two dirs can be compared byte-for-byte. Reuses the snapshot walker.
    fn tree_image(fs: &InMemoryFs) -> Vec<(String, Vec<u8>)> {
        let mut paths = Vec::new();
        list_tree(fs, "", &mut paths).unwrap();
        let content = |path: &str| {
            let (dir, name) = split_path(path);
            dir_at(fs, dir).unwrap().open(name).unwrap().snapshot()
        };
        let files = paths.into_iter().map(|path| (content(&path), path));
        files.map(|(bytes, path)| (path, bytes)).collect()
    }

    /// Builds a rich source data dir: a main log, named-stream logs, several work-group cursors (one
    /// reset to mid-log), and a populated DLQ — so a round-trip exercises every artifact class.
    fn rich_source(main: u64, poison: u64) -> InMemoryFs {
        let fs = dir_with_dlq(main, poison);
        // A couple of named streams (the `streams/<hex>/` subtree).
        create(&fs, "orders", StreamLayout::Single).unwrap();
        create(&fs, "events", StreamLayout::Single).unwrap();
        // Several cursors, including the default group and a mid-log reset (an in-range cursor).
        reset(&fs, "", ResetTarget::Offset(1)).unwrap();
        reset(&fs, "g1", ResetTarget::Offset(main.min(2))).unwrap();
        reset(&fs, "g2", ResetTarget::Latest).unwrap();
        fs
    }

    #[test]
    fn snapshot_then_restore_round_trips_the_whole_data_dir_byte_for_byte() {
        let src = rich_source(6, 3);
        let src_tree = tree_image(&src);
        let src_cursors = cursor_map(&src);
        let src_main = main_records(&src);
        let src_dlq = read_dlq_entries(&src).unwrap().len();

        // Backup into a fresh tree, then restore into a fresh (empty) data dir.
        let backup = InMemoryFs::new();
        let bout = snapshot_data_dir(&src, &backup).unwrap();
        assert!(bout.files > 0);
        assert_eq!(bout.cursors, src_cursors.len());
        assert_eq!(bout.dlq_records, src_dlq);

        let restored = InMemoryFs::new();
        let rout = restore_data_dir(&backup, &restored, false).unwrap();
        assert_eq!(rout.files, bout.files);
        assert_eq!(rout.bytes, bout.bytes);
        assert_eq!(rout.durable_head, bout.durable_head);
        assert_eq!(rout.cursors, bout.cursors);
        assert_eq!(rout.dlq_records, bout.dlq_records);

        // FAITHFUL: the restored tree is byte-for-byte the source, and the high-level views match.
        assert_eq!(tree_image(&restored), src_tree, "byte-faithful tree");
        assert_eq!(cursor_map(&restored), src_cursors, "cursors match");
        assert_eq!(
            read_dlq_entries(&restored).unwrap().len(),
            src_dlq,
            "DLQ matches"
        );
        assert_eq!(
            main_records(&restored).len(),
            src_main.len(),
            "main log records match"
        );
    }

    #[test]
    fn restored_dir_is_point_consistent_every_cursor_within_the_durable_range() {
        // The consistency oracle (the same range check `ironbus verify` runs): after a restore, every
        // cursor is within [earliest_retained, durable_head] and the DLQ depth is intact — by
        // construction, since the source was captured at one quiescent point.
        let src = rich_source(8, 2);
        let backup = InMemoryFs::new();
        snapshot_data_dir(&src, &backup).unwrap();
        let restored = InMemoryFs::new();
        restore_data_dir(&backup, &restored, false).unwrap();

        let reader = OfflineReader::open(restored.clone()).unwrap();
        let earliest = reader.earliest_retained().get();
        let head = reader.durable_head().get();
        drop(reader);
        for (group, committed) in cursor_map(&restored) {
            assert!(
                committed >= earliest && committed <= head,
                "cursor {group:?} committed {committed} must be within [{earliest}, {head}]"
            );
        }
    }

    #[test]
    fn restore_refuses_a_non_empty_target_without_force_then_overwrites_with_force() {
        let src = rich_source(4, 1);
        let backup = InMemoryFs::new();
        snapshot_data_dir(&src, &backup).unwrap();

        // A target that already holds a (different) data dir: restore without force is refused.
        let target = log_with(99);
        let before = tree_image(&target);
        match restore_data_dir(&backup, &target, false).unwrap_err() {
            BackupError::TargetNotEmpty(n) => assert!(n > 0),
            other => panic!("expected TargetNotEmpty, got {other:?}"),
        }
        // The refused restore wrote NOTHING (the target is byte-for-byte unchanged).
        assert_eq!(tree_image(&target), before, "a refused restore is a no-op");

        // With --force the target is cleared and replaced by exactly the backup's tree.
        restore_data_dir(&backup, &target, true).unwrap();
        let src_tree = {
            let fresh = InMemoryFs::new();
            restore_data_dir(&backup, &fresh, false).unwrap();
            tree_image(&fresh)
        };
        assert_eq!(
            tree_image(&target),
            src_tree,
            "force overwrote with the backup"
        );
    }

    #[test]
    fn restore_rejects_a_corrupt_truncated_or_wrong_version_backup_fail_closed() {
        let src = rich_source(5, 2);

        // (a) A flipped byte in a captured file fails the CRC check, with the target untouched.
        let backup = InMemoryFs::new();
        snapshot_data_dir(&src, &backup).unwrap();
        let data = backup.subdir(BACKUP_DATA_SUBDIR).unwrap();
        let a_seg = data
            .list()
            .unwrap()
            .into_iter()
            .find(|n| n.starts_with("seg-"))
            .unwrap();
        let f = data.open(&a_seg).unwrap();
        let mut b = vec![0u8; usize::try_from(f.len().unwrap()).unwrap()];
        f.read_exact_at(&mut b, 0).unwrap();
        b[0] ^= 0xff;
        f.write_all_at(&b, 0).unwrap();
        let target = InMemoryFs::new();
        assert!(matches!(
            restore_data_dir(&backup, &target, false).unwrap_err(),
            BackupError::CorruptBackup(_)
        ));
        assert!(
            non_lock_entries(&target).unwrap().is_empty(),
            "no partial restore"
        );

        // (b) A missing captured file is a corrupt backup.
        let backup2 = InMemoryFs::new();
        snapshot_data_dir(&src, &backup2).unwrap();
        let data2 = backup2.subdir(BACKUP_DATA_SUBDIR).unwrap();
        let some = data2
            .list()
            .unwrap()
            .into_iter()
            .find(|n| n.starts_with("seg-"))
            .unwrap();
        data2.remove(&some).unwrap();
        let t2 = InMemoryFs::new();
        assert!(matches!(
            restore_data_dir(&backup2, &t2, false).unwrap_err(),
            BackupError::CorruptBackup(_)
        ));
        assert!(non_lock_entries(&t2).unwrap().is_empty());

        // (c) A missing manifest is an invalid backup.
        let backup3 = InMemoryFs::new();
        snapshot_data_dir(&src, &backup3).unwrap();
        backup3.remove(BACKUP_MANIFEST_FILE).unwrap();
        let t3 = InMemoryFs::new();
        assert!(matches!(
            restore_data_dir(&backup3, &t3, false).unwrap_err(),
            BackupError::InvalidManifest(_)
        ));

        // (d) A future format version is refused fail-closed.
        let backup4 = InMemoryFs::new();
        snapshot_data_dir(&src, &backup4).unwrap();
        let mf = backup4.open(BACKUP_MANIFEST_FILE).unwrap();
        let mut mb = vec![0u8; usize::try_from(mf.len().unwrap()).unwrap()];
        mf.read_exact_at(&mut mb, 0).unwrap();
        // Rewrite the version field (the second whitespace-delimited token of line 1) to a future value.
        let text = String::from_utf8(mb).unwrap();
        let mut lines: Vec<String> = text.lines().map(str::to_string).collect();
        lines[0] = format!("{BACKUP_MAGIC} {}", BACKUP_FORMAT_VERSION + 1);
        let rewritten = format!("{}\n", lines.join("\n")).into_bytes();
        mf.set_len(0).unwrap();
        mf.write_all_at(&rewritten, 0).unwrap();
        let t4 = InMemoryFs::new();
        assert!(matches!(
            restore_data_dir(&backup4, &t4, false).unwrap_err(),
            BackupError::IncompatibleVersion { found, supported }
                if found == BACKUP_FORMAT_VERSION + 1 && supported == BACKUP_FORMAT_VERSION
        ));
    }

    #[test]
    fn snapshot_excludes_what_is_about_the_directory_and_an_empty_dir_round_trips() {
        // The CLI's advisory lock, and how much was written to this disk: a restored directory is another one.
        let about_the_dir = ["LOCK", "written.ckpt"];
        let src = log_with(3);
        for name in about_the_dir {
            src.create_new(name).unwrap();
        }
        src.sync_dir().unwrap();
        let backup = InMemoryFs::new();
        let out = snapshot_data_dir(&src, &backup).unwrap();
        let data = backup.subdir(BACKUP_DATA_SUBDIR).unwrap();
        let restored = InMemoryFs::new();
        restore_data_dir(&backup, &restored, false).unwrap();
        for name in about_the_dir {
            assert!(!data.exists(name).unwrap(), "{name} is in the backup");
            assert!(!restored.exists(name).unwrap(), "{name} was restored");
        }
        assert_eq!(out.files, restored.list().unwrap().len());

        // A brand-new (never-opened) data dir backs up and restores cleanly (an empty log is a valid
        // consistent point: range 0..0, no cursors, no DLQ).
        let empty_src = InMemoryFs::new();
        let empty_backup = InMemoryFs::new();
        let eout = snapshot_data_dir(&empty_src, &empty_backup).unwrap();
        assert_eq!(
            (eout.durable_head, eout.cursors, eout.dlq_records),
            (0, 0, 0)
        );
        let empty_restored = InMemoryFs::new();
        restore_data_dir(&empty_backup, &empty_restored, false).unwrap();
        // The restored empty dir opens as an empty log.
        let r = OfflineReader::open(empty_restored).unwrap();
        assert_eq!(r.durable_head().get(), 0);
    }

    #[test]
    fn a_redrive_after_restore_continues_correctly_from_the_restored_state() {
        // Proves the restored DLQ + log are usable: a redrive of the restored dir re-injects exactly
        // the captured poison records onto the restored log, as it would have on the source.
        let src = dir_with_dlq(4, 3);
        let backup = InMemoryFs::new();
        snapshot_data_dir(&src, &backup).unwrap();
        let restored = InMemoryFs::new();
        restore_data_dir(&backup, &restored, false).unwrap();

        let before = main_records(&restored).len() as u64;
        let place = DeadLetterPlace::new(StreamLog::Default, DLQ_SUBDIR).unwrap();
        let outcome = place
            .redrive(
                &restored,
                &AtRestCrypto::default(),
                &ManualClock::new(),
                cfg(),
                MessageTime::Now,
            )
            .unwrap();
        assert_eq!(
            outcome.redriven, 3,
            "the restored DLQ redrives its 3 records"
        );
        assert_eq!(main_records(&restored).len() as u64, before + 3);
    }
}
