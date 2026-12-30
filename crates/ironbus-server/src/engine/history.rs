// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which history of a stream its offsets belong to ([`ironbus_storage::history`]).

use super::{Engine, EngineError};
use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::history::{self, HistoryId};
use ironbus_storage::segment::StorageError;
use ironbus_storage::streamset::StreamId;

impl<F: Filesystem + Clone, C: Clock + Clone> Engine<F, C> {
    /// The id for the history of `stream`. As long as it stays the same, an offset always means the same message. `None` if there is
    /// no such stream, or if it has partitions or priority levels, because each of them has offsets of its own.
    ///
    /// With a relaxed durability level, consumers get messages of the default stream before they are on the disk, and the next start may
    /// not find them any more. So this stream has another id after each start then.
    ///
    /// # Errors
    /// As [`Engine::stream_info`], or a storage error if the id cannot be stored.
    pub fn stream_history(&mut self, stream: &str) -> Result<Option<HistoryId>, EngineError> {
        // This opens the stream. If its end is lost, it has another id from then on.
        let info = self.stream_info(stream)?;
        if !info.exists || info.partitions != 1 {
            return Ok(None);
        }
        if stream.is_empty() {
            if self.durability_level.waives_i2() {
                let id = match self.unsafe_history {
                    Some(id) => id,
                    None => random_id()?,
                };
                self.unsafe_history = Some(id);
                return Ok(Some(id));
            }
            return id_of(self.log.filesystem()).map(Some);
        }
        let Some(dir) = self.named_stream_dir(&StreamId::named(stream)?)? else {
            return Ok(None);
        };
        let mut id = id_of(&dir)?;
        if let Some(wal) = &self.shared_wal {
            // The end of the shared log is the end of all streams in it.
            let shared = id_of(wal.shared_log().filesystem())?;
            for (byte, other) in id.iter_mut().zip(shared) {
                *byte ^= other;
            }
        }
        Ok(Some(id))
    }
}

/// The id for the history of the log in `fs`, or a new one if it has none.
fn id_of<F: Filesystem>(fs: &F) -> Result<HistoryId, EngineError> {
    Ok(history::id_of(fs, random_id()?)?)
}

fn random_id() -> Result<HistoryId, StorageError> {
    let mut id = HistoryId::default();
    let result = getrandom::getrandom(&mut id);
    result.map_err(|e| StorageError::Io(std::io::Error::other(e.to_string())))?;
    Ok(id)
}

/// Prepares the log in `fs` for going on although a consumer group had already got messages beyond its end, `flushed`. Others will get
/// their offsets, so the log has another history from now on.
///
/// # Errors
/// [`StorageError::NotWhole`] if the files must be whole ([`Filesystem::must_be_whole`]): messages are stored before anybody gets them, so
/// the end of the log has got lost here. Or an error of the disk.
pub(super) fn go_on_without_end<F: Filesystem>(
    fs: &F,
    group: &str,
    flushed: u64,
) -> Result<(), EngineError> {
    if fs.must_be_whole() {
        let text = format!(
            "the messages in {} end at {flushed}, but the consumer group {group:?} had already got later ones",
            fs.location()
        );
        return Err(StorageError::not_whole(fs, text).into());
    }
    Ok(history::forget(fs)?)
}
