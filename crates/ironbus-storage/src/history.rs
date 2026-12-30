// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which history of a log an offset belongs to.
//!
//! A log gives each offset to one message only, as long as it keeps what it has stored. But messages that consumers have seen can get
//! lost, and then others get their offsets: if a backup is restored, if a stream is removed and made again, or if a disk loses the
//! end of a log. Whoever keeps offsets elsewhere, for example to copy a stream to another broker, cannot see that from the offsets.
//!
//! So a log can have a random id for its history, in the file [`HISTORY_FILE`] in its directory. As long as it stays the same, each
//! offset means the same message. It is made when somebody asks for it for the first time, so most logs have none.
//!
//! - Whoever takes messages from the end of a log calls [`forget`] before. Then the next one who asks gets another id.
//! - A backup does not contain the file, because the log that is restored from it has a history of its own.
//! - If somebody copies a data directory by hand, both have the same id. Nobody can notice that.
//!
//! It does no harm if the id changes without a reason, for example because its file is damaged. Whoever copies a stream may copy its last
//! messages once more then.
//!
//! The file has the id and its checksum (CRC-32C, little-endian).

use crate::fs::Filesystem;
use crate::io::RandomAccessFile;
use crate::segment::StorageError;
use std::io;

/// The file with the id, in the directory of the log.
pub const HISTORY_FILE: &str = "history.id";

const ID_BYTES: usize = 16;
const FILE_BYTES: usize = ID_BYTES + 4;

/// The random id of a history.
pub type HistoryId = [u8; ID_BYTES];

/// What the file says.
enum Saved {
    Id(HistoryId),
    /// It was only just made when the broker or the machine stopped.
    Nothing,
    Damaged,
}

fn encode(id: HistoryId) -> [u8; FILE_BYTES] {
    let mut bytes = [0; FILE_BYTES];
    bytes[..ID_BYTES].copy_from_slice(&id);
    bytes[ID_BYTES..].copy_from_slice(&crc32c::crc32c(&id).to_le_bytes());
    bytes
}

fn read<F: RandomAccessFile>(file: &F) -> io::Result<Saved> {
    if file.len()? < FILE_BYTES as u64 {
        return Ok(Saved::Nothing);
    }
    let mut bytes = [0; FILE_BYTES];
    file.read_exact_at(&mut bytes, 0)?;
    let mut id = HistoryId::default();
    id.copy_from_slice(&bytes[..ID_BYTES]);
    Ok(if bytes == [0; FILE_BYTES] {
        Saved::Nothing
    } else if bytes == encode(id) {
        Saved::Id(id)
    } else {
        Saved::Damaged
    })
}

/// The id for the history of the log in `fs`. If it has none, it gets `new`, which is on the disk when this returns.
///
/// # Errors
/// An error of the disk, or [`StorageError::NotWhole`] if the file is damaged and must not be ([`Filesystem::must_be_whole`]).
pub fn id_of<F: Filesystem>(fs: &F, new: HistoryId) -> Result<HistoryId, StorageError> {
    let file = if fs.exists(HISTORY_FILE)? {
        fs.open(HISTORY_FILE)?
    } else {
        fs.create_new(HISTORY_FILE)?
    };
    match read(&file)? {
        Saved::Id(id) => return Ok(id),
        Saved::Nothing => {}
        Saved::Damaged if fs.must_be_whole() => {
            let text = format!("{HISTORY_FILE} in {} is damaged", fs.location());
            return Err(StorageError::not_whole(fs, text));
        }
        Saved::Damaged => tracing::warn!(
            log = fs.location(),
            "the id for the history of this log is damaged, and it gets a new one; what is copied from it can have some messages twice"
        ),
    }
    file.write_all_at(&encode(new), 0)?;
    file.sync_all()?;
    fs.sync_dir()?;
    Ok(new)
}

/// Forgets the id, because offsets of the log in `fs` can come to mean other messages from now on. The file is gone for good when this
/// returns, so this has to come before the first such message.
///
/// # Errors
/// An error of the disk.
pub fn forget<F: Filesystem>(fs: &F) -> Result<(), StorageError> {
    if fs.exists(HISTORY_FILE)? {
        fs.remove(HISTORY_FILE)?;
    }
    // Also if it is not there: an earlier try may have failed here.
    fs.sync_dir()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::FaultFs;
    use crate::fs::InMemoryFs;

    const ONE: HistoryId = [1; ID_BYTES];
    const TWO: HistoryId = [2; ID_BYTES];
    const THREE: HistoryId = [3; ID_BYTES];

    #[test]
    fn the_id_stays_until_it_is_forgotten() {
        let fs = InMemoryFs::new();
        forget(&fs).unwrap();
        assert_eq!(id_of(&fs, ONE).unwrap(), ONE);
        assert_eq!(id_of(&fs, TWO).unwrap(), ONE);
        fs.simulate_power_loss();
        assert_eq!(id_of(&fs, TWO).unwrap(), ONE);
        forget(&fs).unwrap();
        fs.simulate_power_loss();
        assert!(fs.list().unwrap().is_empty());
        assert_eq!(id_of(&fs, TWO).unwrap(), TWO);
    }

    /// Whichever change of the disk fails: an id that somebody has got stays, also after a power loss, and one that is forgotten does
    /// not come back.
    #[test]
    fn a_failure_brings_no_old_id_back() {
        let mut failures = [0; 2];
        for broken in 1..20 {
            let disk = InMemoryFs::new();
            let (fs, control) = FaultFs::new(disk.clone());
            control.fail_change_on(broken);
            let first = id_of(&fs, ONE);
            if control.is_failure_pending() {
                break;
            }
            failures[0] += u32::from(first.is_err());
            disk.simulate_power_loss();
            // It works the second time, whatever is left of the first one.
            let second = id_of(&disk, TWO).unwrap();
            assert!(first.map_or(true, |id| id == second), "change {broken}");
            disk.simulate_power_loss();
            assert_eq!(id_of(&disk, THREE).unwrap(), second);
        }
        for broken in 1..20 {
            let disk = InMemoryFs::new();
            id_of(&disk, ONE).unwrap();
            let (fs, control) = FaultFs::new(disk.clone());
            control.fail_change_on(broken);
            let is_forgotten = forget(&fs).is_ok();
            if control.is_failure_pending() {
                break;
            }
            failures[1] += u32::from(!is_forgotten);
            if !is_forgotten {
                forget(&fs).unwrap();
            }
            disk.simulate_power_loss();
            assert_eq!(id_of(&disk, TWO).unwrap(), TWO, "change {broken}");
        }
        assert_eq!(failures, [4, 2]);
    }

    /// No damage passes for another id. A file that was only just made is no damage.
    #[test]
    fn a_damaged_id_is_replaced() {
        for at in 0..FILE_BYTES as u64 {
            let (fs, control) = FaultFs::new(InMemoryFs::new());
            id_of(&fs, ONE).unwrap();
            let file = fs.open(HISTORY_FILE).unwrap();
            let mut byte = [0];
            file.read_exact_at(&mut byte, at).unwrap();
            file.write_all_at(&[byte[0] ^ 1], at).unwrap();
            // A node of a cluster does not go on with damaged files.
            control.set_must_be_whole(true);
            let refused = id_of(&fs, TWO);
            assert!(
                matches!(refused, Err(StorageError::NotWhole(_))),
                "{refused:?}"
            );
            control.set_must_be_whole(false);
            assert_eq!(id_of(&fs, TWO).unwrap(), TWO, "byte {at}");
            control.set_must_be_whole(true);
            assert_eq!(id_of(&fs, ONE).unwrap(), TWO, "byte {at}");
            for unfinished in [&[][..], &encode(ONE)[..7], &[0; FILE_BYTES]] {
                file.set_len(0).unwrap();
                file.write_all_at(unfinished, 0).unwrap();
                assert_eq!(id_of(&fs, ONE).unwrap(), ONE);
            }
        }
    }
}
