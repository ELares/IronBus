// SPDX-License-Identifier: MIT OR Apache-2.0
//! Something that a log saves again and again, and that can have any length.
//!
//! It goes into two files that take turns, so if a save is interrupted, the one before it is still there. (What never gets longer than a
//! fixed size goes into the two slots of a single file instead, see [`crate::checkpoint::SlotCheckpoint`].)
//!
//! | Bytes | What |
//! | --- | --- |
//! | 8 | which save it is, beginning with 1. Save number `n` is in the file number `n % 2` |
//! | 4 | how long the next part is |
//! | any number | what is saved |
//! | 4 | the CRC-32C of everything before it |
//!
//! Numbers are little-endian. A file can have more bytes behind these: from an earlier and longer save, or because it has got its space
//! beforehand ([`Saves::reserve`]).

use crate::fs::Filesystem;
use crate::io::RandomAccessFile;
use crate::segment::StorageError;
use ironbus_core::crc::crc32c;
use std::io;

/// How many bytes there are in front of what is saved.
const HEAD_LEN: usize = 8 + 4;

/// How many there are behind it.
const CHECKSUM_LEN: usize = 4;

/// The two files.
#[derive(Debug)]
pub(crate) struct Saves {
    names: [&'static str; 2],
    /// Which save the last one was, or 0 if there was none.
    last: u64,
    /// Whether the last one is from before this start. If the broker was killed right after it had written it, the system may still
    /// have to put it on the disk.
    is_found: bool,
    /// Whether a crash can still take away the files as such.
    must_sync_dir: bool,
}

/// What is in the files at the start.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Found {
    /// There was no save yet, or the first one was interrupted.
    Nothing,
    /// The last save.
    Save(Vec<u8>),
    /// Both files are damaged. No crash does that, because only one is written at a time.
    Damaged,
}

/// What is in one of the files.
#[derive(Debug, PartialEq, Eq)]
enum Content {
    Nothing,
    Save(u64, Vec<u8>),
    Damaged,
}

impl Saves {
    /// Reads the files `names` in `fs`. The later save counts. Also returns whether one of the files is damaged, which is so after a
    /// crash during a save.
    ///
    /// # Errors
    /// An error of the disk.
    pub(crate) fn open<F: Filesystem>(
        fs: &F,
        names: [&'static str; 2],
    ) -> Result<(Saves, Found, bool), StorageError> {
        let contents = [read(fs, names[0])?, read(fs, names[1])?];
        let is_damaged = contents.contains(&Content::Damaged);
        let (last, found) = match contents {
            [Content::Save(a, first), Content::Save(b, second)] => {
                let (last, bytes) = if a > b { (a, first) } else { (b, second) };
                (last, Found::Save(bytes))
            }
            [Content::Save(last, bytes), _] | [_, Content::Save(last, bytes)] => {
                (last, Found::Save(bytes))
            }
            // Which save it was cannot be read any more, only that there was one.
            [Content::Damaged, Content::Damaged] => (1, Found::Damaged),
            _ => (0, Found::Nothing),
        };
        let saves = Saves {
            names,
            last,
            is_found: matches!(found, Found::Save(_)),
            must_sync_dir: true,
        };
        Ok((saves, found, is_damaged))
    }

    /// Which save the last one was, or 0 if there was none.
    pub(crate) fn last(&self) -> u64 {
        self.last
    }

    /// The error for a damaged file if all files must be whole ([`Filesystem::must_be_whole`]).
    pub(crate) fn not_whole<F: Filesystem>(&self, fs: &F) -> StorageError {
        let [first, second] = self.names;
        let text = format!("{first} or {second} in {} is damaged", fs.location());
        StorageError::not_whole(fs, text)
    }

    /// Makes sure that a power loss does not take away the last save if this start has found it. This has to be done before anything
    /// happens that relies on it. It is not done at the start itself, because a broker can have many logs.
    ///
    /// Returns `false` if that does not work. Then the save counts as if it was not there. The next one takes its place, and not that of
    /// the one before it, which is on the disk.
    pub(crate) fn keep_found<F: Filesystem>(&mut self, fs: &F) -> bool {
        if !std::mem::take(&mut self.is_found) {
            return true;
        }
        let file = fs.open(self.name_of(self.last));
        let is_kept = file.and_then(|file| file.sync_all()).is_ok() && fs.sync_dir().is_ok();
        if is_kept {
            self.must_sync_dir = false;
        } else {
            self.last = self.last.saturating_sub(1);
        }
        is_kept
    }

    /// Saves `bytes`. They are on the disk when this returns.
    ///
    /// # Errors
    /// An error of the disk. The last save is still there then.
    pub(crate) fn save<F: Filesystem>(&mut self, fs: &F, bytes: &[u8]) -> Result<(), StorageError> {
        self.keep_found(fs);
        let number = self.last.saturating_add(1);
        let content = encode(number, bytes)?;
        let file = self.open_or_create(fs, self.name_of(number))?;
        file.write_all_at(&content, 0)?;
        file.sync_all()?;
        if self.must_sync_dir {
            fs.sync_dir()?;
            self.must_sync_dir = false;
        }
        self.last = number;
        Ok(())
    }

    /// Gives both files the space for a save of `len` bytes, so that it is possible when the disk is full, too.
    ///
    /// # Errors
    /// An error of the disk.
    pub(crate) fn reserve<F: Filesystem>(
        &mut self,
        fs: &F,
        len: usize,
    ) -> Result<(), StorageError> {
        for name in self.names {
            let file = self.open_or_create(fs, name)?;
            file.preallocate((HEAD_LEN + len + CHECKSUM_LEN) as u64)?;
        }
        Ok(())
    }

    /// The file for this save.
    fn name_of(&self, number: u64) -> &'static str {
        self.names[usize::from(number % 2 == 1)]
    }

    fn open_or_create<F: Filesystem>(&mut self, fs: &F, name: &str) -> io::Result<F::File> {
        match fs.open(name) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.must_sync_dir = true;
                fs.create_new(name)
            }
            file => file,
        }
    }
}

/// The bytes for a save.
fn encode(number: u64, bytes: &[u8]) -> io::Result<Vec<u8>> {
    let len = u32::try_from(bytes.len()).map_err(io::Error::other)?;
    let mut content = Vec::with_capacity(HEAD_LEN + bytes.len() + CHECKSUM_LEN);
    content.extend_from_slice(&number.to_le_bytes());
    content.extend_from_slice(&len.to_le_bytes());
    content.extend_from_slice(bytes);
    content.extend_from_slice(&crc32c(&content).to_le_bytes());
    Ok(content)
}

/// Reads what [`encode`] has made.
fn read<F: Filesystem>(fs: &F, name: &str) -> Result<Content, StorageError> {
    let file = match fs.open(name) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Content::Nothing),
        file => file?,
    };
    let file_len = file.len()?;
    if file_len < HEAD_LEN as u64 {
        return Ok(Content::Nothing);
    }
    let (mut number, mut len) = ([0; 8], [0; 4]);
    file.read_exact_at(&mut number, 0)?;
    file.read_exact_at(&mut len, 8)?;
    let number = u64::from_le_bytes(number);
    if number == 0 {
        return Ok(Content::Nothing);
    }
    // This length is not checked yet. But the file must have that much, so not much memory is taken for nothing.
    let len = u32::from_le_bytes(len);
    let end = HEAD_LEN as u64 + u64::from(len) + CHECKSUM_LEN as u64;
    let (Ok(end), true) = (usize::try_from(end), end <= file_len) else {
        return Ok(Content::Damaged);
    };
    let mut content = vec![0; end];
    file.read_exact_at(&mut content, 0)?;
    let checksum = content.split_off(end - CHECKSUM_LEN);
    if crc32c(&content).to_le_bytes() != checksum[..] {
        return Ok(Content::Damaged);
    }
    Ok(Content::Save(number, content.split_off(HEAD_LEN)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::FaultFs;
    use crate::fs::InMemoryFs;
    use crate::limited::LimitedFs;

    const FILES: [&str; 2] = ["even", "odd"];

    fn put(disk: &InMemoryFs, name: &str, bytes: &[u8]) {
        let file = disk.open(name).or_else(|_| disk.create_new(name)).unwrap();
        file.write_all_at(bytes, 0).unwrap();
    }

    #[test]
    fn the_files_have_a_fixed_layout() {
        let checked = b"\x02\x01\0\0\0\0\0\0\x07\0\0\0numbers";
        let checksum = crc32c(checked).to_le_bytes();
        let bytes = encode(0x0102, b"numbers").unwrap();
        assert_eq!(bytes, [&checked[..], &checksum].concat());
        assert_eq!(HEAD_LEN + 7 + CHECKSUM_LEN, bytes.len());
    }

    #[test]
    fn a_file_is_only_used_if_it_is_intact() {
        let save = |number| encode(number, b"any bytes").unwrap();
        let saved = |number| Content::Save(number, b"any bytes".to_vec());
        let content = |bytes: &[u8]| {
            let disk = InMemoryFs::new();
            put(&disk, "file", bytes);
            read(&disk, "file").unwrap()
        };
        assert_eq!(content(&save(1)), saved(1));
        // There can be more of an earlier save behind it.
        assert_eq!(content(&[save(1), vec![7; 30]].concat()), saved(1));
        for bit in 0..save(2).len() * 8 {
            let mut damaged = save(2);
            damaged[bit / 8] ^= 1 << (bit % 8);
            let is_number_gone = damaged[..8] == [0; 8];
            let expected = if is_number_gone {
                Content::Nothing
            } else {
                Content::Damaged
            };
            assert_eq!(content(&damaged), expected, "{bit}");
        }
        for end in 0..save(1).len() {
            let expected = if end < HEAD_LEN {
                Content::Nothing
            } else {
                Content::Damaged
            };
            assert_eq!(content(&save(1)[..end]), expected, "{end}");
        }
        assert_eq!(content(&[0; 100]), Content::Nothing);
    }

    #[test]
    fn the_later_save_counts() {
        let save = |number: u8| encode(number.into(), &[number]).unwrap();
        let damaged = vec![1; 30];
        let cases = [
            (None, None, 0),
            (Some(save(4)), Some(save(3)), 4),
            (Some(save(4)), Some(save(5)), 5),
            (Some(save(4)), Some(damaged.clone()), 4),
            (Some(damaged.clone()), Some(save(5)), 5),
            (None, Some(save(1)), 1),
            (None, Some(damaged.clone()), 0),
        ];
        for (index, (first, second, expected)) in cases.into_iter().enumerate() {
            let disk = InMemoryFs::new();
            let is_any_damaged = [&first, &second].contains(&&Some(damaged.clone()));
            for (name, bytes) in FILES.into_iter().zip([first, second]) {
                if let Some(bytes) = bytes {
                    put(&disk, name, &bytes);
                }
            }
            let (saves, found, is_damaged) = Saves::open(&disk, FILES).unwrap();
            let bytes = match expected {
                0 => Found::Nothing,
                number => Found::Save(vec![number]),
            };
            assert_eq!((saves.last(), found), (expected.into(), bytes), "{index}");
            assert_eq!(is_damaged, is_any_damaged, "{index}");
        }
        let disk = InMemoryFs::new();
        for name in FILES {
            put(&disk, name, &damaged);
        }
        let (mut saves, found, is_damaged) = Saves::open(&disk, FILES).unwrap();
        assert_eq!((found, is_damaged), (Found::Damaged, true));
        saves.save(&disk, b"new").unwrap();
        let (_, found, _) = Saves::open(&disk, FILES).unwrap();
        assert_eq!(found, Found::Save(b"new".to_vec()));
    }

    /// The broker is killed after any change to the disk, starts again, and then the power fails at any later one. What was not on the disk
    /// yet is replaced by nonsense. The last save that has succeeded is always there, or the one that was interrupted.
    #[test]
    fn a_save_is_there_until_the_next_one_is() {
        let mut nonsense = 0;
        for (first_stop, second_stop) in (0..12).flat_map(|a| (0..12).map(move |b| (a, b))) {
            let mut disk = InMemoryFs::new();
            let mut last = None;
            for (stop, numbers) in [(first_stop, 0..3u8), (second_stop, 3..6)] {
                let (fs, control) = FaultFs::new(disk);
                let (mut saves, found, _) = Saves::open(&fs, FILES).unwrap();
                control.stop_after(control.change_count() + stop);
                // From now on, somebody relies on what was found.
                if let (true, Found::Save(bytes)) = (saves.keep_found(&fs), found) {
                    last = Some(bytes[0]);
                }
                for number in numbers {
                    if saves
                        .save(&fs, &vec![number; 20 - usize::from(number)])
                        .is_ok()
                    {
                        last = Some(number);
                    }
                }
                disk = fs.into_inner();
            }
            let before = FILES.map(|name| disk.open(name).ok().map(|file| file.snapshot()));
            disk.simulate_power_loss();
            for (name, before) in FILES.into_iter().zip(before) {
                let file = disk.open(name).ok();
                if let Some(file) = file.filter(|file| Some(file.snapshot()) != before) {
                    file.write_all_at(&[0xff; 24], 0).unwrap();
                    nonsense += 1;
                }
            }
            let (_, found, _) = Saves::open(&disk, FILES).unwrap();
            let is_there = match (&found, last) {
                (Found::Save(bytes), Some(last)) => bytes[0] >= last,
                (found, last) => *found != Found::Damaged && last.is_none(),
            };
            assert!(is_there, "{first_stop}, {second_stop}: {last:?}, {found:?}");
        }
        assert!(nonsense > 10, "{nonsense}");
    }

    #[test]
    fn a_save_with_space_of_its_own_needs_no_other() {
        for reserved in [None, Some(50), Some(100)] {
            let (fs, disk) = LimitedFs::new(InMemoryFs::new(), 1_000);
            let (mut saves, _, _) = Saves::open(&fs, FILES).unwrap();
            if let Some(len) = reserved {
                saves.reserve(&fs, len).unwrap();
            }
            disk.set_free(0);
            for _ in 0..4 {
                let result = saves.save(&fs, &[1; 100]);
                assert_eq!(result.is_ok(), reserved == Some(100), "{reserved:?}");
            }
        }
    }
}
