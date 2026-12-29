// SPDX-License-Identifier: MIT OR Apache-2.0
//! An entry: some changes of files, in their order, as the nodes store and send them.
//!
//! It begins with its version and the CRC-32C of the rest. All numbers have 8 bytes, the lowest one first. A path is written once,
//! before the first change that needs it, and has a number after that.

use crate::fs::is_plain_component;
use std::collections::HashMap;
use std::io;

const VERSION: u8 = 1;
/// The version and the checksum.
const HEADER_LEN: usize = 5;

/// How deep a file can be. That is much more than the broker needs.
const MOST_COMPONENTS: usize = 16;

const PATH: u8 = 0;
const CREATE: u8 = 1;
const REMOVE: u8 = 2;
const MAKE_DIR: u8 = 3;
const REMOVE_DIR: u8 = 4;
const WRITE: u8 = 5;
const SET_LEN: u8 = 6;
const RESERVE: u8 = 7;

/// What is done with a file or a directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Change<'a> {
    /// There is a new file, without content.
    Create,
    /// The file is gone.
    Remove,
    /// There is a new directory.
    MakeDir,
    /// The directory is gone.
    RemoveDir,
    /// The file has these bytes from this offset on.
    Write(u64, &'a [u8]),
    /// The file has this length. What is new are zeros.
    SetLen(u64),
    /// The file has at least this length, and the disk has reserved the space for it.
    Reserve(u64),
}

/// An entry that is being written.
#[derive(Debug)]
pub(super) struct Draft {
    bytes: Vec<u8>,
    paths: HashMap<String, u64>,
}

impl Draft {
    pub(super) fn new() -> Draft {
        Draft {
            bytes: vec![0; HEADER_LEN],
            paths: HashMap::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.bytes.len() == HEADER_LEN
    }

    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Adds a change of what is at `path`.
    pub(super) fn push(&mut self, path: &str, change: Change<'_>) {
        let number = self.paths.get(path).copied().unwrap_or_else(|| {
            let number = self.paths.len() as u64;
            self.bytes.push(PATH);
            self.push_number(path.len() as u64);
            self.bytes.extend_from_slice(path.as_bytes());
            self.paths.insert(path.to_owned(), number);
            number
        });
        let (kind, operand) = match change {
            Change::Create => (CREATE, None),
            Change::Remove => (REMOVE, None),
            Change::MakeDir => (MAKE_DIR, None),
            Change::RemoveDir => (REMOVE_DIR, None),
            Change::Write(offset, _) => (WRITE, Some(offset)),
            Change::SetLen(len) => (SET_LEN, Some(len)),
            Change::Reserve(len) => (RESERVE, Some(len)),
        };
        self.bytes.push(kind);
        self.push_number(number);
        if let Some(operand) = operand {
            self.push_number(operand);
        }
        if let Change::Write(_, bytes) = change {
            self.push_number(bytes.len() as u64);
            self.bytes.extend_from_slice(bytes);
        }
    }

    fn push_number(&mut self, number: u64) {
        self.bytes.extend_from_slice(&number.to_le_bytes());
    }

    /// The whole entry.
    pub(super) fn finish(mut self) -> Vec<u8> {
        let checksum = crc32c::crc32c(&self.bytes[HEADER_LEN..]);
        self.bytes[0] = VERSION;
        self.bytes[1..HEADER_LEN].copy_from_slice(&checksum.to_le_bytes());
        self.bytes
    }
}

/// Whether an entry is as it was written, and from a version that is known here.
///
/// # Errors
/// [`io::ErrorKind::InvalidData`] if not.
pub fn check_entry(entry: &[u8]) -> io::Result<()> {
    Changes::of(entry).map(drop)
}

/// The changes in an entry, each with its path.
#[derive(Debug)]
pub(super) struct Changes<'a> {
    rest: &'a [u8],
    paths: Vec<&'a str>,
}

impl<'a> Changes<'a> {
    /// Fails if the entry was damaged, or comes from a version that is not known here.
    pub(super) fn of(entry: &'a [u8]) -> io::Result<Changes<'a>> {
        let Some((header, rest)) = entry.split_first_chunk::<HEADER_LEN>() else {
            return Err(wrong("it is too short"));
        };
        let [version, checksum @ ..] = *header;
        if version != VERSION {
            return Err(wrong("it comes from another version of the program"));
        }
        if crc32c::crc32c(rest) != u32::from_le_bytes(checksum) {
            return Err(wrong("its checksum does not fit"));
        }
        let paths = Vec::new();
        Ok(Changes { rest, paths })
    }

    fn bytes(&mut self, len: u64) -> io::Result<&'a [u8]> {
        let len = usize::try_from(len).unwrap_or(usize::MAX);
        if len > self.rest.len() {
            return Err(wrong("a change is not complete"));
        }
        let (bytes, rest) = self.rest.split_at(len);
        self.rest = rest;
        Ok(bytes)
    }

    fn number(&mut self) -> io::Result<u64> {
        let mut number = [0; 8];
        number.copy_from_slice(self.bytes(8)?);
        Ok(u64::from_le_bytes(number))
    }

    /// The change that begins with `kind`, or `None` if that is only a path for later ones.
    fn read(&mut self, kind: u8) -> io::Result<Option<(&'a str, Change<'a>)>> {
        let number = self.number()?;
        if kind == PATH {
            let path = std::str::from_utf8(self.bytes(number)?).ok();
            let is_inside = |path: &&str| {
                path.split('/').all(is_plain_component)
                    && path.split('/').count() <= MOST_COMPONENTS
            };
            let path = path.filter(is_inside);
            self.paths
                .push(path.ok_or_else(|| wrong("a path is not possible"))?);
            return Ok(None);
        }
        let path = usize::try_from(number).ok();
        let path = path.and_then(|number| self.paths.get(number).copied());
        let path = path.ok_or_else(|| wrong("a change has no path"))?;
        let change = match kind {
            CREATE => Change::Create,
            REMOVE => Change::Remove,
            MAKE_DIR => Change::MakeDir,
            REMOVE_DIR => Change::RemoveDir,
            WRITE => {
                let (offset, len) = (self.number()?, self.number()?);
                Change::Write(offset, self.bytes(len)?)
            }
            SET_LEN => Change::SetLen(self.number()?),
            RESERVE => Change::Reserve(self.number()?),
            _ => return Err(wrong("a change is not known")),
        };
        Ok(Some((path, change)))
    }
}

impl<'a> Iterator for Changes<'a> {
    type Item = io::Result<(&'a str, Change<'a>)>;

    fn next(&mut self) -> Option<Self::Item> {
        while let Some((kind, rest)) = self.rest.split_first() {
            self.rest = rest;
            match self.read(*kind) {
                Ok(None) => {}
                Ok(Some(change)) => return Some(Ok(change)),
                Err(error) => {
                    self.rest = &[];
                    return Some(Err(error));
                }
            }
        }
        None
    }
}

fn wrong(why: &str) -> io::Error {
    let text = format!("an entry of the cluster cannot be read: {why}");
    io::Error::new(io::ErrorKind::InvalidData, text)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHANGES: [(&str, Change<'static>); 9] = [
        ("streams", Change::MakeDir),
        ("streams/a", Change::Create),
        ("streams/a", Change::Reserve(1 << 40)),
        ("streams/a", Change::Write(70_000, b"hello")),
        ("b", Change::SetLen(3)),
        ("streams/a", Change::Write(0, b"")),
        ("b", Change::Remove),
        ("streams/a", Change::Remove),
        ("streams", Change::RemoveDir),
    ];

    fn entry() -> Vec<u8> {
        let mut draft = Draft::new();
        assert!(draft.is_empty());
        for (path, change) in CHANGES {
            draft.push(path, change);
        }
        assert!(!draft.is_empty());
        draft.finish()
    }

    #[test]
    fn the_changes_come_out_as_they_went_in() {
        let entry = entry();
        let changes = Changes::of(&entry).unwrap();
        let changes = changes.collect::<io::Result<Vec<_>>>().unwrap();
        assert_eq!(changes, CHANGES);
        let empty = Draft::new().finish();
        assert!(Changes::of(&empty).unwrap().next().is_none());
    }

    #[test]
    fn a_damaged_entry_is_not_applied_in_part() {
        let entry = entry();
        for at in 0..entry.len() {
            assert!(check_entry(&entry[..at]).is_err(), "cut at {at}");
            let mut damaged = entry.clone();
            damaged[at] ^= 0x10;
            assert!(check_entry(&damaged).is_err(), "byte {at}");
        }
        check_entry(&entry).unwrap();
    }

    /// Another node has no way to reach files outside of the directory.
    #[test]
    fn a_path_cannot_lead_outside() {
        let deep = ["a"; 17].join("/");
        for path in [
            "",
            "/etc/passwd",
            "..",
            "a/../../b",
            "a//b",
            "a/",
            ".",
            "a\0b",
            &deep,
        ] {
            let mut draft = Draft::new();
            draft.push(path, Change::Create);
            let entry = draft.finish();
            let change = Changes::of(&entry).unwrap().next().unwrap();
            let kind = change.unwrap_err().kind();
            assert_eq!(kind, io::ErrorKind::InvalidData, "{path:?}");
        }
    }

    /// The checksum fits, so this comes from a program with a mistake.
    #[test]
    fn nonsense_is_an_error() {
        let finish = |rest: &[u8]| {
            let mut draft = Draft::new();
            draft.bytes.extend_from_slice(rest);
            draft.finish()
        };
        let number = |number: u64| number.to_le_bytes();
        let path = [&[PATH][..], &number(1), b"a"].concat();
        let all = [
            vec![CREATE],
            [&[CREATE][..], &number(0)].concat(),
            [&path[..], &[CREATE], &number(1)].concat(),
            [&path[..], &[9], &number(0)].concat(),
            [&path[..], &[SET_LEN], &number(0)].concat(),
            [
                &path[..],
                &[WRITE],
                &number(0),
                &number(0),
                &number(u64::MAX),
                b"abc",
            ]
            .concat(),
            [&[PATH][..], &number(5), b"a"].concat(),
            [&[PATH][..], &number(1), &[0xFF]].concat(),
        ];
        for (place, rest) in all.iter().enumerate() {
            let entry = finish(rest);
            let mut changes = Changes::of(&entry).unwrap();
            assert!(changes.next().unwrap().is_err(), "{place}");
            assert!(changes.next().is_none(), "{place}");
        }
    }
}
