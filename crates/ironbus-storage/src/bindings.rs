// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which subjects belong to which stream: patterns such as `orders.>`, each bound to a stream.
//!
//! [`Bindings`] keeps them in [`BINDINGS_FILE`] in the data directory, whatever the storage mode, and as a [`SublistSnapshot`]
//! that all connections find the stream for a message with. The two always say the same. A change is in the file, and synced,
//! before anybody can see it, so it is there after a restart too if somebody has heard that it was made. If a change fails,
//! nothing has changed.
//!
//! There is no file as long as nobody has bound a subject, or if there will be no restart ([`Filesystem::is_ephemeral`]).

use std::fmt;
use std::sync::Arc;

use ironbus_core::sublist::{Sublist, SublistBuilder, SublistError, SublistSnapshot};

use crate::checkpoint::{BindingsCheckpoint, RecoveredCheckpoint, BINDINGS_PAYLOAD};
use crate::fs::Filesystem;
use crate::io::RandomAccessFile as _;
use crate::segment::StorageError;
use crate::streamset::StreamId;

/// The name of the file.
pub const BINDINGS_FILE: &str = "bindings.ckpt";

/// The first byte of what is in the file. A broker does not start if it finds another one, because it would lose bindings then.
const VERSION: u8 = 1;

/// A pattern and the stream that it is bound to.
pub type Binding = (String, StreamId);

/// Why a subject could not be bound, or not be unbound.
#[derive(Debug)]
pub enum BindError {
    /// The pattern is not a valid one, or there would be too many wildcards in all patterns together.
    Refused(SublistError),
    /// The bindings would not fit into the file.
    Full {
        /// How many bytes fit into it.
        max_bytes: usize,
    },
    /// The file could not be written.
    Storage(StorageError),
}

impl fmt::Display for BindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BindError::Refused(error) => write!(f, "{error}"),
            BindError::Full { max_bytes } => {
                write!(f, "the bindings would take up more than {max_bytes} bytes")
            }
            BindError::Storage(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for BindError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            BindError::Refused(error) => Some(error),
            BindError::Full { .. } => None,
            BindError::Storage(error) => Some(error),
        }
    }
}

impl From<SublistError> for BindError {
    fn from(error: SublistError) -> BindError {
        BindError::Refused(error)
    }
}

impl From<StorageError> for BindError {
    fn from(error: StorageError) -> BindError {
        BindError::Storage(error)
    }
}

impl From<std::io::Error> for BindError {
    fn from(error: std::io::Error) -> BindError {
        BindError::Storage(error.into())
    }
}

/// All bindings of a broker.
pub struct Bindings<F: Filesystem> {
    /// In the order in which they were made. A pattern can be bound to several streams, but then no message can be published
    /// to the subjects that it matches.
    entries: Vec<Binding>,
    /// Each change makes a new version of it, by which a connection knows that what it remembers is out of date.
    snapshot: Arc<SublistSnapshot<StreamId>>,
    /// `None` before the first change since the start.
    file: Option<BindingsCheckpoint<F::File>>,
    /// Whether the file has these bindings, and is synced. That is not known after a start, because the last write can have
    /// failed just there, and neither after a write that has failed.
    is_saved: bool,
}

impl<F: Filesystem> Bindings<F> {
    /// Reads the bindings in the data directory `fs`. Also says whether the file is damaged so much that none can be read.
    ///
    /// The streams need not exist. The first message for one of them creates it.
    ///
    /// # Errors
    /// [`StorageError::Io`] if the file cannot be read, or if this version of the broker does not understand what is in it.
    /// [`StorageError::NotWhole`] if it is damaged and must not be ([`Filesystem::must_be_whole`]).
    pub fn open(fs: &F) -> Result<(Bindings<F>, bool), StorageError> {
        let mut bindings = Bindings {
            entries: Vec::new(),
            snapshot: Arc::new(SublistSnapshot::empty()),
            file: None,
            is_saved: !fs.exists(BINDINGS_FILE)?,
        };
        if bindings.is_saved {
            return Ok((bindings, false));
        }
        let (_, state) = BindingsCheckpoint::open_in(fs, BINDINGS_FILE)?;
        let is_damaged = state.is_damaged();
        if let RecoveredCheckpoint::Valid(saved) = state {
            let refuse = |why: &str| {
                let text = format!(
                    "the subject bindings in {BINDINGS_FILE} cannot be used ({why}); refusing to go on, because they would \
                     be lost"
                );
                StorageError::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, text))
            };
            let entries = decode(&saved)
                .ok_or_else(|| refuse("they are not of a version that this one knows"))?;
            let sublist = sublist_of(&entries).map_err(|error| refuse(&error.to_string()))?;
            bindings.snapshot.store(sublist);
            bindings.entries = entries;
        }
        Ok((bindings, is_damaged))
    }

    /// All bindings, in the order in which they were made.
    #[must_use]
    pub fn entries(&self) -> &[Binding] {
        &self.entries
    }

    /// What finds the stream for a subject. It always has the current bindings.
    #[must_use]
    pub fn snapshot(&self) -> &Arc<SublistSnapshot<StreamId>> {
        &self.snapshot
    }

    /// Says whether [`Bindings::bind`] would refuse to bind `pattern` to `stream`. So nobody has to create a stream for
    /// nothing.
    ///
    /// # Errors
    /// [`BindError::Refused`] or [`BindError::Full`].
    pub fn check(&self, pattern: &str, stream: &StreamId) -> Result<(), BindError> {
        let new = (pattern.to_string(), stream.clone());
        if self.entries.contains(&new) {
            return Ok(());
        }
        let mut entries = self.entries.clone();
        entries.push(new);
        sublist_of(&entries)?;
        encode_all(&entries).map(drop)
    }

    /// Binds `pattern` to `stream`. Returns whether it was not bound to it before.
    ///
    /// # Errors
    /// [`BindError`]. Nothing has changed then.
    pub fn bind(&mut self, fs: &F, pattern: &str, stream: StreamId) -> Result<bool, BindError> {
        let new = (pattern.to_string(), stream);
        if self.entries.contains(&new) {
            self.save_what_is_there(fs)?;
            return Ok(false);
        }
        let mut entries = self.entries.clone();
        entries.push(new);
        self.replace(fs, entries)?;
        Ok(true)
    }

    /// Unbinds `pattern` from `stream`. Returns whether it was bound to it. Its other bindings stay, and so do the stream and
    /// its messages.
    ///
    /// # Errors
    /// [`BindError`]. Nothing has changed then.
    pub fn unbind(&mut self, fs: &F, pattern: &str, stream: &StreamId) -> Result<bool, BindError> {
        let is_other = |(p, s): &&Binding| p != pattern || s != stream;
        let entries: Vec<_> = self.entries.iter().filter(is_other).cloned().collect();
        if entries.len() == self.entries.len() {
            self.save_what_is_there(fs)?;
            return Ok(false);
        }
        self.replace(fs, entries)?;
        Ok(true)
    }

    fn replace(&mut self, fs: &F, entries: Vec<Binding>) -> Result<(), BindError> {
        let sublist = sublist_of(&entries)?;
        self.save(fs, &entries)?;
        self.entries = entries;
        self.snapshot.store(sublist);
        Ok(())
    }

    /// Whoever hears that nothing had to be changed relies on it, also after a restart.
    /// Writes all of them again, although there is nothing new. If the file is gone or damaged, it is as it should be again.
    ///
    /// # Errors
    /// [`BindError::Storage`].
    pub fn save_again(&mut self, fs: &F) -> Result<(), BindError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        // Somebody can have removed it.
        self.file = None;
        self.is_saved = false;
        self.save_what_is_there(fs)
    }

    fn save_what_is_there(&mut self, fs: &F) -> Result<(), BindError> {
        if self.is_saved {
            return Ok(());
        }
        let entries = self.entries.clone();
        self.save(fs, &entries)
    }

    fn save(&mut self, fs: &F, entries: &[Binding]) -> Result<(), BindError> {
        let encoded = encode_all(entries)?;
        if fs.is_ephemeral() {
            return Ok(());
        }
        self.is_saved = false;
        let file = match &mut self.file {
            Some(file) => file,
            none => none.insert(open_for_changes(fs)?),
        };
        file.write(&encoded)?;
        self.is_saved = true;
        Ok(())
    }
}

/// Opens the file for the first change since the start, or creates it. The change replaces the older one of the two copies that
/// the file has, so the newer one has to be synced before.
fn open_for_changes<F: Filesystem>(fs: &F) -> Result<BindingsCheckpoint<F::File>, StorageError> {
    let file = if fs.exists(BINDINGS_FILE)? {
        fs.open(BINDINGS_FILE)?
    } else {
        fs.create_new(BINDINGS_FILE)?
    };
    file.sync_all()?;
    fs.sync_dir()?;
    Ok(BindingsCheckpoint::open(file)?.0)
}

fn sublist_of(entries: &[Binding]) -> Result<Sublist<StreamId>, SublistError> {
    let mut sublist = SublistBuilder::new();
    for (pattern, stream) in entries {
        let inserted = sublist.insert(pattern, stream.clone());
        inserted.map_err(SublistError::InvalidPattern)?;
    }
    sublist.build(0)
}

/// A byte for the version, the number of bindings, and for each one the pattern and the name of the stream. The default stream has
/// an empty one. Each length and the number have four bytes. All of it together always has less than 64 KiB in the file.
fn encode(entries: &[Binding]) -> Vec<u8> {
    let number = |n: usize| u32::try_from(n).unwrap_or(u32::MAX).to_le_bytes();
    let mut out = vec![VERSION];
    out.extend_from_slice(&number(entries.len()));
    for (pattern, stream) in entries {
        for text in [pattern, stream.name()] {
            out.extend_from_slice(&number(text.len()));
            out.extend_from_slice(text.as_bytes());
        }
    }
    out
}

/// The same, unless it is too much for the file.
fn encode_all(entries: &[Binding]) -> Result<Vec<u8>, BindError> {
    let encoded = encode(entries);
    if encoded.len() > BINDINGS_PAYLOAD {
        return Err(BindError::Full {
            max_bytes: BINDINGS_PAYLOAD,
        });
    }
    Ok(encoded)
}

/// `None` if this is not what [`encode`] returns.
fn decode(saved: &[u8]) -> Option<Vec<Binding>> {
    let mut rest = saved.strip_prefix(&[VERSION])?;
    let number = |rest: &mut &[u8]| {
        let (number, after) = (rest.get(..4)?, rest.get(4..)?);
        *rest = after;
        usize::try_from(u32::from_le_bytes(number.try_into().ok()?)).ok()
    };
    let mut entries = Vec::new();
    for _ in 0..number(&mut rest)? {
        let mut text = || {
            let len = number(&mut rest)?;
            let (text, after) = (rest.get(..len)?, rest.get(len..)?);
            rest = after;
            std::str::from_utf8(text).ok()
        };
        let (pattern, stream) = (text()?, text()?);
        let stream = match stream {
            "" => StreamId::default_stream(),
            name => StreamId::named(name).ok()?,
        };
        entries.push((pattern.to_string(), stream));
    }
    rest.is_empty().then_some(entries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fault::FaultFs;
    use crate::fs::InMemoryFs;
    use crate::sim::{seeds, SplitMix64};
    use ironbus_core::subject::{Subject, SubjectPattern};

    const PATTERNS: [&str; 6] = ["a.>", "a.*", "a.b", "*.b", "c", ">"];
    const SUBJECTS: [&str; 5] = ["a.b", "a.c", "c", "a.b.c", "d"];

    fn stream(name: &str) -> StreamId {
        StreamId::named(name).unwrap_or(StreamId::default_stream())
    }

    fn open<F: Filesystem>(fs: &F) -> Bindings<F> {
        let (bindings, is_damaged) = Bindings::open(fs).unwrap();
        assert!(!is_damaged);
        bindings
    }

    /// What is in memory always says the same: the snapshot finds the streams of all patterns that match a subject.
    fn check<F: Filesystem>(bindings: &Bindings<F>, expected: &[Binding], context: &str) {
        assert_eq!(bindings.entries(), expected, "{context}");
        for subject in SUBJECTS {
            let parsed = Subject::parse_literal(subject).unwrap();
            let matches = |pattern: &str| SubjectPattern::parse(pattern).unwrap().matches(&parsed);
            let mut streams: Vec<_> = expected.iter().filter(|(p, _)| matches(p)).collect();
            streams.sort_by_key(|(_, stream)| stream);
            let mut found = bindings.snapshot().match_subject(&parsed);
            found.sort();
            assert!(
                found.iter().eq(streams.iter().map(|(_, stream)| stream)),
                "{context}, {subject}"
            );
        }
    }

    /// Binds and unbinds at random, with restarts, power losses, and syncs that fail. Who hears that it worked can rely on it.
    /// A change that has failed changes nothing, but the next start can find it.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn the_bindings_are_what_was_bound() {
        for seed in seeds(0..300) {
            let mut random = SplitMix64::new(seed);
            let mut below = |n: u64| usize::try_from(random.next_u64() % n).unwrap();
            let disk = InMemoryFs::new();
            let (mut fs, mut control) = FaultFs::new(disk.clone());
            let mut bindings = open(&fs);
            let mut expected: Vec<Binding> = Vec::new();
            // Everything that a start can find.
            let mut possible = vec![expected.clone()];
            for step in 0..60 {
                let context = format!("seed {seed}, step {step}");
                let (pattern, stream) = (PATTERNS[below(6)], stream(["", "s", "t"][below(3)]));
                let binding = (pattern.to_string(), stream.clone());
                let is_there = expected.contains(&binding);
                let mut changed = expected.clone();
                control.set_fail_sync(below(3) == 0);
                control.set_fail_sync_dir(below(6) == 0);
                let (result, is_change) = if below(2) == 0 {
                    if !is_there {
                        changed.push(binding);
                    }
                    (bindings.bind(&fs, pattern, stream), !is_there)
                } else {
                    changed.retain(|other| *other != binding);
                    (bindings.unbind(&fs, pattern, &stream), is_there)
                };
                control.set_fail_sync(false);
                control.set_fail_sync_dir(false);
                match result {
                    Ok(has_changed) => {
                        assert_eq!(has_changed, is_change, "{context}");
                        expected = changed;
                        possible = vec![expected.clone()];
                    }
                    Err(BindError::Storage(_)) => possible.push(changed),
                    Err(error) => panic!("{context}: {error}"),
                }
                check(&bindings, &expected, &context);
                if below(4) == 0 {
                    if below(2) == 0 {
                        disk.simulate_power_loss_with(SplitMix64::new(seed + step).next_u64());
                    }
                    (fs, control) = FaultFs::new(disk.clone());
                    bindings = open(&fs);
                    expected = bindings.entries().to_vec();
                    assert!(possible.contains(&expected), "{context}: {expected:?}");
                    check(&bindings, &expected, &context);
                }
            }
        }
    }

    /// The first change after a start replaces the older one of the two copies in the file. The newer one is synced before, because
    /// a disk that loses its power during the change could lose both of them.
    #[test]
    fn what_a_start_has_found_is_synced_before_the_first_change() {
        let disk = InMemoryFs::new();
        let (fs, control) = FaultFs::new(disk.clone());
        let mut bindings = open(&fs);
        assert!(bindings.bind(&fs, "a", stream("s")).unwrap());
        control.set_fail_sync(true);
        assert!(bindings.bind(&fs, "b", stream("s")).is_err());
        control.set_fail_sync(false);
        let mut bindings = open(&fs);
        let found = bindings.entries().to_vec();
        assert_eq!(found.len(), 2);
        control.set_fail_write(true);
        assert!(bindings.bind(&fs, "c", stream("s")).is_err());
        disk.simulate_power_loss();
        assert_eq!(open(&disk).entries(), found);
    }

    /// There is no file before the first binding. One that has no binding left is not deleted.
    #[test]
    fn the_file_is_made_when_it_is_needed() {
        let fs = InMemoryFs::new();
        let mut bindings = open(&fs);
        assert!(!bindings.unbind(&fs, "a.>", &stream("s")).unwrap());
        for pattern in ["a..b", "", ">.a"] {
            let error = bindings.bind(&fs, pattern, stream("s")).unwrap_err();
            assert!(matches!(error, BindError::Refused(_)), "{error}");
        }
        assert!(!fs.exists(BINDINGS_FILE).unwrap());
        assert!(bindings.bind(&fs, "a.>", stream("s")).unwrap());
        assert!(!bindings.bind(&fs, "a.>", stream("s")).unwrap());
        assert!(bindings.unbind(&fs, "a.>", &stream("s")).unwrap());
        assert!(fs.exists(BINDINGS_FILE).unwrap());
        check(&open(&fs), &[], "all are gone");
    }

    /// If there is no room for another binding, the others stay, and there is room again when one of them goes.
    #[test]
    #[cfg_attr(miri, ignore = "takes too long")]
    fn the_file_can_be_full() {
        let fs = InMemoryFs::new();
        let mut bindings = open(&fs);
        let long = |first: &str| format!("{first}{}", "x".repeat(20_000));
        for first in ["a", "b", "c"] {
            assert!(bindings.bind(&fs, &long(first), stream("s")).unwrap());
        }
        let version = bindings.snapshot().generation();
        let error = bindings.bind(&fs, &long("d"), stream("s")).unwrap_err();
        let is_full =
            matches!(error, BindError::Full { max_bytes } if max_bytes == BINDINGS_PAYLOAD);
        assert!(is_full, "{error}");
        assert_eq!(bindings.snapshot().generation(), version);
        assert_eq!(open(&fs).entries(), bindings.entries());
        assert!(bindings.unbind(&fs, &long("b"), &stream("s")).unwrap());
        assert!(bindings.bind(&fs, &long("d"), stream("s")).unwrap());
        let expected = ["a", "c", "d"].map(|first| (long(first), stream("s")));
        assert_eq!(open(&fs).entries(), expected);
    }

    /// What is in the file is either read completely, or the start is refused.
    #[test]
    fn no_binding_is_lost_silently() {
        let entries = [("a.>", "s"), ("b", ""), ("*.c", "t")];
        let entries = entries.map(|(p, s)| (p.to_string(), stream(s)));
        let saved = encode(&entries);
        assert_eq!(decode(&saved).as_deref(), Some(&entries[..]));
        for len in 0..saved.len() {
            assert_eq!(decode(&saved[..len]), None, "{len}");
        }
        assert_eq!(decode(&[&saved[..], b"x"].concat()), None);
        assert_eq!(decode(&[&[2], &saved[1..]].concat()), None);

        let start = |saved: &[u8]| {
            let fs = InMemoryFs::new();
            open_for_changes(&fs).unwrap().write(saved).unwrap();
            Bindings::open(&fs).map(|(bindings, _)| bindings.entries().len())
        };
        assert_eq!(start(&saved).unwrap(), 3);
        let not_valid = encode(&[("a..b".to_string(), stream("s"))]);
        for saved in [&saved[1..], &not_valid] {
            let error = start(saved).unwrap_err().to_string();
            assert!(error.contains(BINDINGS_FILE), "{error}");
        }
    }

    /// If both copies in the file are damaged, nobody knows any more what was bound. The caller hears of it.
    #[test]
    fn the_file_can_be_damaged() {
        let fs = InMemoryFs::new();
        let mut bindings = open(&fs);
        for pattern in ["a", "b"] {
            bindings.bind(&fs, pattern, stream("s")).unwrap();
        }
        let file = fs.open(BINDINGS_FILE).unwrap();
        // The second change is in the first copy.
        let second_copy = file.len().unwrap() / 2;
        for (copy, left, is_all_lost) in [(0, 1, false), (second_copy, 0, true)] {
            file.write_all_at(&[0xff], copy + 12).unwrap();
            let (bindings, is_damaged) = Bindings::open(&fs).unwrap();
            assert_eq!((bindings.entries().len(), is_damaged), (left, is_all_lost));
        }
        let (mut bindings, _) = Bindings::open(&fs).unwrap();
        assert!(bindings.bind(&fs, "c", stream("s")).unwrap());
        assert_eq!(open(&fs).entries().len(), 1);
    }
}
