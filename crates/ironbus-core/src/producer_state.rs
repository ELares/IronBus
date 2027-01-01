// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a broker saves of the producers that number their messages.
//!
//! The numbers of the producers are in the log, on the messages themselves ([`crate::producer_mark`]). But a log can be long,
//! and its oldest messages are deleted at some point. So from time to time, the broker saves the last number of each producer
//! ([`crate::producer_seq`]), and up to which message in the log that is. A broker that starts takes these numbers, and then
//! those of the messages behind them.
//!
//! This module only lays the bytes out. The storage layer adds a checksum, so what arrives here is what was written.
//!
//! | Bytes | What |
//! | --- | --- |
//! | 1 | the version: 2. Version 1 is the older [`crate::producer_seq::decode_seq_snapshot`] |
//! | 8 | [`SavedProducers::covered`] |
//! | 4 | how many producers follow |
//!
//! and for each producer:
//!
//! | Bytes | What |
//! | --- | --- |
//! | 4 | how long its id is |
//! | any number | the id |
//! | 8 | its epoch |
//! | 1 | whether it has a last message: 0 or 1, or 2 if it has one, and [`SavedProducer::wanted`] is not empty |
//! | 8 + 8 | the number and the offset of its last message, or zeros |
//! | 8 + 8 | only after a 2: the first number that is accepted once more, and the first one after that which is not |
//!
//! Versions that do not know the 2 take the numbers from the newest messages.
//!
//! Numbers are little-endian.

use crate::types::Offset;
use std::ops::Range;

/// The version of this layout.
const VERSION: u8 = 2;

/// How many bytes there are in front of the producers.
const HEAD_LEN: usize = 1 + 8 + 4;

/// How many bytes a producer takes besides its id.
const PRODUCER_LEN: usize = 4 + 8 + 1 + 8 + 8;

/// The numbers of all producers of a log, as they were before one of its messages.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SavedProducers {
    /// They were like this before the message with this offset. What it and those behind it say comes on top.
    pub covered: Offset,
    /// The producer that has been silent for the longest time comes first.
    pub producers: Vec<SavedProducer>,
}

/// What is saved of a producer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SavedProducer {
    /// The id that it has chosen.
    pub producer_id: Vec<u8>,
    /// Its current session.
    pub epoch: u64,
    /// The number and the offset of its last message. That is the one with the highest number, also if earlier ones have come again after
    /// it. A new session has none at first, but it already fences the older ones.
    pub last: Option<(u64, Offset)>,
    /// The numbers up to this one that are accepted once more, because messages may be lost, see [`crate::producer_seq`]. Mostly there
    /// are none.
    pub wanted: Range<u64>,
}

/// These bytes are not what [`SavedProducers::encode`] has made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProducerStateError {
    /// A later version of the broker has written them.
    UnsupportedVersion(u8),
    /// They end too early or too late, or say something impossible.
    Malformed,
}

impl core::fmt::Display for ProducerStateError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            ProducerStateError::UnsupportedVersion(version) => {
                write!(
                    f,
                    "version {version} of the saved producers is not supported"
                )
            }
            ProducerStateError::Malformed => write!(f, "the saved producers are malformed"),
        }
    }
}

impl std::error::Error for ProducerStateError {}

impl SavedProducers {
    /// The bytes for this.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let count = u32::try_from(self.producers.len()).unwrap_or(u32::MAX);
        let lens = self
            .producers
            .iter()
            .map(|p| PRODUCER_LEN + p.producer_id.len());
        let mut out = Vec::with_capacity(HEAD_LEN + lens.sum::<usize>());
        out.push(VERSION);
        out.extend_from_slice(&self.covered.get().to_le_bytes());
        out.extend_from_slice(&count.to_le_bytes());
        for producer in &self.producers {
            let id_len = u32::try_from(producer.producer_id.len()).unwrap_or(u32::MAX);
            let (number, offset) = producer.last.unwrap_or((0, Offset::ZERO));
            out.extend_from_slice(&id_len.to_le_bytes());
            out.extend_from_slice(&producer.producer_id);
            out.extend_from_slice(&producer.epoch.to_le_bytes());
            let has_wanted = producer.last.is_some() && !producer.wanted.is_empty();
            out.push(u8::from(producer.last.is_some()) + u8::from(has_wanted));
            out.extend_from_slice(&number.to_le_bytes());
            out.extend_from_slice(&offset.get().to_le_bytes());
            if has_wanted {
                out.extend_from_slice(&producer.wanted.start.to_le_bytes());
                out.extend_from_slice(&producer.wanted.end.to_le_bytes());
            }
        }
        out
    }

    /// Reads what [`SavedProducers::encode`] has made.
    ///
    /// # Errors
    /// Returns [`ProducerStateError`] if it did not make this.
    pub fn decode(bytes: &[u8]) -> Result<SavedProducers, ProducerStateError> {
        let mut rest = Rest(bytes);
        let [version] = rest.take()?;
        if version != VERSION {
            return Err(ProducerStateError::UnsupportedVersion(version));
        }
        let covered = Offset::new(rest.number()?);
        let count = u32::from_le_bytes(rest.take()?);
        // The number of producers is not trusted: each of them must be there before it takes memory.
        let mut producers = Vec::new();
        for _ in 0..count {
            producers.push(rest.producer()?);
        }
        match rest.0 {
            [] => Ok(SavedProducers { covered, producers }),
            _ => Err(ProducerStateError::Malformed),
        }
    }
}

/// What is left to read.
struct Rest<'a>(&'a [u8]);

impl<'a> Rest<'a> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N], ProducerStateError> {
        let (taken, rest) = self
            .0
            .split_first_chunk()
            .ok_or(ProducerStateError::Malformed)?;
        self.0 = rest;
        Ok(*taken)
    }

    fn number(&mut self) -> Result<u64, ProducerStateError> {
        self.take().map(u64::from_le_bytes)
    }

    fn bytes(&mut self, len: u32) -> Result<&'a [u8], ProducerStateError> {
        let len = usize::try_from(len).map_err(|_| ProducerStateError::Malformed)?;
        if len > self.0.len() {
            return Err(ProducerStateError::Malformed);
        }
        let (taken, rest) = self.0.split_at(len);
        self.0 = rest;
        Ok(taken)
    }

    fn producer(&mut self) -> Result<SavedProducer, ProducerStateError> {
        let id_len = u32::from_le_bytes(self.take()?);
        let producer_id = self.bytes(id_len)?.to_vec();
        let epoch = self.number()?;
        let [has_last] = self.take()?;
        let (number, offset) = (self.number()?, Offset::new(self.number()?));
        let wanted = match has_last {
            2 => self.number()?..self.number()?,
            _ => 0..0,
        };
        let fits = !wanted.is_empty() && wanted.end - 1 <= number;
        let last = match has_last {
            0 => None,
            1 => Some((number, offset)),
            2 if fits => Some((number, offset)),
            _ => return Err(ProducerStateError::Malformed),
        };
        Ok(SavedProducer {
            producer_id,
            epoch,
            last,
            wanted,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn example() -> SavedProducers {
        SavedProducers {
            covered: Offset::new(0x0504),
            producers: vec![
                SavedProducer {
                    producer_id: b"billing".to_vec(),
                    epoch: 3,
                    last: Some((8, Offset::new(0x0302))),
                    wanted: 0..0,
                },
                SavedProducer {
                    producer_id: b"a".to_vec(),
                    epoch: 1,
                    last: None,
                    wanted: 0..0,
                },
                SavedProducer {
                    producer_id: b"b".to_vec(),
                    epoch: 1,
                    last: Some((9, Offset::new(0x0201))),
                    wanted: 5..8,
                },
            ],
        }
    }

    /// Files are read by later versions, so these bytes can't change.
    #[test]
    fn the_layout_is_fixed() {
        let expected = [
            &b"\x02\x04\x05\0\0\0\0\0\0\x03\0\0\0"[..],
            b"\x07\0\0\0billing\x03\0\0\0\0\0\0\0\x01\x08\0\0\0\0\0\0\0\x02\x03\0\0\0\0\0\0",
            b"\x01\0\0\0a\x01\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0",
            b"\x01\0\0\0b\x01\0\0\0\0\0\0\0\x02\x09\0\0\0\0\0\0\0\x01\x02\0\0\0\0\0\0",
            b"\x05\0\0\0\0\0\0\0\x08\0\0\0\0\0\0\0",
        ];
        assert_eq!(example().encode(), expected.concat());
    }

    #[test]
    fn something_else_is_refused() {
        let bytes = example().encode();
        assert_eq!(SavedProducers::decode(&bytes), Ok(example()));
        let malformed = Err(ProducerStateError::Malformed);
        for len in 0..bytes.len() {
            assert_eq!(SavedProducers::decode(&bytes[..len]), malformed, "{len}");
        }
        let longer = [&bytes[..], b"\0"].concat();
        assert_eq!(SavedProducers::decode(&longer), malformed);
        let mut other = bytes.clone();
        other[0] = 1;
        let unsupported = Err(ProducerStateError::UnsupportedVersion(1));
        assert_eq!(SavedProducers::decode(&other), unsupported);
        // Whether the first producer has a last message is neither yes nor no.
        let mut other = bytes.clone();
        other[13 + 4 + 7 + 8] = 3;
        assert_eq!(SavedProducers::decode(&other), malformed);
        // If some are accepted once more, these are numbers that were used before.
        let (from, to) = (bytes.len() - 16, bytes.len() - 8);
        for (at, number, is_possible) in [
            (from, 7, true),
            (from, 8, false),
            (from, 9, false),
            (to, 10, true),
            (to, 11, false),
            (to, 5, false),
        ] {
            let mut other = bytes.clone();
            other[at] = number;
            let is_right = SavedProducers::decode(&other).is_ok();
            assert_eq!(is_right, is_possible, "{at}: {number}");
        }
    }

    /// The number of producers can be any number, and so can the length of an id.
    #[test]
    fn a_wrong_number_takes_no_memory() {
        let mut bytes = SavedProducers::default().encode();
        bytes[9..13].fill(0xff);
        let malformed = Err(ProducerStateError::Malformed);
        assert_eq!(SavedProducers::decode(&bytes), malformed);
        bytes.extend([0xff; 100]);
        assert_eq!(SavedProducers::decode(&bytes), malformed);
    }

    proptest! {
        #[test]
        fn what_is_saved_comes_back(
            covered in any::<u64>(),
            producers in proptest::collection::vec(
                (
                    proptest::collection::vec(any::<u8>(), 0..300),
                    any::<u64>(),
                    proptest::option::of((any::<u64>(), any::<u64>(), any::<(u64, u64)>())),
                ),
                0..20,
            ),
        ) {
            type Last = Option<(u64, u64, (u64, u64))>;
            let producer = |(producer_id, epoch, last): (Vec<u8>, u64, Last)| SavedProducer {
                producer_id,
                epoch,
                last: last.map(|(number, offset, _)| (number, Offset::new(offset))),
                wanted: last
                    .map(|(number, _, (from, to))| from..to.min(number.saturating_add(1)))
                    .filter(|wanted| !wanted.is_empty())
                    .unwrap_or(0..0),
            };
            let saved = SavedProducers {
                covered: Offset::new(covered),
                producers: producers.into_iter().map(producer).collect(),
            };
            prop_assert_eq!(SavedProducers::decode(&saved.encode()), Ok(saved));
        }

        #[test]
        fn any_bytes_can_be_decoded(
            count in 0..5_u32,
            mut bytes in proptest::collection::vec(any::<u8>(), 0..300),
            has_header in any::<bool>(),
        ) {
            if has_header && bytes.len() >= 13 {
                bytes[0] = VERSION;
                bytes[9..13].copy_from_slice(&count.to_le_bytes());
            }
            if let Ok(saved) = SavedProducers::decode(&bytes) {
                prop_assert_eq!(saved.encode(), bytes);
            }
        }
    }
}
