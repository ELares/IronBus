// SPDX-License-Identifier: MIT OR Apache-2.0
//! The mark on a message in the log that says who has published it, and as which of its messages.
//!
//! A producer can number its messages ([`crate::producer_seq`]), so that the broker recognises one that is sent again. For
//! that, the broker has to know the last number of each producer, also after a crash. So a numbered message takes its number
//! along into the log. Either both of them are on the disk or neither is, and nothing else has to be written for a message.
//!
//! The mark lies behind the headers of the message and is a part of them for the record, so their checksum covers it, and at
//! rest they are encrypted together. [`RecordFlags::HAS_PRODUCER`] says that there is one. No client ever sees it: whoever
//! reads messages from a log gets the two apart ([`split`]), and a client that takes whole records gets them without marks
//! ([`crate::codec::append_without_producer`]). Such a record needs checksums of its own. They are in the mark, too, so
//! nobody has to read the message again for them.
//!
//! Only the end of a mark is known, so that is where it says what it is:
//!
//! | Bytes | What |
//! | --- | --- |
//! | any number | the id of the producer |
//! | 8 | the xxh3-64 of the message, only in a mark of kind 2 |
//! | 4 | the CRC-32C of the message |
//! | 8 | the epoch of the producer |
//! | 8 | the number of the message |
//! | 4 | how long the id is |
//! | 1 | the kind of mark: 2 if a record of the message has both checksums, otherwise 1 |
//!
//! Numbers are little-endian. The checksums are those of the key, the headers and the payload as they are stored, but
//! without the mark ([`BodyChecksums`]).

use crate::codec::BodyChecksums;
use crate::types::RecordFlags;

/// A mark with the CRC-32C only.
const ONE_CHECKSUM: u8 = 1;

/// A mark with both checksums.
const TWO_CHECKSUMS: u8 = 2;

/// How many bytes the second checksum has.
const XXH3_LEN: usize = 8;

/// How long the longer kind of mark is without the id.
pub const MAX_LEN_WITHOUT_ID: usize = XXH3_LEN + 4 + 8 + 8 + 4 + 1;

/// Who has published a message, and as which of its messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProducerMark<'a> {
    /// The id that the producer has chosen.
    pub producer_id: &'a [u8],
    /// Which session of the producer it was. A later one has a higher epoch.
    pub epoch: u64,
    /// The number of the message.
    pub seq: u64,
}

impl<'a> ProducerMark<'a> {
    /// The headers of a message with this mark behind them. The checksums are those of the message without it.
    #[must_use]
    pub fn behind(&self, headers: &[u8], checksums: BodyChecksums) -> Vec<u8> {
        let (kind, start) = match checksums.xxh3 {
            None => (ONE_CHECKSUM, XXH3_LEN),
            Some(_) => (TWO_CHECKSUMS, 0),
        };
        let id_len = u32::try_from(self.producer_id.len()).unwrap_or(u32::MAX);
        let mut fixed = [kind; MAX_LEN_WITHOUT_ID];
        fixed[..8].copy_from_slice(&checksums.xxh3.unwrap_or(0).to_le_bytes());
        fixed[8..12].copy_from_slice(&checksums.body_crc.to_le_bytes());
        fixed[12..20].copy_from_slice(&self.epoch.to_le_bytes());
        fixed[20..28].copy_from_slice(&self.seq.to_le_bytes());
        fixed[28..32].copy_from_slice(&id_len.to_le_bytes());
        [headers, self.producer_id, &fixed[start..]].concat()
    }

    /// Reads a mark that has been [`split`] off.
    #[must_use]
    pub fn decode(mark: &'a [u8]) -> Option<ProducerMark<'a>> {
        read(mark).map(|found| found.mark)
    }
}

/// What the headers of a stored record with a mark consist of.
pub(crate) struct Marked<'a> {
    /// Those of the client.
    pub(crate) headers: &'a [u8],
    pub(crate) mark: ProducerMark<'a>,
    /// Those of the message without the mark.
    pub(crate) checksums: BodyChecksums,
}

impl Marked<'_> {
    /// The flags that the record would have without the mark. It can be the mark that makes it long enough for a second
    /// checksum.
    pub(crate) fn flags_without(&self, stored: RecordFlags) -> RecordFlags {
        let flags = stored.without(RecordFlags::HAS_PRODUCER.with(RecordFlags::HAS_XXH3));
        match self.checksums.xxh3 {
            None => flags,
            Some(_) => flags.with(RecordFlags::HAS_XXH3),
        }
    }
}

/// Finds the mark at the end of `stored`.
pub(crate) fn read(stored: &[u8]) -> Option<Marked<'_>> {
    let (kind, rest) = stored.split_last()?;
    let (rest, id_len) = rest.split_last_chunk()?;
    let (rest, seq) = rest.split_last_chunk()?;
    let (rest, epoch) = rest.split_last_chunk()?;
    let (rest, body_crc) = rest.split_last_chunk()?;
    let (rest, xxh3) = match *kind {
        ONE_CHECKSUM => (rest, None),
        TWO_CHECKSUMS => {
            let (rest, xxh3) = rest.split_last_chunk()?;
            (rest, Some(u64::from_le_bytes(*xxh3)))
        }
        _ => return None,
    };
    let id_len = usize::try_from(u32::from_le_bytes(*id_len)).ok()?;
    let (headers, producer_id) = rest.split_at(rest.len().checked_sub(id_len)?);
    Some(Marked {
        headers,
        mark: ProducerMark {
            producer_id,
            epoch: u64::from_le_bytes(*epoch),
            seq: u64::from_le_bytes(*seq),
        },
        checksums: BodyChecksums {
            body_crc: u32::from_le_bytes(*body_crc),
            xxh3,
        },
    })
}

/// Splits the headers of a stored record into those of the client and the mark behind them, which is empty if there is none.
/// The flags are then those of a message without a mark.
#[must_use]
pub fn split(flags: RecordFlags, stored: &[u8]) -> (RecordFlags, &[u8], &[u8]) {
    if !flags.contains(RecordFlags::HAS_PRODUCER) {
        return (flags, stored, &[]);
    }
    // Only this module makes marks, so there always is one if the flag says so.
    let Some(found) = read(stored) else {
        return (flags.without(RecordFlags::HAS_PRODUCER), stored, &[]);
    };
    let mark = &stored[found.headers.len()..];
    (found.flags_without(flags), found.headers, mark)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MARK: ProducerMark<'_> = ProducerMark {
        producer_id: b"billing",
        epoch: 3,
        seq: 0x0102,
    };

    const SHORT: BodyChecksums = BodyChecksums {
        body_crc: 0xa1a2_a3a4,
        xxh3: None,
    };

    const LONG: BodyChecksums = BodyChecksums {
        body_crc: 0xa1a2_a3a4,
        xxh3: Some(0xb1b2_b3b4_b5b6_b7b8),
    };

    /// Logs are read by later versions, so these bytes can't change.
    #[test]
    fn a_mark_has_a_fixed_layout() {
        let fixed = b"\xa4\xa3\xa2\xa1\x03\0\0\0\0\0\0\0\x02\x01\0\0\0\0\0\0\x07\0\0\0";
        let short = [&b"hdbilling"[..], fixed, &[1]].concat();
        assert_eq!(MARK.behind(b"hd", SHORT), short);
        let xxh3 = b"\xb8\xb7\xb6\xb5\xb4\xb3\xb2\xb1";
        let long = [&b"hdbilling"[..], xxh3, fixed, &[2]].concat();
        assert_eq!(MARK.behind(b"hd", LONG), long);
    }

    #[test]
    fn a_marked_message_comes_apart_again() {
        let compressed = RecordFlags::COMPRESSED;
        for producer_id in [&b""[..], b"p", &[0xff; 256], &vec![1; 70_000]] {
            for headers in [&b""[..], b"hd", &[1; 300]] {
                for checksums in [SHORT, LONG] {
                    let mark = ProducerMark {
                        producer_id,
                        epoch: u64::MAX,
                        seq: u64::MAX - 1,
                    };
                    let stored = mark.behind(headers, checksums);
                    // The record has a second checksum, but maybe only because of the mark.
                    let long = compressed.with(RecordFlags::HAS_XXH3);
                    let (flags, found, rest) = split(long.with(RecordFlags::HAS_PRODUCER), &stored);
                    let is_long = checksums == LONG;
                    assert_eq!(flags, if is_long { long } else { compressed });
                    assert_eq!(found, headers);
                    assert_eq!([found, rest].concat(), stored);
                    assert_eq!(ProducerMark::decode(rest), Some(mark));
                    assert_eq!(read(&stored).unwrap().checksums, checksums);
                }
            }
        }
    }

    /// Any headers can end with bytes that look like a mark.
    #[test]
    fn only_the_flag_says_that_there_is_a_mark() {
        let headers = MARK.behind(b"hd", SHORT);
        let found = split(RecordFlags::HAS_KEY, &headers);
        assert_eq!(found, (RecordFlags::HAS_KEY, &headers[..], &b""[..]));
        // A mark behind another one.
        let stored = MARK.behind(&headers, LONG);
        let (_, found, _) = split(RecordFlags::HAS_PRODUCER, &stored);
        assert_eq!(found, headers);
    }

    /// The checksum has already said that the bytes are those that were written. If they are no mark all the same, they stay
    /// what they are.
    #[test]
    fn what_is_no_mark_stays_with_the_headers() {
        for checksums in [SHORT, LONG] {
            let whole = MARK.behind(b"", checksums);
            let len = whole.len();
            // The last 0 to 24 bytes of it, or all but the first one.
            let mut others: Vec<_> = (0..25).map(|n| whole[len - n..].to_vec()).collect();
            others.push(whole[1..].to_vec());
            // Two other kinds, and an id that is too long.
            for (at, byte) in [(len - 1, 0), (len - 1, 3), (len - 5, 8), (len - 2, 0xff)] {
                others.push(whole.clone());
                others.last_mut().unwrap()[at] = byte;
            }
            for stored in &others {
                let found = split(RecordFlags::HAS_PRODUCER, stored);
                assert_eq!(found, (RecordFlags::EMPTY, &stored[..], &b""[..]));
                assert_eq!(ProducerMark::decode(stored), None);
            }
        }
    }
}
