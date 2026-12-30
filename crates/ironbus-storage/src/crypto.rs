// SPDX-License-Identifier: MIT OR Apache-2.0
//! Encryption at rest, for builds with the feature `encryption` and operators who give the broker a key
//! (`docs/AT_REST_ENCRYPTION.md`).
//!
//! Each record is encrypted as a whole with XChaCha20-Poly1305. This takes a number, the nonce, that must never be used for
//! two records with the same key. It is random, and with 24 bytes long enough that no number ever comes twice. The position
//! of a record would not do: all logs of a broker share the key, and in the same log, a record that found no space on the
//! disk, or that a crash cut off, leaves its position to the next one.
//!
//! [`ironbus_core::codec::encode_sealed`] makes a record of the result. That, and finding damage in it, takes no key, so
//! every build can do it.

use ironbus_core::format::{AEAD_NONCE_LEN, AEAD_SUITE_XCHACHA20_POLY1305, AEAD_TAG_LEN};
use ironbus_core::segment::KeyInfo;
use std::collections::HashMap;
use std::io;
use std::sync::{Mutex, PoisonError};

use chacha20poly1305::aead::{AeadInPlace, KeyInit};
use chacha20poly1305::{Key, Tag, XChaCha20Poly1305, XNonce};
use zeroize::Zeroize;

/// How many bytes a key has.
pub const KEY_LEN: usize = 32;

/// What [`KeyInfo::key_check`] is made from.
const CHECK_TEXT: &[u8] = b"ironbus key check";

/// A key. It is wiped from the memory when it is dropped, and nothing prints it.
#[derive(Clone)]
pub struct AeadKey {
    cipher: XChaCha20Poly1305,
    /// See [`KeyInfo::key_check`].
    check: u32,
}

impl AeadKey {
    /// Makes a key of its bytes.
    #[must_use]
    pub fn from_bytes(mut bytes: [u8; KEY_LEN]) -> AeadKey {
        let cipher = XChaCha20Poly1305::new(Key::from_slice(&bytes));
        bytes.zeroize();
        // Only this has the nonce of zeros, so that it says nothing about any record. It cannot fail, because there is
        // nothing to encrypt, only a text to authenticate.
        let tag = cipher.encrypt_in_place_detached(&XNonce::default(), CHECK_TEXT, &mut []);
        let tag = tag.unwrap_or_default();
        AeadKey {
            cipher,
            check: u32::from_le_bytes([tag[0], tag[1], tag[2], tag[3]]),
        }
    }

    /// What the header of a segment says about this key, if the operator has given it this number.
    fn info(&self, key_id: u64) -> KeyInfo {
        KeyInfo {
            suite: AEAD_SUITE_XCHACHA20_POLY1305,
            key_id,
            key_check: self.check,
        }
    }

    /// See [`SegmentCrypto::seal`].
    fn seal(&self, nonce: [u8; AEAD_NONCE_LEN], sealed: &mut Vec<u8>) -> io::Result<()> {
        let too_short =
            || io::Error::other("there is no room for the nonce of an encrypted record");
        let (start, record) = sealed
            .split_first_chunk_mut::<AEAD_NONCE_LEN>()
            .ok_or_else(too_short)?;
        *start = nonce;
        let tag = self
            .cipher
            .encrypt_in_place_detached(XNonce::from_slice(&nonce), b"", record)
            .map_err(|_| io::Error::other("a record is too long to be encrypted"))?;
        sealed.extend_from_slice(&tag);
        Ok(())
    }

    /// Undoes [`AeadKey::seal`], or returns `None` if somebody without the key has changed `sealed`.
    fn open(&self, sealed: &[u8]) -> Option<Vec<u8>> {
        let (nonce, rest) = sealed.split_first_chunk::<AEAD_NONCE_LEN>()?;
        let (record, tag) = rest.split_last_chunk::<AEAD_TAG_LEN>()?;
        let mut record = record.to_vec();
        let (nonce, tag) = (XNonce::from_slice(nonce), Tag::from_slice(tag));
        let opened = self
            .cipher
            .decrypt_in_place_detached(nonce, b"", &mut record, tag);
        opened.is_ok().then_some(record)
    }
}

impl std::fmt::Debug for AeadKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AeadKey(<secret>)")
    }
}

/// How many nonces are fetched at once. For a small record, asking the system for each of them takes longer than encrypting
/// it.
const NONCES_AT_ONCE: usize = 64;

/// Random numbers that have not been used yet.
struct Nonces {
    bytes: [u8; NONCES_AT_ONCE * AEAD_NONCE_LEN],
    left: usize,
}

impl Nonces {
    /// Takes one of them, and first gets new ones with `fill` if none is left.
    fn take<E>(
        &mut self,
        fill: impl FnOnce(&mut [u8]) -> Result<(), E>,
    ) -> Result<[u8; AEAD_NONCE_LEN], E> {
        if self.left == 0 {
            fill(&mut self.bytes)?;
            self.left = NONCES_AT_ONCE;
        }
        self.left -= 1;
        let mut nonce = [0; AEAD_NONCE_LEN];
        nonce.copy_from_slice(&self.bytes[self.left * AEAD_NONCE_LEN..][..AEAD_NONCE_LEN]);
        Ok(nonce)
    }
}

/// Fills `bytes` with random numbers of the system.
fn random(bytes: &mut [u8]) -> io::Result<()> {
    let failed = |e| io::Error::other(format!("the system has no random numbers: {e}"));
    getrandom::getrandom(bytes).map_err(failed)
}

/// What it takes to encrypt the records of a log. All logs of a broker share one.
pub(crate) struct SegmentCrypto {
    info: KeyInfo,
    key: AeadKey,
    nonces: Mutex<Nonces>,
}

impl SegmentCrypto {
    /// `key_id` is the number that the operator has given the `key`. The header of each segment names it.
    pub(crate) fn new(key_id: u64, key: AeadKey) -> SegmentCrypto {
        let nonces = Nonces {
            bytes: [0; NONCES_AT_ONCE * AEAD_NONCE_LEN],
            left: 0,
        };
        SegmentCrypto {
            info: key.info(key_id),
            key,
            nonces: Mutex::new(nonces),
        }
    }

    /// Which key a segment needs that is written with this.
    pub(crate) fn info(&self) -> KeyInfo {
        self.info
    }

    /// Encrypts a record. `sealed` has [`AEAD_NONCE_LEN`] bytes of any content, and then the complete frame of the record,
    /// which is encrypted where it is. The nonce goes in front of it, and the tag behind it.
    ///
    /// # Errors
    /// If the system has no random numbers. `sealed` is of no use then.
    pub(crate) fn seal(&self, sealed: &mut Vec<u8>) -> io::Result<()> {
        let mut nonces = self.nonces.lock().unwrap_or_else(PoisonError::into_inner);
        let nonce = nonces.take(random)?;
        drop(nonces);
        self.key.seal(nonce, sealed)
    }
}

impl std::fmt::Debug for SegmentCrypto {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentCrypto")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

/// Why a record cannot be decrypted. The disk is fine in all of these cases: a damaged record is found without the key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DecryptError {
    /// There is no key with this number.
    UnknownKeyId(u64),
    /// There is a key with this number, but the segment needs another one.
    WrongKey(u64),
    /// The segment needs a cipher that this build does not know.
    UnsupportedSuite(u8),
    /// Somebody without the key has changed the record, or put it where another one was.
    TagMismatch,
}

impl std::fmt::Display for DecryptError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecryptError::UnknownKeyId(id) => {
                write!(f, "it needs the key with the id {id}, which is not there")
            }
            DecryptError::WrongKey(id) => {
                write!(f, "the key with the id {id} is not the one that it was encrypted with")
            }
            DecryptError::UnsupportedSuite(suite) => {
                write!(f, "this build does not know the cipher {suite}")
            }
            DecryptError::TagMismatch => write!(
                f,
                "somebody without the key has changed the record or put it in the place of another one"
            ),
        }
    }
}

impl std::error::Error for DecryptError {}

/// The keys to decrypt with, by their numbers. The header of a segment says which one it needs.
#[derive(Default)]
pub(crate) struct KeyRing {
    keys: HashMap<u64, AeadKey>,
}

impl KeyRing {
    /// Adds a key, in place of any other one with this number.
    pub(crate) fn insert(&mut self, key_id: u64, key: AeadKey) {
        self.keys.insert(key_id, key);
    }

    fn key_for(&self, needed: &KeyInfo) -> Result<&AeadKey, DecryptError> {
        if needed.suite != AEAD_SUITE_XCHACHA20_POLY1305 {
            return Err(DecryptError::UnsupportedSuite(needed.suite));
        }
        match self.keys.get(&needed.key_id) {
            None => Err(DecryptError::UnknownKeyId(needed.key_id)),
            Some(key) if key.check != needed.key_check => {
                Err(DecryptError::WrongKey(needed.key_id))
            }
            Some(key) => Ok(key),
        }
    }

    /// Whether the key is there that a segment needs.
    ///
    /// # Errors
    /// The reason if it is not.
    pub(crate) fn check(&self, needed: &KeyInfo) -> Result<(), DecryptError> {
        self.key_for(needed).map(|_| ())
    }

    /// Decrypts what [`SegmentCrypto::seal`] has made, and returns the frame of the record.
    ///
    /// # Errors
    /// As [`KeyRing::check`], or [`DecryptError::TagMismatch`].
    pub(crate) fn open(&self, needed: &KeyInfo, sealed: &[u8]) -> Result<Vec<u8>, DecryptError> {
        let key = self.key_for(needed)?;
        key.open(sealed).ok_or(DecryptError::TagMismatch)
    }
}

impl std::fmt::Debug for KeyRing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut ids: Vec<_> = self.keys.keys().collect();
        ids.sort_unstable();
        f.debug_struct("KeyRing").field("key_ids", &ids).finish()
    }
}

/// Why a key file cannot be loaded.
#[derive(Debug)]
pub enum KeyFileError {
    /// Other users can read or change the file (#109).
    TooOpen {
        /// The permission bits of the file.
        mode: u32,
    },
    /// The file does not have [`KEY_LEN`] bytes.
    WrongLength {
        /// How many it has.
        len: usize,
    },
    /// The file cannot be read.
    Io(io::Error),
}

impl std::fmt::Display for KeyFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KeyFileError::TooOpen { mode } => write!(
                f,
                "other users have access to the key file (its mode is {mode:04o})"
            ),
            KeyFileError::WrongLength { len } => {
                write!(f, "a key has {KEY_LEN} bytes, and the file has {len}")
            }
            KeyFileError::Io(e) => write!(f, "the key file cannot be read: {e}"),
        }
    }
}

impl std::error::Error for KeyFileError {}

impl From<io::Error> for KeyFileError {
    fn from(e: io::Error) -> Self {
        KeyFileError::Io(e)
    }
}

/// Loads a key from a file that has nothing but its [`KEY_LEN`] bytes. On Unix, the file has to be
/// [safe from other users](crate::fs::is_private).
///
/// # Errors
/// [`KeyFileError`] says what is wrong with the file.
pub fn load_key_file(path: &std::path::Path) -> Result<AeadKey, KeyFileError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let file = std::fs::metadata(path)?;
        if !crate::fs::is_private(file.mode(), file.uid()) {
            return Err(KeyFileError::TooOpen {
                mode: file.mode() & 0o7777,
            });
        }
    }
    let mut bytes = std::fs::read(path)?;
    let len = bytes.len();
    let key = <[u8; KEY_LEN]>::try_from(bytes.as_slice()).map(AeadKey::from_bytes);
    bytes.zeroize();
    key.map_err(|_| KeyFileError::WrongLength { len })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn key(seed: u8) -> AeadKey {
        AeadKey::from_bytes([seed; KEY_LEN])
    }

    fn ring(entries: &[(u64, u8)]) -> KeyRing {
        let mut ring = KeyRing::default();
        for &(id, seed) in entries {
            ring.insert(id, key(seed));
        }
        ring
    }

    /// What [`SegmentCrypto::seal`] gets for this record.
    fn with_room(record: &[u8]) -> Vec<u8> {
        [&[0; AEAD_NONCE_LEN], record].concat()
    }

    /// The expected bytes come from another implementation, which was written from the documents and has the published
    /// results of `draft-irtf-cfrg-xchacha-03`.
    #[test]
    fn another_implementation_gets_the_same_bytes() {
        const SEALED: [u8; 54] = [
            0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49, 0x4a, 0x4b, 0x4c, 0x4d,
            0x4e, 0x4f, 0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x57, 0xb5, 0x19, 0x77, 0x15,
            0xb3, 0x8f, 0x0b, 0x72, 0xaf, 0x92, 0xf5, 0xdf, 0xc2, 0xf9, 0x3a, 0x2e, 0xe7, 0xe7,
            0xb6, 0x7c, 0x99, 0xf4, 0xcc, 0x6c, 0x2a, 0x8a, 0x01, 0x3b, 0x97, 0x1d,
        ];
        let key = AeadKey::from_bytes(std::array::from_fn(|at| u8::try_from(at).unwrap()));
        assert_eq!(key.check, 0xce56_9aba);
        let mut sealed = with_room(b"a record frame");
        key.seal(SEALED[..AEAD_NONCE_LEN].try_into().unwrap(), &mut sealed)
            .unwrap();
        assert_eq!(sealed, SEALED);
        assert_eq!(key.open(&SEALED).unwrap(), b"a record frame");
    }

    /// Not even if several logs or brokers have the same key.
    #[test]
    fn two_records_never_get_the_same_nonce() {
        let brokers = [(); 2].map(|()| SegmentCrypto::new(1, key(1)));
        let (mut nonces, mut encrypted) = (HashSet::new(), HashSet::new());
        let count = 2 * NONCES_AT_ONCE + 3;
        for crypto in &brokers {
            for _ in 0..count {
                let mut sealed = with_room(b"always the same message");
                crypto.seal(&mut sealed).unwrap();
                let rest = sealed.split_off(AEAD_NONCE_LEN);
                nonces.insert(sealed);
                encrypted.insert(rest);
            }
        }
        assert_eq!(nonces.len(), 2 * count);
        assert_eq!(encrypted.len(), 2 * count);
    }

    #[test]
    fn a_nonce_is_only_made_of_new_random_numbers() {
        let mut nonces = Nonces {
            bytes: [0; NONCES_AT_ONCE * AEAD_NONCE_LEN],
            left: 0,
        };
        for round in [1, 2] {
            // The system can fail when it has filled a part.
            let failed = nonces.take(|bytes| {
                bytes[..100].fill(9);
                Err("no random numbers")
            });
            assert_eq!(failed, Err("no random numbers"));
            let mut seen = HashSet::new();
            for at in 0..NONCES_AT_ONCE {
                let nonce = nonces.take(|bytes| {
                    assert_eq!(at, 0, "there are some left");
                    for (at, nonce) in bytes.chunks_mut(AEAD_NONCE_LEN).enumerate() {
                        nonce.fill(64 * round + u8::try_from(at).unwrap());
                    }
                    Ok::<_, ()>(())
                });
                let nonce = nonce.unwrap();
                assert_eq!(nonce[0] / 64, round);
                assert_eq!(nonce, [nonce[0]; AEAD_NONCE_LEN]);
                assert!(seen.insert(nonce));
            }
        }
    }

    #[test]
    fn a_record_that_was_changed_is_refused() {
        let crypto = SegmentCrypto::new(5, key(1));
        let ring = ring(&[(5, 1)]);
        let mut sealed = with_room(b"a record frame");
        crypto.seal(&mut sealed).unwrap();
        let opened = ring.open(&crypto.info(), &sealed);
        assert_eq!(opened.as_deref(), Ok(&b"a record frame"[..]));
        for at in 0..sealed.len() {
            let short = ring.open(&crypto.info(), &sealed[..at]);
            assert_eq!(short, Err(DecryptError::TagMismatch));
            let mut changed = sealed.clone();
            changed[at] ^= 1;
            let changed = ring.open(&crypto.info(), &changed);
            assert_eq!(changed, Err(DecryptError::TagMismatch));
        }
    }

    #[test]
    fn a_segment_needs_its_own_key() {
        let needed = SegmentCrypto::new(5, key(1)).info();
        assert_eq!(ring(&[(4, 9), (5, 1)]).check(&needed), Ok(()));
        let cases = [
            (ring(&[]), DecryptError::UnknownKeyId(5)),
            // The same key with another number.
            (ring(&[(4, 1)]), DecryptError::UnknownKeyId(5)),
            // Another key with the same number.
            (ring(&[(5, 2)]), DecryptError::WrongKey(5)),
        ];
        for (ring, expected) in cases {
            assert_eq!(ring.check(&needed), Err(expected));
            assert_eq!(ring.open(&needed, &[0; 100]), Err(expected));
        }
        for suite in [0, 1, 2, 4] {
            let needed = KeyInfo { suite, ..needed };
            let refused = Err(DecryptError::UnsupportedSuite(suite));
            assert_eq!(ring(&[(5, 1)]).check(&needed), refused);
        }
    }

    #[test]
    fn a_key_is_never_printed() {
        let printed = [
            format!("{:?}", key(0xEE)),
            format!("{:?}", SegmentCrypto::new(7, key(0xEE))),
            format!("{:?}", ring(&[(7, 0xEE)])),
        ];
        for text in &printed {
            assert!(!text.contains("238") && !text.contains("ee"), "{text}");
        }
        assert!(printed[1].contains("key_id: 7") && printed[2].contains("[7]"));
    }

    #[cfg(unix)]
    #[test]
    #[cfg_attr(miri, ignore = "opens real files")]
    fn a_key_file_belongs_to_its_owner_and_has_nothing_but_the_key() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let load = |mode: u32, len: usize| {
            let path = dir.path().join(format!("{mode}-{len}.key"));
            std::fs::write(&path, vec![0x5A; len]).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            load_key_file(&path)
        };
        for open in [0o644, 0o604, 0o620, 0o610] {
            let refused = load(open, KEY_LEN);
            assert!(
                matches!(refused, Err(KeyFileError::TooOpen { mode }) if mode == open),
                "{open:o}"
            );
        }
        for wrong in [0, 16, KEY_LEN - 1, KEY_LEN + 1] {
            let refused = load(0o600, wrong);
            assert!(matches!(refused, Err(KeyFileError::WrongLength { len }) if len == wrong));
        }
        for mode in [0o600, 0o400] {
            assert_eq!(load(mode, KEY_LEN).unwrap().check, key(0x5A).check);
        }
        let missing = load_key_file(&dir.path().join("missing"));
        assert!(matches!(missing, Err(KeyFileError::Io(_))));
    }
}
