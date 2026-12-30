// SPDX-License-Identifier: MIT OR Apache-2.0
//! The secret that all nodes of a cluster know (#1067, #1378).
//!
//! It proves that a message comes from a node that has the file with the secret, and that nobody has changed the message on its
//! way. It does not say which one of these nodes has sent it, and it hides nothing: whoever can listen on the network can read
//! the messages.

use sha2::{Digest, Sha256};
use zeroize::Zeroize;

/// SHA-256 works on this many bytes at once.
const BLOCK: usize = 64;

/// A key that is made from the secret. Its bytes are never printed, and overwritten once nobody needs them any more.
pub struct PeerKey([u8; 32]);

impl std::fmt::Debug for PeerKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PeerKey(<redacted>)")
    }
}

impl Drop for PeerKey {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl PeerKey {
    /// The key for a secret of any length. All nodes need exactly the same bytes: with a line end more, it is another key.
    #[must_use]
    pub fn from_secret_bytes(secret: &[u8]) -> Self {
        let mut digest = Sha256::digest(secret);
        let mut key = [0u8; 32];
        key.copy_from_slice(&digest);
        digest.as_mut_slice().zeroize();
        Self(key)
    }

    /// A code for `parts` that only somebody with this key can make. It is the same for all ways to divide the same bytes.
    pub(crate) fn code_of(&self, parts: &[&[u8]]) -> [u8; 32] {
        hmac_sha256(&self.0, parts)
    }

    /// Another key, for the purpose that `parts` say.
    pub(crate) fn key_for(&self, parts: &[&[u8]]) -> PeerKey {
        PeerKey(self.code_of(parts))
    }
}

/// HMAC-SHA256 (RFC 2104) of all `parts`, one after the other.
fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut block = [0u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let [mut inner_pad, mut outer_pad] = [0x36, 0x5c].map(|pad| block.map(|byte| byte ^ pad));
    let mut inner = Sha256::new_with_prefix(inner_pad);
    for part in parts {
        inner.update(part);
    }
    let outer = Sha256::new_with_prefix(outer_pad).chain_update(inner.finalize());
    // Whoever knows one of these knows the key.
    block.zeroize();
    inner_pad.zeroize();
    outer_pad.zeroize();
    outer.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironbus_storage::naming::hex_encode;

    /// The test cases 1, 2 and 6 of RFC 4231. The key of the last one is longer than a block.
    #[test]
    fn the_codes_are_those_of_the_standard() {
        let cases: [(&[u8], &[u8], &str); 3] = [
            (
                &[0x0b; 20],
                b"Hi There",
                "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
            ),
            (
                b"Jefe",
                b"what do ya want for nothing?",
                "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
            ),
            (
                &[0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First",
                "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
            ),
        ];
        for (key, data, code) in cases {
            for at in [0, 1, data.len()] {
                let (first, second) = data.split_at(at);
                let found = hmac_sha256(key, &[first, second]);
                assert_eq!(hex_encode(&found), code, "divided at {at}");
            }
        }
    }

    #[test]
    fn a_key_is_never_printed() {
        let key = PeerKey::from_secret_bytes(b"top-secret-bytes");
        assert_eq!(format!("{key:?}"), "PeerKey(<redacted>)");
    }
}
