// SPDX-License-Identifier: MIT OR Apache-2.0
//! How many segments the logs of this process keep open after they have been read.
//!
//! It would take time to open a segment again for each read, so every log keeps some of them open. Each one takes a
//! file that this process can have open, though, and it needs those for connections, streams and new segments as well.

use std::sync::atomic::{AtomicUsize, Ordering};

static MAX: AtomicUsize = AtomicUsize::new(usize::MAX);
static KEPT: AtomicUsize = AtomicUsize::new(0);

/// Sets how many segments all logs of this process together keep open for reads. A log that finds no room keeps only
/// the finished one that it has read last. Without this, there is only a limit for each log.
pub fn set_max_kept_open(segments: usize) {
    MAX.store(segments, Ordering::Relaxed);
}

/// The permission to keep one more segment open. It ends when this is dropped.
#[derive(Debug)]
pub(crate) struct Permit(());

impl Permit {
    /// `None` if the logs keep enough of them open.
    pub(crate) fn take() -> Option<Permit> {
        let is_free = KEPT.fetch_add(1, Ordering::Relaxed) < MAX.load(Ordering::Relaxed);
        // If there is no room, dropping this corrects the number.
        let permit = Permit(());
        is_free.then_some(permit)
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        KEPT.fetch_sub(1, Ordering::Relaxed);
    }
}
