// SPDX-License-Identifier: MIT OR Apache-2.0
//! The places for connections. The broker has a number of them (`--max-connections`), and so can each tenant.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

/// Counts who has a place, and who would like to have one.
#[derive(Debug, Default)]
pub(crate) struct Places {
    taken: u64,
    /// How many were refused since the last one got a place. As many silent clients have to leave.
    missing: u64,
}

impl Places {
    /// Takes one of `max` places, or as many as anybody wants if that is `None`. Returns whether there was a free one.
    pub(crate) fn take(&mut self, max: Option<u64>) -> bool {
        let is_free = max.map_or(true, |max| self.taken < max);
        if is_free {
            self.taken += 1;
            self.missing = 0;
        } else {
            self.missing += 1;
        }
        is_free
    }

    /// Gives a place back.
    pub(crate) fn leave(&mut self) {
        self.taken = self.taken.saturating_sub(1);
    }

    /// Whether somebody needs the place of a silent client. If so, the caller has to give it back.
    pub(crate) fn is_needed(&mut self) -> bool {
        let is_needed = self.missing > 0;
        self.missing = self.missing.saturating_sub(1);
        is_needed
    }

    pub(crate) fn taken(&self) -> u64 {
        self.taken
    }
}

/// A place where nobody asks who else would like to have it. It is free again when this is dropped.
#[derive(Debug)]
pub(crate) struct Place(Arc<AtomicUsize>);

impl Place {
    /// Takes one of `max` places. `taken` says how many are not free.
    pub(crate) fn take(taken: &Arc<AtomicUsize>, max: usize) -> Option<Place> {
        let is_free = taken.fetch_add(1, Ordering::AcqRel) < max;
        let place = Place(Arc::clone(taken));
        is_free.then_some(place)
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_is_free_again_when_it_is_dropped() {
        let taken = Arc::new(AtomicUsize::new(0));
        let first = Place::take(&taken, 2).unwrap();
        let second = Place::take(&taken, 2).unwrap();
        for _ in 0..3 {
            assert!(Place::take(&taken, 2).is_none());
        }
        drop(first);
        let third = Place::take(&taken, 2);
        assert!(third.is_some() && Place::take(&taken, 2).is_none());
        drop((second, third));
        assert_eq!(taken.load(Ordering::Acquire), 0);
    }

    /// As many silent clients have to leave as others were refused, but only if these are still waiting.
    #[test]
    fn a_place_is_needed_once_for_each_refused_client() {
        let mut places = Places::default();
        let two = Some(2);
        assert!(places.take(two) && places.take(two));
        assert!(!places.is_needed());
        assert!(!places.take(two));
        assert!(places.is_needed());
        assert!(!places.is_needed());

        assert!(!places.take(two) && !places.take(two));
        places.leave();
        assert!(places.take(two));
        assert!(!places.is_needed());
        assert_eq!(places.taken(), 2);
        assert!(!places.take(two));
        assert!(places.take(None));
        assert_eq!(places.taken(), 3);
    }
}
