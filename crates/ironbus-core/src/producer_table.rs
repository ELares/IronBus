// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tables in which the broker remembers something about each producer, and a limit that several of them share.
//!
//! The clients choose the ids of the producers. So there can be any number of them, and the broker has to forget some.

/// Remembers something about each producer.
pub trait ProducerTable {
    /// How many producers there are.
    fn producer_count(&self) -> usize;

    /// Forgets those producers that have been silent for the longest time, until only `count` are left, and gives back their
    /// memory. More can come later.
    fn keep_newest(&mut self, count: usize);

    /// Forgets those producers about which there is nothing to know any more at `now`, on the monotonic clock.
    fn forget_expired(&mut self, _now: u64) {}
}

/// Makes sure that several tables together do not have more than `limit` producers. Returns how many they have after that.
///
/// It is always the table with the most producers that forgets some. So whoever comes to a table with many new ones cannot
/// make the others forget theirs. Each table can keep one.
pub fn limit_producers<'a, T: ProducerTable + 'a>(
    tables: impl Iterator<Item = &'a mut T>,
    limit: usize,
) -> usize {
    let mut tables: Vec<&mut T> = tables.collect();
    let mut count: usize = tables.iter().map(|table| table.producer_count()).sum();
    while count > limit {
        let largest = tables.iter_mut().max_by_key(|table| table.producer_count());
        let Some(largest) = largest.filter(|table| table.producer_count() > 1) else {
            break;
        };
        let before = largest.producer_count();
        // Some more go at once, because the next new one is likely to come soon.
        largest.keep_newest(before - before.div_ceil(8));
        let forgotten = before.saturating_sub(largest.producer_count());
        if forgotten == 0 {
            // This table does not do what it has to. Without this, there would be no end.
            break;
        }
        count -= forgotten;
    }
    count
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[derive(Clone, Debug)]
    struct Table(usize);

    impl ProducerTable for Table {
        fn producer_count(&self) -> usize {
            self.0
        }

        fn keep_newest(&mut self, count: usize) {
            self.0 = self.0.min(count);
        }
    }

    /// A table that forgets nobody.
    struct Stubborn;

    impl ProducerTable for Stubborn {
        fn producer_count(&self) -> usize {
            5
        }

        fn keep_newest(&mut self, _count: usize) {}
    }

    #[test]
    fn a_table_that_forgets_nobody_does_not_keep_the_broker_busy() {
        assert_eq!(limit_producers([Stubborn, Stubborn].iter_mut(), 3), 10);
    }

    proptest! {
        /// Only the largest tables lose something, and not much more than they have to. None of them loses everything.
        #[test]
        fn the_largest_tables_make_room(
            before in proptest::collection::vec(0_usize..200, 0..20),
            limit in 0_usize..1_000,
        ) {
            let mut after: Vec<_> = before.iter().map(|&count| Table(count)).collect();
            let count = limit_producers(after.iter_mut(), limit);
            let after: Vec<_> = after.iter().map(|table| table.0).collect();
            prop_assert_eq!(count, after.iter().sum::<usize>());
            let smallest = before.iter().filter(|&&count| count > 0).count();
            prop_assert!(count <= limit.max(smallest));
            prop_assert!(count == before.iter().sum() || count >= limit.saturating_sub(200 / 8));
            for (before, after) in before.iter().zip(&after) {
                prop_assert_eq!(*before == 0, *after == 0);
            }

            let losers = before.iter().zip(&after).filter(|(before, after)| before != after);
            let largest_after = after.iter().copied().max().unwrap_or(0);
            for (_, after) in losers {
                prop_assert!(*after >= largest_after * 7 / 8 - usize::from(largest_after > 7), "{before:?}: {after:?}");
            }
        }
    }
}
