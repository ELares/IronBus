// SPDX-License-Identifier: MIT OR Apache-2.0
//! How long a sync waits for more messages (#1193).
//!
//! Most producers wait for the answer to a message, and then send the next one. If the next sync starts as soon as one is over,
//! their messages come too late for it. So the producers split into two groups that take turns, and each message also waits for
//! the sync of the other group. If the sync waits a moment until they are back, all of them share it.
//!
//! Others send many messages without waiting for the answers. If the sync starts with the first ones of such a burst, the rest
//! needs another one. So it waits as long as they keep coming.

use crate::flusher::SLOW_SYNC_NANOS;
use std::time::{Duration, Instant};

/// The longest time that a sync waits.
const LONGEST_WAIT_NANOS: u64 = 1_000_000;

/// The longest time between two messages of a burst.
const LONGEST_GAP_NANOS: u64 = 200_000;

/// After a wait in vain, so many syncs start at once, and after each further one twice as many, up to [`LONGEST_PAUSE`]. These
/// have to be even numbers. If there are two groups that take turns, the next wait is for the other one then. A few producers can
/// wait for many, but it is not worth it the other way round.
const SHORTEST_PAUSE: u32 = 16;
const LONGEST_PAUSE: u32 = 256;
const _: () = assert!(SHORTEST_PAUSE % 2 == 0 && LONGEST_PAUSE % SHORTEST_PAUSE == 0);

/// What the next sync waits for: the producers that have just got their answers, or the rest of a burst.
#[derive(Debug, Default)]
pub(super) struct Patience {
    /// `None` if it does not wait.
    wait: Option<Wait>,
    /// How many more syncs start at once, because a wait was in vain.
    pause: u32,
    /// How many it was the last time. Each wait that was worth it halves this.
    last_pause: u32,
}

#[derive(Debug)]
struct Wait {
    /// How long the next sync will probably take: as long as the last one.
    sync_nanos: u64,
    /// When it began to cost time: at the end of the last sync, or later with the first message.
    began: Instant,
    /// When a message came for the last time.
    last_came: Instant,
    /// How many messages there were when it began, and how many there are now.
    at_first: usize,
    now: usize,
    /// How many there are when all producers are back. `None` for a burst, because nobody knows how many it has.
    expected: Option<usize>,
}

impl Patience {
    /// Whether the next sync should wait for the producers that get their answers now, after a sync that took `sync_nanos`. If not,
    /// it is better to start it first, because many answers take their time.
    ///
    /// If syncs are quick, a producer is not back in time.
    pub(super) fn next_waits(&mut self, sync_nanos: u64) -> bool {
        if sync_nanos < SLOW_SYNC_NANOS {
            return false;
        }
        let is_paused = self.pause > 0;
        self.pause = self.pause.saturating_sub(1);
        !is_paused
    }

    /// Lets the next sync wait. The last one ended at `end` and took `sync_nanos`. Since then, so many producers have got an answer.
    /// So many messages wait for the next sync already.
    pub(super) fn wait_for(
        &mut self,
        answered: usize,
        end: Instant,
        sync_nanos: u64,
        waiting: usize,
    ) {
        self.wait = (answered > 0).then_some(Wait {
            sync_nanos,
            began: end,
            last_came: end,
            at_first: waiting,
            now: waiting,
            expected: Some(waiting + answered),
        });
    }

    /// A sync could start now for so many messages. If there are several, and nobody is expected back, they are probably the first
    /// ones of a burst. So the sync waits for the rest of it. The last one took `sync_nanos`.
    ///
    /// If syncs are quick, two of them take less time than such a wait.
    pub(super) fn wait_for_burst(&mut self, now: Instant, sync_nanos: u64, waiting: usize) {
        let is_waiting = self
            .wait
            .as_ref()
            .is_some_and(|wait| !wait.is_too_late(now));
        if waiting > 1 && sync_nanos >= SLOW_SYNC_NANOS && !is_waiting {
            self.wait = Some(Wait {
                sync_nanos,
                began: now,
                last_came: now,
                at_first: waiting,
                now: waiting,
                expected: None,
            });
        }
    }

    /// Whether the next sync may have to wait ([`Patience::time_left`]).
    pub(super) fn may_wait(&self) -> bool {
        self.wait.is_some()
    }

    /// How much longer the next sync waits if so many messages are there. `None` if it should start now.
    pub(super) fn time_left(&mut self, now: Instant, waiting: usize) -> Option<Duration> {
        let wait = self.wait.as_mut()?;
        if waiting > wait.now {
            if wait.now == 0 {
                if wait.is_too_late(now) {
                    self.wait = None;
                    return None;
                }
                (wait.began, wait.at_first) = (now, waiting);
            }
            (wait.now, wait.last_came) = (waiting, now);
        }
        let left = wait.time_left(now);
        if left.is_none() {
            if wait.was_in_vain(now) {
                let longer = self.last_pause * 2;
                self.last_pause = longer.clamp(SHORTEST_PAUSE, LONGEST_PAUSE);
                self.pause = self.last_pause;
            } else if wait.expected.is_some() {
                self.last_pause /= 2;
            }
            self.wait = None;
        }
        left
    }

    /// A message has come during the last sync. So its producer is none of those that got an answer then.
    pub(super) fn add_waiting(&mut self) {
        if let Some(wait) = &mut self.wait {
            wait.at_first += 1;
            wait.now += 1;
            wait.expected = wait.expected.map(|expected| expected + 1);
        }
    }

    /// The next sync has started.
    pub(super) fn has_started(&mut self) {
        self.wait = None;
    }

    /// How many messages there are when all producers are back. 0 if the next sync does not wait for them.
    #[cfg(test)]
    pub(super) fn expected(&self) -> usize {
        let wait = self.wait.as_ref();
        wait.and_then(|wait| wait.expected).unwrap_or(0)
    }
}

impl Wait {
    fn longest(&self) -> Duration {
        Duration::from_nanos(LONGEST_WAIT_NANOS.min(self.sync_nanos / 2))
    }

    /// Whether nobody has come back in time. Whoever comes now is new.
    fn is_too_late(&self, now: Instant) -> bool {
        self.now == 0 && now >= self.began + self.longest()
    }

    fn time_left(&self, now: Instant) -> Option<Duration> {
        let until_next = if let Some(expected) = self.expected {
            let missing = expected.checked_sub(self.now)?;
            if missing == 0 {
                return None;
            }
            // Each message that comes in time saves a sync. But all that are there wait for it.
            (self.sync_nanos / 4).saturating_mul(missing as u64) / self.now.max(1) as u64
        } else {
            LONGEST_GAP_NANOS.min(self.sync_nanos / 20)
        };
        let next = self.last_came + Duration::from_nanos(until_next);
        let end = (self.began + self.longest()).min(next);
        end.checked_duration_since(now)
            .filter(|left| !left.is_zero())
    }

    /// Whether it has cost more than it has saved. All producers get their next answers so much later, also those that come too
    /// late for this sync. Each one that came during the wait saves a sync.
    fn was_in_vain(&self, now: Instant) -> bool {
        let Some(expected) = self.expected else {
            return false; // It never costs much.
        };
        let waited = now.saturating_duration_since(self.began).as_nanos();
        let came = self.now - self.at_first;
        let are_some_missing = (1..expected).contains(&self.now);
        are_some_missing && waited * expected as u128 > u128::from(self.sync_nanos) * came as u128
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// How long a sync takes, and a wait for it at most.
    const SYNC: u64 = 2_000_000;
    const LONGEST: Duration = Duration::from_nanos(SYNC / 2);

    /// A wait that began at `now` when so many messages were there, for so many producers.
    fn wait(now: Instant, at_first: usize, answered: usize) -> Patience {
        let mut patience = Patience::default();
        assert!(patience.next_waits(SYNC));
        patience.wait_for(answered, now, SYNC, at_first);
        assert!(patience.may_wait());
        patience
    }

    #[test]
    fn a_sync_waits_until_all_are_back() {
        let now = Instant::now();
        assert_eq!(Patience::default().time_left(now, 0), None);
        for (at_first, answered) in [(0, 1), (0, 8), (1, 7), (4, 4)] {
            let mut patience = wait(now, at_first, answered);
            let all = at_first + answered;
            for count in at_first..all {
                assert!(patience.time_left(now, count).is_some());
            }
            assert_eq!(patience.time_left(now, all), None);
            // It is over then, whatever comes.
            assert!(!patience.may_wait());
            assert_eq!(patience.time_left(now, 0), None);
            patience.add_waiting();
            assert!(!patience.may_wait());
            // The next one waits again.
            assert!(patience.next_waits(SYNC));
            patience.wait_for(all, now, SYNC, 0);
            assert!(patience.may_wait());
            patience.has_started();
            assert!(!patience.may_wait());
        }
        // Those that have come in the meantime are not the ones that it waits for.
        let mut patience = wait(now, 1, 2);
        patience.add_waiting();
        assert!(patience.time_left(now, 3).is_some());
        assert_eq!(patience.time_left(now, 4), None);
    }

    #[test]
    fn a_wait_takes_no_longer_than_it_is_worth() {
        let now = Instant::now();
        // As long as nobody is there, it costs nothing. But who comes much later does not come back, but is new.
        let mut patience = wait(now, 0, 4);
        assert_eq!(patience.time_left(now, 0), Some(LONGEST));
        let first = now + LONGEST / 10 * 9;
        assert_eq!(patience.time_left(first, 1), Some(LONGEST));
        let later = first + LONGEST / 4;
        assert_eq!(patience.time_left(later, 1), Some(LONGEST / 4 * 3));
        assert_eq!(patience.time_left(first + LONGEST, 1), None);
        assert_eq!(wait(now, 0, 2).time_left(now + LONGEST, 1), None);
        assert_eq!(wait(now, 0, 2).time_left(now + LONGEST, 0), None);

        // One that is late does not hold up many others. It is worth more if several are.
        assert_eq!(wait(now, 10, 1).time_left(now, 10), Some(LONGEST / 20));
        assert_eq!(wait(now, 10, 5).time_left(now, 10), Some(LONGEST / 4));
        assert_eq!(wait(now, 10, 50).time_left(now, 10), Some(LONGEST));
        // This time begins anew with each one that comes, but not the whole one.
        let mut patience = wait(now, 10, 8);
        let later = now + LONGEST / 5;
        assert_eq!(patience.time_left(later, 12), Some(LONGEST / 4));
        let mut patience = wait(now, 10, 50);
        assert!(patience.time_left(now + LONGEST / 2, 11).is_some());
        assert_eq!(patience.time_left(now + LONGEST, 12), None);

        // After a sync that took far too long, the next one will probably not do that.
        let mut patience = Patience::default();
        patience.wait_for(10, now, 100 * SYNC, 1);
        let longest = Duration::from_nanos(LONGEST_WAIT_NANOS);
        assert_eq!(patience.time_left(now, 1), Some(longest));
    }

    #[test]
    fn a_sync_only_waits_if_it_is_worth_it() {
        let now = Instant::now();
        assert!(!Patience::default().next_waits(SLOW_SYNC_NANOS - 1));
        assert!(Patience::default().next_waits(SLOW_SYNC_NANOS));
        // Nobody can come back.
        let mut patience = Patience::default();
        patience.wait_for(0, now, SYNC, 1);
        assert!(!patience.may_wait());

        // Whether the next one waits after a wait of the longest time that began and ended with so many messages. All producers
        // get their next answers half a sync later because of it, and those that came have saved a whole one.
        let next_waits = |at_first: usize, at_the_end: usize| {
            let mut patience = wait(now, at_first, 100);
            assert!(patience.time_left(now, at_the_end).is_some());
            assert_eq!(patience.time_left(now + LONGEST, at_the_end), None);
            patience.next_waits(SYNC)
        };
        assert!(next_waits(20, 80));
        assert!(!next_waits(20, 79));
        assert!(next_waits(1, 52));
        assert!(!next_waits(1, 51));
        assert!(!next_waits(1, 1));
        // As long as nobody is there, it costs nothing. Those that come first have not saved anything.
        assert!(next_waits(0, 0));
        assert!(!next_waits(0, 1));
        assert!(!next_waits(0, 60));
        // If all are back, it was worth it whatever it has cost. From now on, they share each sync.
        let mut patience = wait(now, 90, 10);
        assert_eq!(patience.time_left(now + LONGEST / 2, 100), None);
        assert!(patience.next_waits(SYNC));
    }

    #[test]
    fn a_burst_lasts_as_long_as_messages_keep_coming() {
        let now = Instant::now();
        let burst = |sync_nanos: u64, waiting: usize| {
            let mut patience = Patience::default();
            patience.wait_for_burst(now, sync_nanos, waiting);
            patience
        };
        // One message is not a burst, and quick syncs do not wait.
        assert!(!burst(SYNC, 1).may_wait());
        assert!(!burst(SLOW_SYNC_NANOS - 1, 9).may_wait());
        assert!(burst(SLOW_SYNC_NANOS, 2).may_wait());

        // It is over if no message has come for a while.
        let gap = LONGEST / 10;
        assert_eq!(burst(SYNC, 2).time_left(now, 2), Some(gap));
        assert_eq!(burst(SYNC, 2).time_left(now + gap, 2), None);
        let mut patience = burst(SYNC, 2);
        patience.last_pause = SHORTEST_PAUSE;
        for step in 1..19 {
            let at = now + gap / 2 * step;
            assert_eq!(patience.time_left(at, 1 + step as usize), Some(gap / 2));
            assert_eq!(patience.time_left(at, 2 + step as usize), Some(gap));
        }
        // But a sync does not wait for ever.
        assert_eq!(patience.time_left(now + LONGEST, 100), None);
        assert!(!patience.may_wait());
        // It has nothing to do with the producers that come back.
        assert_eq!((patience.pause, patience.last_pause), (0, SHORTEST_PAUSE));
        assert!(patience.next_waits(SYNC));

        let longest = Duration::from_nanos(LONGEST_GAP_NANOS);
        assert_eq!(burst(100 * SYNC, 2).time_left(now, 2), Some(longest));

        // Producers that are expected back go first, unless they are too late.
        for (at_first, later, is_burst) in [
            (1, LONGEST * 2, false),
            (0, LONGEST / 2, false),
            (0, LONGEST, true),
        ] {
            let mut patience = wait(now, at_first, 3);
            patience.wait_for_burst(now + later, SYNC, 2);
            let is_for_producers = patience.expected() > 0;
            assert_eq!(is_for_producers, !is_burst, "{at_first} {later:?}");
        }
    }

    #[test]
    fn after_waits_in_vain_the_next_try_takes_longer() {
        let now = Instant::now();
        let mut patience = Patience::default();
        let mut try_again = |is_worth_it: bool| {
            assert!(patience.next_waits(SYNC));
            patience.wait_for(1, now, SYNC, 1);
            let (at, waiting) = if is_worth_it {
                (now, 2)
            } else {
                (now + LONGEST, 1)
            };
            assert_eq!(patience.time_left(at, waiting), None);
            // How many syncs start at once now. Quick ones do not count.
            let pause = patience.pause;
            for _ in 0..pause {
                assert!(!patience.next_waits(SLOW_SYNC_NANOS - 1));
                assert!(!patience.next_waits(SYNC));
            }
            pause
        };
        for pause in [16, 32, 64, 128, 256, 256] {
            assert_eq!(try_again(false), pause);
        }
        // Each one that is worth it takes back one that was not.
        for (tries, pause) in [(1, 256), (2, 128), (4, 16), (100, 16)] {
            for _ in 0..tries {
                assert_eq!(try_again(true), 0);
            }
            assert_eq!(try_again(false), pause);
        }
    }
}
