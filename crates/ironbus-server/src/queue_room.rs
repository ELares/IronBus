// SPDX-License-Identifier: MIT OR Apache-2.0
//! The room for publishes that wait for the append actor.
//!
//! The channel to the actor takes a number of commands. That says nothing about memory, because one command can be a message of
//! 16 MiB. So a publish also takes room for its bytes. If there is none, its connection waits, and reads nothing more from its
//! client.
//!
//! `tools/loom-tests` checks this code with every order in which threads can run.

#[cfg(loom)]
use loom::sync::{
    atomic::{AtomicU64, Ordering::Relaxed},
    Arc, Condvar, Mutex, MutexGuard,
};
use std::sync::PoisonError;
#[cfg(not(loom))]
use std::sync::{
    atomic::{AtomicU64, Ordering::Relaxed},
    Arc, Condvar, Mutex, MutexGuard,
};

/// How many bytes of publishes can wait for the actor. With less, there are fewer messages for each sync of the disk.
const QUEUE_BYTES: u64 = 16 << 20;

/// This bit of [`QueueRoom::taken`] says that a publisher waits for room.
const AWAITED: u64 = 1 << 63;

/// This one says that nobody makes room any more, because the actor is gone.
const CLOSED: u64 = 1 << 62;

/// Room for a number of bytes. A publish that needs more than all of it has to be the only one.
///
/// While there is enough, it takes one atomic operation to take room, and one to give it back.
pub(crate) struct QueueRoom {
    size: u64,
    /// How many bytes are taken. With one of the bits above, that is more than there is room for. So nobody overtakes a
    /// publisher that waits.
    taken: AtomicU64,
    /// The publisher that waits for room holds this, and others that need to wait stand in line behind it.
    door: Mutex<()>,
    /// What the publisher that waits needs. Whoever gives enough room back takes it for this one.
    awaited: Mutex<Option<Awaited>>,
    is_there: Condvar,
}

struct Awaited {
    bytes: u64,
    /// How many bytes may be taken by others then.
    others: u64,
}

/// The data stays consistent if a thread panics.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl QueueRoom {
    /// The room for a broker that is not allowed more than `ram_ceiling` bytes of memory. 0 is no limit.
    pub(crate) fn within(ram_ceiling: u64) -> Arc<QueueRoom> {
        QueueRoom::new(match ram_ceiling {
            0 => QUEUE_BYTES,
            ceiling => QUEUE_BYTES.min(ceiling / 32),
        })
    }

    pub(crate) fn new(size: u64) -> Arc<QueueRoom> {
        Arc::new(QueueRoom {
            size,
            taken: AtomicU64::new(0),
            door: Mutex::new(()),
            awaited: Mutex::new(None),
            is_there: Condvar::new(),
        })
    }

    /// Takes room for `bytes`, and waits for it if necessary. The actor has to give it back.
    pub(crate) fn take(&self, bytes: u64) {
        if !self.try_take(bytes) {
            self.wait_for(bytes);
        }
    }

    /// Takes room for `bytes` if there is enough now, and nobody waits for some.
    pub(crate) fn try_take(&self, bytes: u64) -> bool {
        let others = self.taken.fetch_add(bytes, Relaxed);
        let is_enough = others == 0 || others.saturating_add(bytes) <= self.size;
        if !is_enough {
            self.give_back(bytes);
        }
        is_enough
    }

    fn wait_for(&self, bytes: u64) {
        let _door = lock(&self.door);
        let mut awaited = lock(&self.awaited);
        if self.taken.load(Relaxed) & CLOSED != 0 {
            return;
        }
        // When half of the room is free, several publishers can go on at once. That takes fewer changes between threads.
        let others = self.size.saturating_sub(bytes).min(self.size / 2);
        *awaited = Some(Awaited { bytes, others });
        self.taken.fetch_or(AWAITED, Relaxed);
        self.hand_over(&mut awaited);
        while awaited.is_some() {
            awaited = self
                .is_there
                .wait(awaited)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    pub(crate) fn give_back(&self, bytes: u64) {
        if self.taken.fetch_sub(bytes, Relaxed) & AWAITED != 0 {
            self.hand_over(&mut lock(&self.awaited));
        }
    }

    /// Whether no publish waits for the actor, neither with room nor for some.
    pub(crate) fn is_empty(&self) -> bool {
        self.taken.load(Relaxed) & !CLOSED == 0
    }

    /// Takes the room for the publisher that waits, if there is enough by now.
    fn hand_over(&self, awaited: &mut Option<Awaited>) {
        let taken = self.taken.load(Relaxed) & !AWAITED;
        let is_enough = |awaited: &Awaited| taken <= awaited.others;
        if awaited.as_ref().is_some_and(is_enough) {
            let bytes = awaited.take().map_or(0, |awaited| awaited.bytes);
            // Its bytes come, and the bit goes.
            self.taken.fetch_sub(AWAITED - bytes, Relaxed);
            self.is_there.notify_one();
        }
    }

    /// Nobody waits for room from now on.
    pub(crate) fn close(&self) {
        let mut awaited = lock(&self.awaited);
        self.taken.fetch_or(CLOSED, Relaxed);
        *awaited = None;
        self.is_there.notify_one();
    }
}

#[cfg(test)]
impl QueueRoom {
    pub(crate) fn taken(&self) -> u64 {
        self.taken.load(Relaxed) & !(AWAITED | CLOSED)
    }

    pub(crate) fn is_awaited(&self) -> bool {
        self.taken.load(Relaxed) & AWAITED != 0
    }

    /// Returns when a publisher waits for room.
    pub(crate) fn wait_for_a_publisher(&self) {
        let start = std::time::Instant::now();
        while !self.is_awaited() {
            assert!(start.elapsed().as_secs() < 60, "nobody waits for room");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::Duration;

    #[test]
    fn a_broker_with_little_memory_has_less_room() {
        for (ram_ceiling, expected) in [(0, 16 << 20), (64 << 20, 2 << 20), (4 << 30, 16 << 20)] {
            assert_eq!(QueueRoom::within(ram_ceiling).size, expected);
        }
    }

    /// It goes on when half of the room is free, or as much as it needs if that is more.
    #[test]
    fn a_publisher_waits_for_enough_room() {
        for (bytes, others) in [(1, 50), (50, 50), (60, 40), (100, 0), (1_000, 0)] {
            let room = QueueRoom::new(100);
            std::thread::scope(|scope| {
                let mut taken = 100;
                room.take(taken);
                let publisher = scope.spawn(|| room.take(bytes));
                room.wait_for_a_publisher();
                while room.is_awaited() {
                    assert!(taken > 0, "{bytes}");
                    room.give_back(10);
                    taken -= 10;
                }
                assert_eq!(taken, others, "{bytes}");
                // It has its room even before it goes on.
                assert_eq!(room.taken(), others + bytes);
                publisher.join().unwrap();
                assert_eq!(room.taken(), others + bytes);
                room.give_back(bytes);
                assert_eq!(room.taken(), others);
            });
        }
    }

    /// Otherwise, a long message could wait forever while others publish short ones.
    #[test]
    fn nobody_overtakes_a_publisher_that_waits() {
        let room = QueueRoom::new(100);
        std::thread::scope(|scope| {
            room.take(10);
            let long = scope.spawn(|| room.take(100));
            room.wait_for_a_publisher();
            let short = scope.spawn(|| room.take(20));
            std::thread::sleep(Duration::from_millis(50));
            assert_eq!(room.taken(), 10);
            room.give_back(10);
            long.join().unwrap();
            assert_eq!(room.taken(), 100);
            room.give_back(100);
            short.join().unwrap();
            assert_eq!(room.taken(), 20);
        });
    }

    #[test]
    fn a_publish_with_room_is_in_the_queue() {
        let room = QueueRoom::new(100);
        for bytes in [1, 100, 1_000] {
            assert!(room.is_empty());
            room.take(bytes);
            assert!(!room.is_empty());
            room.give_back(bytes);
        }
        room.close();
        assert!(room.is_empty());
    }

    /// Those that wait go on, and nobody waits any more.
    #[test]
    fn nobody_waits_for_a_closed_room() {
        let room = QueueRoom::new(100);
        std::thread::scope(|scope| {
            room.take(100);
            let publishers = [1, 50, 1_000].map(|bytes| {
                let room = &room;
                scope.spawn(move || room.take(bytes))
            });
            room.wait_for_a_publisher();
            room.close();
            for publisher in publishers {
                publisher.join().unwrap();
            }
            room.take(100);
        });
    }

    /// Many publishers at once never have more than all of the room, or one message that needs more.
    #[test]
    fn publishers_share_the_room() {
        let (room, in_use) = (QueueRoom::new(100), AtomicU64::new(0));
        std::thread::scope(|scope| {
            for seed in 0..8 {
                let (room, in_use) = (&room, &in_use);
                scope.spawn(move || {
                    let mut random = ironbus_storage::sim::SplitMix64::new(seed);
                    for _ in 0..2_000 {
                        let size = usize::try_from(random.next_u64() % 6).unwrap();
                        let bytes = [1, 10, 40, 60, 100, 150][size];
                        room.take(bytes);
                        let sum = in_use.fetch_add(bytes, SeqCst) + bytes;
                        assert!(sum <= 100 || sum == bytes, "{sum} with {bytes}");
                        std::thread::yield_now();
                        in_use.fetch_sub(bytes, SeqCst);
                        room.give_back(bytes);
                    }
                });
            }
        });
        assert_eq!(room.taken(), 0);
    }
}
