// SPDX-License-Identifier: MIT OR Apache-2.0
//! What can happen to a broker, at random: it ends in the middle of something, the power fails, and the disk fails or is full. Whatever
//! it has said before is still true then.

mod groups;
mod streams;
mod transactions;

use super::*;
use ironbus_storage::sim::SplitMix64;

type Small = LimitedFs<InMemoryFs>;
type Fs = FaultFs<Small>;

/// The kinds of streams, by name.
const KINDS: [&str; 5] = ["default", "named", "shared", "partitioned", "priority"];

/// A computer on which that happens, and a broker with one stream that the test looks at.
struct Machine {
    disk: InMemoryFs,
    small: Small,
    space: Disk,
    control: FaultControl,
    config: EngineConfig,
    seed: u64,
    random: SplitMix64,
    /// Something has failed on purpose since the last start, so the broker can refuse a request.
    has_failed: bool,
}

/// If a test fails, it says which course it was.
impl Drop for Machine {
    fn drop(&mut self) {
        if std::thread::panicking() {
            println!("seed {}", self.seed);
        }
    }
}

impl Machine {
    /// Starts a broker that has one stream of this kind. `config` gets some numbers that decide about its settings.
    fn start(
        kind: &Kind<Fs>,
        seed: u64,
        config: impl Fn(&mut dyn FnMut(usize) -> usize) -> EngineConfig,
    ) -> (Machine, TestEngine<Fs>) {
        let mut random = SplitMix64::new(seed);
        let config = config(&mut |end| below(&mut random, end));
        let config = EngineConfig {
            storage_mode: kind.storage_mode,
            max_open_streams: below(&mut random, 2),
            ..config
        };
        let disk = InMemoryFs::new();
        let (small, space) = LimitedFs::new(disk.clone(), PLENTY);
        space.set_reservation(Nothing);
        let (fs, control) = FaultFs::new(small.clone());
        let mut machine = Machine {
            disk,
            small,
            space,
            control,
            config,
            seed,
            random,
            has_failed: false,
        };
        let mut e = machine.open(fs).unwrap();
        (kind.declare)(&mut e).unwrap();
        (machine, e)
    }

    fn open(&mut self, fs: Fs) -> Result<TestEngine<Fs>, EngineError> {
        Engine::open(fs, Arc::new(ManualClock::new()), self.config.clone())
    }

    fn below(&mut self, end: usize) -> usize {
        below(&mut self.random, end)
    }

    /// The broker ends soon, in the middle of what it does. Until it is started again, nothing that it does reaches the disk.
    fn stop_soon(&mut self) {
        self.has_failed = true;
        let changes = self.below(12) as u64;
        self.control
            .stop_after(self.control.change_count() + changes);
    }

    /// One of the next changes or syncs fails.
    fn fail_soon(&mut self) {
        self.has_failed = true;
        let ordinal = 1 + self.below(5) as u64;
        if self.below(2) == 0 {
            self.control.fail_change_on(ordinal);
        } else {
            self.control.fail_sync_on(ordinal);
        }
    }

    /// The disk has less than `end` bytes of free space now.
    fn fill(&mut self, end: usize) {
        self.has_failed = true;
        let free = self.below(end) as u64;
        self.space.set_free(free);
    }

    fn make_room(&mut self) {
        self.space.set_free(PLENTY);
    }

    /// The broker has ended, maybe because the power has failed, and starts again. Sometimes, the same happens to this start.
    fn start_again(&mut self) -> TestEngine<Fs> {
        self.make_room();
        for starts in (0..3).rev() {
            if self.below(4) == 0 {
                let written = self.random.next_u64();
                self.disk.simulate_power_loss_with(written);
            }
            if starts > 0 && self.below(4) == 0 {
                let (fs, control) = FaultFs::new(self.small.clone());
                control.stop_after(self.below(12) as u64);
                drop(self.open(fs));
            }
        }
        let (fs, control) = FaultFs::new(self.small.clone());
        self.control = control;
        self.has_failed = false;
        self.open(fs).unwrap()
    }
}

fn kind_called(name: &str) -> Kind<Fs> {
    kinds().into_iter().find(|kind| kind.name == name).unwrap()
}

/// Publishes a message to another stream. If only one named stream can be open, this closes the one that the test looks at. In a shared
/// log, the messages of both are mixed.
fn publish_elsewhere(e: &mut TestEngine<Fs>) -> Result<(), EngineError> {
    let message = append_at(b"elsewhere");
    e.produce_in_stream("elsewhere", &message).map(drop)
}

/// The log that the messages of [`Kind::publish`] are in. It is opened if that is necessary, which can fail.
fn log_of<'a>(
    kind: &Kind<Fs>,
    e: &'a mut TestEngine<Fs>,
) -> Result<&'a Log<Fs, Arc<ManualClock>>, EngineError> {
    if kind.name == "named" {
        e.ensure_named_stream_open(&kind.log_id().stream)?;
    }
    Ok(kind.log(e))
}

fn below(random: &mut SplitMix64, end: usize) -> usize {
    usize::try_from(random.next_u64() % end as u64).unwrap()
}
