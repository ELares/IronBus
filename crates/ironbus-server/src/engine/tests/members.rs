// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tests for who reads a group, and how: its consumers and its modes. Neither is on the disk.

use super::consumer::{Fs, CONSUMER, GROUP, OTHER};
use super::*;

/// What a group can be, apart from an ordinary one.
const MODES: [&str; 4] = ["shares keys", "broadcast", "streaming", "filter"];

/// After this time, a group is idle.
const IDLE_MS: u64 = 10;
const LATER: u64 = 2 * IDLE_MS * 1_000_000;

fn start() -> TestEngine<Fs> {
    let config = EngineConfig {
        group_idle_evict_ms: IDLE_MS,
        ..config(10, 5)
    };
    Engine::open(Fs::new(), Arc::new(ManualClock::new()), config).unwrap()
}

fn set_mode(e: &mut TestEngine<Fs>, mode: &str, is_on: bool) {
    let set = match mode {
        "shares keys" => {
            let on = KeyOrdering::KeyShared;
            e.set_key_ordering_in(GROUP, if is_on { on } else { KeyOrdering::None })
        }
        "broadcast" => e.set_broadcast_in(GROUP, is_on),
        "streaming" => e.set_streaming_in(GROUP, is_on),
        _ => e.set_subject_filter_in(GROUP, is_on.then_some("a.*")),
    };
    set.unwrap();
}

fn has_mode(e: &TestEngine<Fs>, mode: &str) -> bool {
    match mode {
        "shares keys" => e.key_ordering_in(GROUP) == KeyOrdering::KeyShared,
        "broadcast" => e.is_broadcast_in(GROUP),
        "streaming" => e.is_streaming_in(GROUP),
        _ => e.subject_filter_in(GROUP) == Some("a.*"),
    }
}

/// If it went, it would come back as an ordinary group. Then a second consumer could join a broadcast group, and one with a
/// filter would get the messages that it does not want.
#[test]
fn an_idle_group_with_a_mode_stays_in_memory() {
    for mode in MODES {
        let mut e = start();
        set_mode(&mut e, mode, true);
        e.sweep_idle_groups(LATER);
        assert!(has_mode(&e, mode), "{mode}");
        assert!(!e.evict_group_if_idle(GROUP), "{mode}");
        assert!(has_mode(&e, mode), "{mode}");

        set_mode(&mut e, mode, false);
        e.sweep_idle_groups(LATER);
        assert!(!e.has_group(GROUP), "{mode}");
    }
}

/// It does not get any message again that it has confirmed.
#[test]
fn an_idle_group_that_comes_back_with_a_mode_goes_on_where_it_was() {
    for mode in MODES {
        let mut e = start();
        e.produce(&append_at(b"done")).unwrap();
        let done = message(e.poll_in(GROUP, 0).unwrap());
        assert_eq!(e.ack_in(GROUP, &done.token), AckResult::Acked);
        e.sweep_idle_groups(LATER);
        assert!(!e.has_group(GROUP), "{mode}");

        set_mode(&mut e, mode, true);
        assert_eq!(e.committed_offset_in(GROUP), Offset::new(1), "{mode}");
        assert_eq!(e.min_committed_offset(), 1, "{mode}");
    }
}

/// One of its consumers cannot give up the position of the others. Retention would delete messages that they have not read.
#[test]
fn a_group_stays_as_long_as_it_has_consumers() {
    let mut e = start();
    assert!(matches!(e.poll_in(GROUP, 0).unwrap(), Poll::Idle));
    for member in [CONSUMER, OTHER] {
        e.subscribe_in(GROUP, member).unwrap();
    }
    for member in [CONSUMER, OTHER] {
        assert!(!e.evict_group_if_idle(GROUP));
        e.sweep_idle_groups(LATER);
        assert!(e.has_group(GROUP));
        e.unsubscribe_in(GROUP, member);
    }
    assert!(e.evict_group_if_idle(GROUP));
}
