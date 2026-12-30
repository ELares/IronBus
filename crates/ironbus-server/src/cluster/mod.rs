// SPDX-License-Identifier: MIT OR Apache-2.0
//! Copies of streams between brokers that are no cluster together: mirrors and sources ([`geo`]), brokers at the edge
//! ([`leaf`]), and clusters that share streams with each other ([`federation`]).
//!
//! Each of these brokers works for itself, and gets the messages of the others a little later. Clients cannot use the copies
//! yet. A cluster, whose nodes all have the same files, is something else: see [`crate::replicated`].

pub mod domain;
pub mod federation;
pub mod geo;
pub mod leaf;
pub mod serve_accept;

pub use domain::{
    Domain, DomainError, DomainRef, DomainResolver, DOMAIN_REF_SIGIL, MAX_DOMAIN_LEN,
};
pub use federation::{
    parse_gateway_peer, resolve_peer_addr, FederatedStream, FederationConfig, FederationError,
    MirroredStream, ServedStream,
};
pub use geo::{
    pull_loop, ApplyOutcome as GeoApplyOutcome, GeoConfig, GeoError, GeoFrame, GeoLink, GeoMode,
    GeoOrigin, GeoStreamConfig, MirrorApplier, MirrorPullRequest, MirrorPullResponse,
    OriginCursorStore, OriginServer, GEO_POLL, MAX_GEO_PULL_BYTES, MAX_ORIGIN_STREAM_LEN,
};
pub use leaf::{
    push_loop, HubPushReceiver, LeafBridge, LeafConfig, LeafDirection, LeafError, LeafForwarder,
    LeafFrame, LeafLink, LeafPushCursor, LeafPushRequest, LeafPushResponse, PushOutcome,
    LEAF_PUSH_POLL, MAX_LEAF_PUSH_BYTES,
};
pub use serve_accept::{CrossClusterServeConfig, CrossClusterServeRuntime};

/// The tests that start several brokers with real connections run one after the other, so that a busy machine does not make them
/// miss their time limits.
#[cfg(all(test, unix))]
pub(crate) fn heavy_cluster_test_guard() -> std::sync::MutexGuard<'static, ()> {
    static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());
    ONE_AT_A_TIME
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// An address on this host at which nothing listens, for tests that have to tell others where they are going to listen.
///
/// A port that the system has chosen can go to somebody else once the socket that got it is closed, such as to the next
/// connection of another test. The system chooses none from this range, and no other test in this program gets the same one.
#[cfg(all(test, unix))]
pub(crate) fn free_addr() -> std::net::SocketAddr {
    use std::sync::atomic::{AtomicU32, Ordering};
    static TRIES: AtomicU32 = AtomicU32::new(0);
    loop {
        let tries = TRIES.fetch_add(1, Ordering::Relaxed);
        assert!(tries < 10_000, "no port is free");
        // Several such programs can run at the same time.
        let first = std::process::id() % 100 * 100;
        let port = 20_000 + (first + tries) % 10_000;
        let port = u16::try_from(port).expect("it is below 30,000");
        let addr = std::net::SocketAddr::from((std::net::Ipv4Addr::LOCALHOST, port));
        if std::net::TcpListener::bind(addr).is_ok() {
            return addr;
        }
    }
}

/// What an accept loop does with the result of starting a thread for a connection. Returns whether it has to wait a moment
/// before it accepts the next one (#870).
///
/// The system can refuse a new thread if there are too many, or if memory is short. The connection is closed then, and the
/// other broker comes again at once. So the loop would do nothing but accept and close. The log says it once, until a thread
/// could be started again: `warned` remembers that. `link_kind` says what the connection is for.
pub(crate) fn on_reader_spawn_result<H>(
    result: &std::io::Result<H>,
    warned: &mut bool,
    link_kind: &str,
) -> bool {
    match result {
        Ok(_) => {
            *warned = false;
            false
        }
        Err(e) => {
            if !*warned {
                tracing::warn!(
                    error = %e,
                    link_kind,
                    "cluster: failed to spawn a per-link reader thread; accepted link dropped, backing off the accept loop"
                );
                *warned = true;
            }
            true
        }
    }
}

#[cfg(test)]
mod reader_spawn_tests {
    use super::on_reader_spawn_result;
    use std::io;

    /// A spawn FAILURE must be surfaced (return `true` = "back off") and must LATCH the warn flag, so
    /// a sustained flood logs once rather than once-per-link. Fails without the #870 fix, which
    /// replaced the silent `let _ = ...spawn(...)` with this handling.
    #[test]
    fn spawn_failure_signals_backoff_and_latches_the_warning() {
        let mut warned = false;
        let err: io::Result<()> = Err(io::Error::from(io::ErrorKind::WouldBlock));

        // First failure of an episode: back off AND latch.
        assert!(
            on_reader_spawn_result(&err, &mut warned, "test peer"),
            "a spawn failure must signal the accept loop to back off rather than tight-spin"
        );
        assert!(
            warned,
            "the first failure of an episode must latch the warn flag"
        );

        // Still failing: keep backing off, but the warn stays latched (logged once per episode).
        assert!(
            on_reader_spawn_result(&err, &mut warned, "test peer"),
            "a sustained failure episode must keep backing off"
        );
        assert!(
            warned,
            "a sustained episode keeps the warn latched (no per-link log flood)"
        );
    }

    /// A subsequent successful spawn ends the episode: no back-off, and the warn flag resets so the
    /// NEXT failure episode logs again.
    #[test]
    fn spawn_success_ends_the_episode_and_resets_the_warning() {
        let mut warned = true;
        let ok: io::Result<()> = Ok(());

        assert!(
            !on_reader_spawn_result(&ok, &mut warned, "test peer"),
            "a successful spawn must not signal a back-off"
        );
        assert!(
            !warned,
            "a successful spawn resets the episode so the next failure warns again"
        );
    }
}
