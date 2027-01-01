// SPDX-License-Identifier: MIT OR Apache-2.0
//! IronBus broker server.

pub mod actor;
pub mod audit;
pub mod auth;
pub mod clock;
pub mod codes;
pub mod connections;
pub mod connz;
pub mod disk_check;
pub mod engine;
pub(crate) mod flusher;
pub mod health;
pub mod liveness;
pub mod obs;
pub(crate) mod places;
pub mod preauth;
pub mod produce_gate;
pub(crate) mod queue_room;
pub mod redirect;
pub mod registry;
pub mod replicated;
pub mod rss;
pub mod server;
pub mod session;
// Multi-tenant account isolation + per-tenant quotas (#765, V2-M7, phase 1).
pub mod tenant;
// TLS 1.3 transport config (ADR-0004, #766) — compiled only under `--features tls`; the default and
// edge-min builds carry no TLS code and no new C (deny.toml's aws-lc-sys allowance is feature-scoped).
#[cfg(feature = "tls")]
pub mod tls;

/// The version of this program: that of its release, or the one in `Cargo.toml` if somebody has built it themselves.
///
/// `ironbus version`, the log, and the metric `ironbus_build_info` all take it from here, so they cannot say different things.
#[must_use]
pub fn version() -> &'static str {
    // The number of a rolling release is not in `Cargo.toml`. Its build sets this variable instead.
    option_env!("IRONBUS_BUILD_VERSION").unwrap_or(env!("CARGO_PKG_VERSION"))
}
