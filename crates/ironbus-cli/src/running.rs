// SPDX-License-Identifier: MIT OR Apache-2.0
//! Runs a broker once `serve` has checked its settings: opens its ports, says how it is set up, serves clients, and stops when somebody
//! asks for it.

/// The same for a node of a cluster.
pub(crate) mod node;

use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use ironbus_core::clock::Clock;
use ironbus_server::actor::{
    spawn_actor_with_gather, ActorGone, EngineHandle, DEFAULT_CHANNEL_BOUND,
};
use ironbus_server::audit::{AuditEmitter, AuditEvent};
use ironbus_server::auth::AuthConfig;
use ironbus_server::clock::SystemClock;
use ironbus_server::connz::ConnectionMetrics;
use ironbus_server::disk_check::{CheckMetrics, DiskCheck, CHECK_TIME};
use ironbus_server::health::{DataDisk, HealthPort};
use ironbus_server::liveness::LivenessBeacon;
use ironbus_server::obs::{LogWriter, SpanSink};
use ironbus_server::preauth::{PreAuthConfig, PreAuthGuard};
use ironbus_server::server::{serve_clients, Clients, TlsTermination};
use ironbus_storage::any_place::AnyPlace;
use ironbus_storage::fs::StdFs;

use crate::links::Links;
use crate::{
    durability_loss_description, materialized_config_line, reload, BrokerEngine, CliError,
    HealthBindDecision, ServeConfig, StorageArg, DEFAULT_COMMIT_GATHER_US,
};

/// What is known about a broker before it has an engine.
pub(crate) struct Setup<'a> {
    pub(crate) addr: &'a str,
    /// `None` if the broker keeps its messages in memory.
    pub(crate) data_dir: Option<&'a Path>,
    pub(crate) config: &'a ServeConfig,
    /// What is odd about the settings.
    pub(crate) config_warnings: &'a [String],
    /// `--health-addr`, and what it stands for.
    pub(crate) health: Option<(&'a str, HealthBindDecision)>,
    /// Who can log in. With `None`, everybody may do everything. [`crate::wire_bind_decision`] refuses that if others can reach the port.
    pub(crate) auth: Option<Arc<AuthConfig>>,
    /// Limits for clients that have not logged in, if others can reach the port (#633).
    pub(crate) preauth: Option<PreAuthConfig>,
    pub(crate) tls: TlsTermination,
    pub(crate) audit: AuditEmitter,
    /// Where the broker reports what happens to messages (#770), if it does.
    pub(crate) spans: Option<SpanSink>,
    /// Where the settings come from, if there is a file with them.
    pub(crate) reload: Option<&'a reload::Origin>,
    /// What the broker copies from and to others itself (#1075).
    pub(crate) links: Links,
}

/// Serves clients with this engine until somebody stops the broker.
pub(crate) fn run_broker(
    engine: BrokerEngine,
    setup: &Setup<'_>,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let config = setup.config;
    let (engine, actor) = start_engine(engine, config, setup.auth.as_deref(), setup.spans.as_ref());
    let stop = Stop::default();
    // Before the broker says that it listens. Whoever reads that can stop it at once.
    let signals = {
        let (origin, audit) = (setup.reload.cloned(), setup.audit.clone());
        let engine = engine.clone();
        SignalThread::start(&stop, move |log| {
            let change = |fresh: &ServeConfig| reload::change(&engine, fresh);
            read_settings_again(origin.as_ref(), &audit, log, change);
        })?
    };
    let (listener, local) = listen(setup.addr)?;
    setup.announce(local, out)?;
    let check = check_disk(setup.data_dir, config, CHECK_TIME)?;
    let signs = Signs {
        check: check.as_ref().map(DiskCheck::metrics),
        ..Signs::new()
    };
    let health = {
        let engine = engine.clone();
        HealthThread::start(setup, &stop, &signs, out, move |port| port.serve(&engine))?
    };
    let clients = setup.clients(&signs);
    setup.links.start(&stop.shutdown, || true)?;
    let result = serve_clients(
        &listener,
        &engine,
        &stop.shutdown,
        &signs.clock,
        &signs.progress,
        &clients,
    );
    // If an error has ended it, nobody has told the others yet.
    stop.begin();
    drop(check);
    // So that no reload comes in between.
    signals.stop();
    // Stores the messages that are on their way, and the position of every group, so that nothing comes again that was confirmed (#195).
    let drained = result.is_ok().then(|| {
        let limit = Some(config.drain_timeout_ms).filter(|millis| *millis > 0);
        engine.shutdown_within(limit.map(Duration::from_millis))
    });
    // Not earlier, so that `/readyz` says "draining" until the end (#637).
    if let Some(health) = health {
        health.stop();
    }
    result.map_err(|e| CliError::Internal(format!("serve loop failed: {e}")))?;
    match drained.flatten() {
        Some(Ok(result)) => {
            result.map_err(|e| CliError::Internal(format!("flushing cursors on shutdown: {e}")))?;
            drop(engine);
            let _ = actor.join();
        }
        Some(Err(ActorGone)) => {
            return Err(CliError::Internal(
                "the append actor exited before shutdown".to_string(),
            ));
        }
        None => {
            // Nobody waits for the actor any more, so this is for the disk like a crash: all that was confirmed is there, but the
            // positions of the groups may not be the last ones.
            let _ = writeln!(
                LogWriter::default(),
                "WARN: graceful drain exceeded --drain-timeout-ms ({} ms); forcing exit. Every \
                 acked record is durable (fsynced before its ack); a restart may redeliver up to \
                 --checkpoint-interval of already-acked messages (the at-least-once contract).",
                config.drain_timeout_ms
            );
        }
    }
    has_stopped();
    Ok(())
}

/// The last event in the log if a broker has stopped because somebody wanted it to. Without it, the broker was killed, or it has ended
/// with an error.
fn has_stopped() {
    tracing::info!("the broker has stopped");
}

/// Gives an engine a thread of its own, and tells both what the settings say about every request. The thread returns the engine when it ends.
fn start_engine(
    mut engine: BrokerEngine,
    config: &ServeConfig,
    auth: Option<&AuthConfig>,
    spans: Option<&SpanSink>,
) -> (
    EngineHandle<AnyPlace<StdFs>, SystemClock>,
    JoinHandle<BrokerEngine>,
) {
    // If tenants share streams, a group of another tenant does not hold back the deletion of old messages (#1170).
    let sharing = auth.and_then(AuthConfig::sharing);
    engine.set_cross_tenant_sharing_active(sharing.is_some_and(|sharing| !sharing.is_empty()));
    if let Some(tenants) = auth.and_then(AuthConfig::tenants) {
        engine.set_tenant_quotas(tenants.quotas());
    }
    let (engine, actor) =
        spawn_actor_with_gather(engine, DEFAULT_CHANNEL_BOUND, config.commit_gather_us);
    let engine = engine.with_zero_copy_sendfile(config.zero_copy_sendfile);
    if let Some(spans) = spans {
        engine.set_span_sink(spans.clone());
    }
    // If the engine takes longer than this for one thing, most likely because its disk hangs, the health port says so (#862).
    engine.set_actor_watchdog_bound(config.actor_watchdog_bound_ms.saturating_mul(1_000_000));
    (engine, actor)
}

/// Looks for damage in the messages on the disk while the broker runs (#1451), so often. There is nothing to look at if the broker has
/// no `data_dir`. With `--compact`, the new segment of a compaction would look as if its end was damaged.
fn check_disk(
    data_dir: Option<&Path>,
    config: &ServeConfig,
    every: Duration,
) -> Result<Option<DiskCheck>, CliError> {
    let Some(dir) = data_dir.filter(|_| !config.compact) else {
        return Ok(None);
    };
    let root = StdFs::read_only(dir.to_path_buf());
    let check = DiskCheck::start(root, SystemClock::new(), every);
    let check = check.map_err(|e| {
        CliError::Internal(format!(
            "cannot start the thread that looks for damage: {e}"
        ))
    })?;
    Ok(Some(check))
}

/// Opens the port for clients.
fn listen(addr: &str) -> Result<(TcpListener, SocketAddr), CliError> {
    let listener = TcpListener::bind(addr)
        .map_err(|e| CliError::Internal(format!("cannot bind {addr}: {e}")))?;
    let local = listener
        .local_addr()
        .map_err(|e| CliError::Internal(format!("cannot read local address: {e}")))?;
    Ok((listener, local))
}

impl Setup<'_> {
    /// Says where the broker listens, and what is worth knowing about its settings.
    ///
    /// The first line is for whoever has started the broker, and may be all that is read there. So the rest goes to the log, except for
    /// what somebody has to know who starts a broker by hand.
    fn announce(&self, local: SocketAddr, out: &mut impl Write) -> Result<(), CliError> {
        let config = self.config;
        match self.data_dir {
            Some(dir) => writeln!(
                out,
                "ironbus listening on {local}, data dir {}",
                dir.display()
            )?,
            None => writeln!(
                out,
                "ironbus listening on {local}, storage memory (ephemeral)"
            )?,
        }
        if config.storage == StorageArg::Memory {
            writeln!(
                out,
                "WARN: --storage memory: this broker is EPHEMERAL. Records live only in this \
                 process's RAM: NO files, NO fsync, NO power-loss or restart durability. A clean stop \
                 or a crash loses EVERY acknowledged message, and a supervisor restart \
                 (Restart=on-failure) revives an EMPTY broker. An ack still survives a connection drop \
                 and an engine hiccup within this process's lifetime."
            )?;
        }
        // A broken stderr does not keep the broker from starting.
        let mut log = std::io::stderr();
        let settings = materialized_config_line(config, &local.to_string(), self.data_dir);
        let _ = writeln!(log, "{settings}");
        for warning in self.config_warnings {
            let _ = writeln!(log, "WARN: config: {warning}");
        }
        if config.commit_gather_us != DEFAULT_COMMIT_GATHER_US {
            let _ = writeln!(
                log,
                "WARN: --commit-gather-us is DEPRECATED and ignored (#1040): the durable sync tier \
                 now pipelines its fdatasync with a self-clocking group commit (the in-flight barrier \
                 IS the batching window), which strictly dominates the retired wall-clock gather. The \
                 value {} was accepted for config compatibility and has no effect; remove the flag. \
                 The related admission bound is `--sync-max-dirty-bytes` (currently {}).",
                config.commit_gather_us, config.sync_max_dirty_bytes
            );
        }
        if config.durability_level.waives_i2() {
            writeln!(
                out,
                "WARN: --durability-level {level}: I2 (ack-implies-durable) is WAIVED; this broker is NOT \
                 power-loss safe. An ack no longer implies the record is durable. Worst-case acknowledged \
                 loss on a power cut: {loss}. Only `--durability-level sync` (the default) loses zero \
                 acknowledged data on a power loss.",
                level = config.durability_level.as_str(),
                loss = durability_loss_description(config),
            )?;
        }
        if config.allow_unlimited_deliver
            && (config.max_deliver == 0 || config.max_deliver == u32::MAX)
        {
            writeln!(
                out,
                "WARN: --max-deliver is unlimited (--allow-unlimited-deliver): a poison message can \
                 redeliver forever and is never dead-lettered"
            )?;
        }
        self.audit.emit(&AuditEvent::ConfigChange {
            summary: "startup".to_string(),
        });
        Ok(())
    }

    /// Which clients can come, and how they are treated.
    fn clients(&self, signs: &Signs) -> Clients {
        let limits = self.preauth.filter(PreAuthConfig::any_enabled);
        let preauth = limits.map(|limits| {
            let clock: Arc<dyn Clock> = Arc::new(signs.clock.clone());
            Arc::new(PreAuthGuard::new(limits, clock, Arc::clone(&signs.connz)))
        });
        Clients {
            auth: self.auth.clone(),
            preauth,
            tls: self.tls.clone(),
            audit: Some(self.audit.clone()),
            connz: Arc::clone(&signs.connz),
            ..Clients::new(self.config.max_connections)
        }
    }
}

/// What the health port sees of the others.
struct Signs {
    /// Its clones have the same beginning, so times of one can be compared with those of another.
    clock: SystemClock,
    /// Marked all the time by the loop that takes clients (#95).
    progress: Arc<LivenessBeacon>,
    connz: Arc<ConnectionMetrics>,
    /// What the broker knows about damage on its disk, if it looks for that.
    check: Option<Arc<CheckMetrics>>,
}

impl Signs {
    fn new() -> Signs {
        let clock = SystemClock::new();
        let progress = Arc::new(LivenessBeacon::new(clock.now_monotonic_nanos()));
        Signs {
            clock,
            progress,
            connz: Arc::default(),
            check: None,
        }
    }
}

/// Tells all threads that the broker stops.
#[derive(Clone, Default)]
struct Stop {
    /// Set first. From then on `/readyz` says 503, so that an orchestrator sends nothing new here (#637).
    draining: Arc<AtomicBool>,
    /// From then on, the broker takes no more clients. It looks at this about every 50 ms.
    shutdown: Arc<AtomicBool>,
}

impl Stop {
    fn begin(&self) {
        self.draining.store(true, Ordering::Release);
        self.shutdown.store(true, Ordering::Release);
    }
}

/// The thread that answers on the health port. It goes on while the broker stops, so it has to be stopped last.
struct HealthThread {
    shutdown: Arc<AtomicBool>,
    thread: JoinHandle<()>,
}

impl HealthThread {
    /// Opens the port, if there is an address for one, and lets `serve` answer the requests.
    ///
    /// `--health-addr` was checked already, with what it stands for. The port is opened at exactly that.
    fn start(
        setup: &Setup<'_>,
        stop: &Stop,
        signs: &Signs,
        out: &mut impl Write,
        serve: impl FnOnce(&HealthPort<'_, SystemClock>) -> std::io::Result<()> + Send + 'static,
    ) -> Result<Option<HealthThread>, CliError> {
        let config = setup.config;
        let Some((addr, decision)) = &setup.health else {
            if config.enable_admin {
                writeln!(
                    out,
                    "WARN: --enable-admin has no effect without --health-addr (the /admin endpoint is \
                     served by the health server)"
                )?;
            }
            return Ok(None);
        };
        if decision.warn_public {
            writeln!(
                out,
                "WARN: --health-allow-public: binding the UNAUTHENTICATED, UNENCRYPTED health surface to \
                 non-loopback {addr} (/metrics, /healthz, /readyz exposed to the network, and /admin with \
                 --enable-admin). Restrict it at the network layer."
            )?;
        }
        let listener = TcpListener::bind(decision.addrs.as_slice())
            .map_err(|e| CliError::Internal(format!("cannot bind health {addr}: {e}")))?;
        let local = listener
            .local_addr()
            .map_err(|e| CliError::Internal(format!("cannot read health address: {e}")))?;
        let admin_enabled = config.enable_admin;
        let admin = if admin_enabled {
            ", /admin [read-only, unauthenticated]"
        } else {
            ""
        };
        writeln!(
            out,
            "ironbus health endpoints on {local} (/healthz, /readyz, /metrics{admin})"
        )?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let liveness_window_nanos = config.health_liveness_window_ms.saturating_mul(1_000_000);
        let min_free_bytes = config.min_free_bytes;
        let data_dir = setup.data_dir.map(Path::to_path_buf);
        let draining = Arc::clone(&stop.draining);
        let (clock, progress) = (signs.clock.clone(), Arc::clone(&signs.progress));
        let (connz, check) = (Arc::clone(&signs.connz), signs.check.clone());
        let links = setup.links.metrics();
        let is_over = Arc::clone(&shutdown);
        let thread = std::thread::spawn(move || {
            // An error means that the port does not work at all. The broker goes on without it.
            let _ = serve(&HealthPort {
                listener: &listener,
                shutdown: &is_over,
                draining: &draining,
                admin_enabled,
                progress: &progress,
                liveness_window_nanos,
                clock: &clock,
                connz: &connz,
                disk: data_dir.as_deref().map(|dir| DataDisk {
                    dir,
                    min_free_bytes,
                }),
                check: check.as_deref(),
                links: &links,
            });
        });
        Ok(Some(HealthThread { shutdown, thread }))
    }

    fn stop(self) {
        self.shutdown.store(true, Ordering::Release);
        let _ = self.thread.join();
    }
}

/// The thread that waits for signals.
struct SignalThread {
    handle: signal_hook::iterator::Handle,
    thread: JoinHandle<()>,
}

impl SignalThread {
    /// SIGINT and SIGTERM stop the broker (#195). SIGHUP never does (#380): `on_hangup` says what it means instead.
    ///
    /// This is an ordinary thread, not a signal handler, so `on_hangup` may do anything. What it writes goes to the log.
    fn start(
        stop: &Stop,
        mut on_hangup: impl FnMut(&mut LogWriter) + Send + 'static,
    ) -> Result<SignalThread, CliError> {
        use signal_hook::consts::{SIGHUP, SIGINT, SIGTERM};

        let mut signals = signal_hook::iterator::Signals::new([SIGINT, SIGTERM, SIGHUP])
            .map_err(|e| CliError::Internal(format!("cannot install the signal handler: {e}")))?;
        let handle = signals.handle();
        let stop = stop.clone();
        let thread = std::thread::spawn(move || {
            let mut log = LogWriter::default();
            for signal in signals.forever() {
                if signal == SIGHUP {
                    on_hangup(&mut log);
                } else {
                    stop.begin();
                    let signal = signal_hook::low_level::signal_name(signal);
                    tracing::info!(signal, "the broker stops");
                    break;
                }
            }
        });
        Ok(SignalThread { handle, thread })
    }

    /// Waits until the thread has ended.
    fn stop(self) {
        self.handle.close();
        let _ = self.thread.join();
    }
}

/// What SIGHUP does: the broker reads its settings again, if they come from a file. `change` makes them count, see [`reload::reload`].
fn read_settings_again(
    origin: Option<&reload::Origin>,
    audit: &AuditEmitter,
    log: &mut LogWriter,
    change: impl FnOnce(&ServeConfig) -> bool,
) {
    let Some(origin) = origin else {
        let _ = writeln!(
            log,
            "SIGHUP: no --config file is set, so there is nothing to re-read; the \
             broker keeps running (use SIGINT or SIGTERM to stop it)"
        );
        return;
    };
    if reload::reload(origin, log, change) {
        // What has changed is in the log.
        audit.emit(&AuditEvent::ConfigChange {
            summary: "sighup-reload".to_string(),
        });
    }
}

#[cfg(test)]
mod tests;
