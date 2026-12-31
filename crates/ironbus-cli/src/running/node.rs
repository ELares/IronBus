// SPDX-License-Identifier: MIT OR Apache-2.0
//! Runs a node of a cluster. The node is there all the time, and its broker while the node leads, see [`ironbus_server::replicated`].

use std::io::Write;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ironbus_server::clock::SystemClock;
use ironbus_server::replicated::broker::{ClusterBroker, Here, Service, Start, StartError};
use ironbus_server::replicated::cluster::{Cluster, Settings};
use ironbus_server::replicated::key::PeerKey;
use ironbus_storage::any_place::AnyPlace;
use ironbus_storage::fs::StdFs;

use super::{listen, read_settings_again, start_engine, HealthThread, Setup};
use super::{SignalThread, Signs, Stop};
use crate::cluster::ClusterConfig;
use crate::{open_engine_with, reload, CliError, ServeConfig};

/// What a node needs besides the settings of a broker.
pub(crate) struct Member<'a> {
    pub(crate) cluster: &'a ClusterConfig,
    /// All nodes have the same one, or none.
    pub(crate) secret: Option<Arc<PeerKey>>,
    pub(crate) key_shared_groups: &'a [String],
    pub(crate) broadcast_groups: &'a [String],
}

/// Takes part in the cluster with this data directory, which nobody else uses, until somebody stops the node.
pub(crate) fn run_node(
    data_dir: &Path,
    member: &Member<'_>,
    setup: &Setup<'_>,
    out: &mut impl Write,
) -> Result<(), CliError> {
    let config = setup.config;
    let cluster = member.cluster;
    let (listener, local) = listen(setup.addr)?;
    let (peer_listener, peer_local) = listen(cluster.listen_address())?;
    let signs = Signs::new();
    let settings = Settings {
        secret: member.secret.clone(),
        client_addresses: cluster.client_addresses.clone(),
        joins: cluster.joins,
        ..Settings::new(cluster.node, cluster.nodes.clone(), local.port())
    };
    let dir = StdFs::new(data_dir.to_path_buf());
    let started = Cluster::start(&dir, signs.clock.clone(), settings, peer_listener);
    let node = Arc::new(ClusterBroker::new(started.map_err(|error| {
        let text = format!("cannot use {} for this node: {error}", data_dir.display());
        match error.kind() {
            std::io::ErrorKind::InvalidInput => CliError::Usage(text),
            _ => CliError::Internal(text),
        }
    })?));
    // For the next broker that starts here.
    let its_config = Arc::new(Mutex::new(config.clone()));
    let stop = Stop::default();
    let signals = {
        let (origin, audit) = (setup.reload.cloned(), setup.audit.clone());
        let (its_config, node) = (Arc::clone(&its_config), Arc::clone(&node));
        SignalThread::start(&stop, move |log| {
            read_settings_again(origin.as_ref(), &audit, log, |fresh| {
                reload::take_over(&mut lock(&its_config), fresh);
                let fresh = fresh.clone();
                node.adjust(Arc::new(move |broker| {
                    // If the broker has ended meanwhile, the next one has these settings.
                    let _ = reload::change(broker, &fresh);
                }));
                true
            });
        })?
    };
    setup.announce(local, out)?;
    writeln!(
        out,
        "ironbus cluster: this is node {} of the nodes {}, and listens for the others on {peer_local}",
        cluster.node,
        cluster.numbers()
    )?;
    let millis = |millis: u64| Some(Duration::from_millis(millis)).filter(|time| !time.is_zero());
    let health = {
        let node = Arc::clone(&node);
        let longest = millis(config.actor_watchdog_bound_ms);
        HealthThread::start(setup, &stop, &signs, out, move |port| {
            port.serve_node(&node, longest)
        })?
    };
    let serves = {
        let node = Arc::clone(&node);
        move || matches!(node.here(), Here::Broker(_))
    };
    setup.links.start(&stop.shutdown, serves)?;
    let result = node.run(&Service {
        listener: &listener,
        clients: &setup.clients(&signs),
        clock: &signs.clock,
        progress: &signs.progress,
        start: start_brokers(its_config, member, setup),
        is_stopped: &stop.shutdown,
        stop_time: millis(config.drain_timeout_ms),
    });
    // If an error has ended it, nobody has told the others yet.
    stop.begin();
    signals.stop();
    if let Some(health) = health {
        health.stop();
    }
    result.map_err(|error| CliError::Internal(format!("this node has ended: {error}")))?;
    super::has_stopped();
    Ok(())
}

fn lock(config: &Mutex<ServeConfig>) -> MutexGuard<'_, ServeConfig> {
    config.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Starts a broker each time when this node begins to lead, with the settings that `config` has at that moment.
fn start_brokers(
    config: Arc<Mutex<ServeConfig>>,
    member: &Member<'_>,
    setup: &Setup<'_>,
) -> Arc<Start<StdFs, SystemClock>> {
    let key_shared_groups = member.key_shared_groups.to_vec();
    let broadcast_groups = member.broadcast_groups.to_vec();
    let (auth, spans) = (setup.auth.clone(), setup.spans.clone());
    Arc::new(move |files| {
        let config = lock(&config).clone();
        let (files, place) = (AnyPlace::Cluster(files), "of the cluster");
        let engine = open_engine_with(files, &config, &key_shared_groups, &broadcast_groups, place);
        let engine = engine.map_err(|it| StartError {
            reason: it.error.to_string(),
            is_damage: it.is_damage,
        })?;
        // Its thread ends when the broker is stopped.
        Ok(start_engine(engine, &config, auth.as_deref(), spans.as_ref()).0)
    })
}
