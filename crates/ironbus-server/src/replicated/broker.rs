// SPDX-License-Identifier: MIT OR Apache-2.0
//! The broker of a cluster. It runs on the node that leads, and nowhere else.
//!
//! All nodes take clients at their addresses all the time. While a node leads, its broker serves them. Otherwise, they hear which node
//! leads, see [`redirect`].
//!
//! When a node does not lead any more, the connections of its clients end before its broker notices anything. So they look for the new
//! leader at once, and none of them hears an error only because it has asked the wrong node.

use std::io;
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{sync_channel, RecvTimeoutError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use ironbus_core::clock::Clock;
use ironbus_storage::any_place::AnyPlace;
use ironbus_storage::fs::Filesystem;
use ironbus_storage::replicated::ReplicatedFs;

use super::cluster::{Cluster, Event};
use super::node::Role;
use crate::actor::{ActorGone, EngineHandle};
use crate::liveness::LivenessBeacon;
use crate::redirect::redirect;
use crate::server::{serve_clients, Clients};

/// How often this looks for what has changed.
const LOOK_TIME: Duration = Duration::from_millis(50);

/// How long a broker can take for its end when its node does not lead any more. After that, nobody waits for it: it may wait for a disk
/// that hangs.
const LEAVE_TIME: Duration = Duration::from_secs(2);

/// How long a node that stops waits until it does not lead any more.
const HAND_OVER_TIME: Duration = Duration::from_secs(2);

/// A broker that works with the files of a cluster. It is of the same type as one without a cluster, so a program that can run both has the
/// engine only once.
pub type Broker<F, C> = EngineHandle<AnyPlace<F>, C>;

/// Starts a broker with these files ([`AnyPlace::Cluster`]). This can take long.
pub type Start<F, C> = dyn Fn(ReplicatedFs<F>) -> Result<Broker<F, C>, StartError> + Send + Sync;

/// Why a broker cannot start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartError {
    /// A text for the operator.
    pub reason: String,
    /// Whether something in the files is damaged. If they [must be whole](Filesystem::must_be_whole), another node has better ones then.
    pub is_damage: bool,
}

/// Changes something in a running broker.
pub type Adjust<F, C> = dyn Fn(&Broker<F, C>) + Send + Sync;

/// What runs on a node.
#[derive(Clone)]
pub enum Here<F: Filesystem + Clone + 'static, C: Clock> {
    /// No broker, because this node does not lead.
    Nothing,
    /// A broker that is not ready for clients yet.
    Starting,
    /// The broker of the cluster.
    Broker(Broker<F, C>),
    /// No broker. It could not start when this node led the last time, and this is why.
    Failed(StartError),
}

/// How a node serves clients.
pub struct Service<'a, F: Filesystem + Clone + 'static, C: Clock> {
    /// Where they come.
    pub listener: &'a TcpListener,
    /// Who can come. Each broker has its own [`Clients::connections`].
    pub clients: &'a Clients,
    /// The time, for the next one and for limits.
    pub clock: &'a C,
    /// Marked all the time, so `/healthz` can tell whether the node is stuck.
    pub progress: &'a LivenessBeacon,
    /// Called each time when this node begins to lead.
    pub start: Arc<Start<F, C>>,
    /// Set by somebody else when the node has to stop.
    pub is_stopped: &'a AtomicBool,
    /// How long the broker can take then to save everything. With `None`, as long as it needs.
    pub stop_time: Option<Duration>,
}

/// A node of a cluster together with its broker, see the [module](self).
pub struct ClusterBroker<F: Filesystem + Clone + 'static, C: Clock> {
    cluster: Cluster<F>,
    here: Mutex<Here<F, C>>,
    /// See [`ClusterBroker::adjust`].
    adjust: Mutex<Option<Arc<Adjust<F, C>>>>,
}

/// What has changed.
enum Change<F: Filesystem> {
    Nothing,
    Role(Role<F>),
    /// [`Service::is_stopped`] is set.
    Stop,
}

impl<F, C> ClusterBroker<F, C>
where
    F: Filesystem + Clone + 'static,
    C: Clock + Clone + 'static,
{
    /// Nothing happens before [`ClusterBroker::run`], but the node already takes part in the cluster.
    #[must_use]
    pub fn new(cluster: Cluster<F>) -> ClusterBroker<F, C> {
        ClusterBroker {
            cluster,
            here: Mutex::new(Here::Nothing),
            adjust: Mutex::default(),
        }
    }

    /// The node.
    #[must_use]
    pub fn cluster(&self) -> &Cluster<F> {
        &self.cluster
    }

    fn lock(&self) -> MutexGuard<'_, Here<F, C>> {
        self.here.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What runs here at the moment.
    #[must_use]
    pub fn here(&self) -> Here<F, C> {
        self.lock().clone()
    }

    fn set(&self, here: Here<F, C>) {
        *self.lock() = here;
    }

    /// Changes the broker that runs here, if there is one, and each later one as soon as it has started. Whatever was given before
    /// does not count for later ones any more.
    pub fn adjust(&self, adjust: Arc<Adjust<F, C>>) {
        let now = Arc::clone(&adjust);
        *self.last_adjust() = Some(adjust);
        // A broker that is starting now sees it at its end.
        if let Here::Broker(broker) = self.here() {
            now(&broker);
        }
    }

    fn last_adjust(&self) -> MutexGuard<'_, Option<Arc<Adjust<F, C>>>> {
        self.adjust.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Serves clients until [`Service::is_stopped`] is set.
    ///
    /// # Errors
    /// Why this node cannot go on, or what the broker could not save at its end.
    pub fn run(&self, service: &Service<'_, F, C>) -> Result<(), String> {
        let mut role = Role::Follows(None);
        loop {
            let next = match role {
                Role::Leads(term, files) => self.lead(term, &files, service)?,
                Role::Follows(_) => self.follow(service)?,
            };
            match next {
                Some(next) => role = next,
                None => return Ok(()),
            }
        }
    }

    /// Tells clients which node leads, until it is this one. Returns that role, or `None` if the node has to stop.
    fn follow(&self, service: &Service<'_, F, C>) -> Result<Option<Role<F>>, String> {
        let work = |is_over: &AtomicBool| {
            let leader = || self.cluster.leader_address();
            let (listener, clock) = (service.listener, service.clock);
            let (progress, clients) = (service.progress, service.clients);
            redirect(listener, is_over, clock, progress, clients, &leader)
        };
        let is_end = |role: &Role<F>| matches!(role, Role::Leads(..));
        self.meanwhile(service, work, is_end, || false)
    }

    /// Runs the broker until this node does not lead any more. Returns what it does next, or `None` if it has to stop.
    fn lead(
        &self,
        term: u64,
        files: &ReplicatedFs<F>,
        service: &Service<'_, F, C>,
    ) -> Result<Option<Role<F>>, String> {
        tracing::info!(
            term,
            "this node leads the cluster now, and starts the broker"
        );
        let clients = Clients {
            connections: Arc::default(),
            remove_node: Some(self.cluster.remover()),
            ..service.clients.clone()
        };
        let connections = Arc::clone(&clients.connections);
        files.at_close(move || connections.close_all());
        self.set(Here::Starting);
        let broker = match self.start(term, files, service)? {
            Ok(broker) => broker,
            Err(next) => return Ok(next),
        };
        self.cluster.broker_has_started(term);
        tracing::info!(term, "the broker of the cluster runs on this node");
        {
            // Kept until the others see the broker, so that no change comes in between.
            let adjust = self.last_adjust();
            if let Some(adjust) = &*adjust {
                adjust(&broker);
            }
            self.set(Here::Broker(broker.clone()));
        }
        let work = |is_over: &AtomicBool| {
            let (listener, clock) = (service.listener, service.clock);
            serve_clients(
                listener,
                &broker,
                is_over,
                clock,
                service.progress,
                &clients,
            )
        };
        let next = self.meanwhile(service, work, |_| true, || files.damage().is_some());
        if matches!(next, Ok(None)) {
            return self.stop(&broker, files, service).map(|()| None);
        }
        if let Some(reason) = files.damage() {
            tracing::error!(
                term,
                reason,
                "files of this node are damaged, so its broker ends, and another node goes on if one can lead"
            );
            self.files_are_damaged(term, files, reason);
        } else {
            self.set(Here::Nothing);
            tracing::info!(term, "this node does not lead any more, so its broker ends");
        }
        clients.connections.close_all();
        // It cannot save anything any more. The new leader has everything.
        if broker.shutdown_within(Some(LEAVE_TIME)).is_none() {
            tracing::warn!(
                term,
                "the broker does not end, probably because the disk hangs"
            );
        }
        next
    }

    /// Starts a broker. If there is none in the end, this returns what comes next, as [`ClusterBroker::lead`] does.
    #[allow(clippy::type_complexity)]
    fn start(
        &self,
        term: u64,
        files: &ReplicatedFs<F>,
        service: &Service<'_, F, C>,
    ) -> Result<Result<Broker<F, C>, Option<Role<F>>>, String> {
        let (done, result) = sync_channel(1);
        let (start, its_files) = (Arc::clone(&service.start), files.clone());
        // This has a thread of its own because it can wait for a disk that hangs.
        let thread = std::thread::Builder::new().name("ironbus-start".to_owned());
        let thread = thread.spawn(move || {
            // If nobody waits any more, the broker is not needed, and ends.
            let _ = done.send(start(its_files));
        });
        thread.map_err(|error| format!("cannot start a thread: {error}"))?;
        let error = loop {
            // Nobody takes clients in the meantime, but that does not mean that the node is stuck.
            service
                .progress
                .mark_progress(service.clock.now_monotonic_nanos());
            match self.look(service, Duration::ZERO)? {
                Change::Nothing => {}
                Change::Role(next) => {
                    self.set(Here::Nothing);
                    return Ok(Err(Some(next)));
                }
                Change::Stop => {
                    // It has no clients yet, so another node can take over at once.
                    self.cluster.hand_over(HAND_OVER_TIME);
                    return Ok(Err(None));
                }
            }
            match result.recv_timeout(LOOK_TIME) {
                Ok(Ok(broker)) => return Ok(Ok(broker)),
                Ok(Err(error)) => break error,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    let reason = "its start has panicked".to_owned();
                    let is_damage = false;
                    break StartError { reason, is_damage };
                }
            }
        };
        let (reason, is_damage) = (&error.reason, error.is_damage);
        // It closes the files, so the error can also be a consequence of that.
        let damage = files.damage();
        if files.is_closed() && damage.is_none() {
            // Nothing is wrong with the broker. This node just does not lead any more.
            self.set(Here::Nothing);
        } else if damage.is_some() || (is_damage && files.must_be_whole()) {
            let reason = damage.filter(|_| !is_damage).unwrap_or(reason);
            tracing::error!(%reason, "files of this node are damaged, so the broker does not start with them if another node can lead");
            self.files_are_damaged(term, files, reason);
        } else {
            tracing::error!(%reason, "the broker cannot start on this node, so another one has to lead");
            self.set(Here::Failed(error));
            self.cluster.stop_leading();
        }
        Ok(Err(Some(Role::Follows(None))))
    }

    /// Ends the broker because the node has to stop, and lets another node lead.
    fn stop(
        &self,
        broker: &Broker<F, C>,
        files: &ReplicatedFs<F>,
        service: &Service<'_, F, C>,
    ) -> Result<(), String> {
        let saved = broker.shutdown_within(service.stop_time);
        let is_closed = files.is_closed();
        self.cluster.hand_over(HAND_OVER_TIME);
        match saved {
            Some(Ok(Ok(()))) => Ok(()),
            None => {
                tracing::warn!(
                    "the broker needs too long to save everything, so the node stops without that"
                );
                Ok(())
            }
            // Another node has everything that was confirmed.
            Some(_) if is_closed => Ok(()),
            Some(Ok(Err(error))) => {
                Err(format!("cannot save the positions of the groups: {error}"))
            }
            Some(Err(ActorGone)) => Err("the broker has ended too early".to_owned()),
        }
    }

    /// The broker cannot use `files` any more, because they are damaged. The node has to know that.
    fn files_are_damaged(&self, term: u64, files: &ReplicatedFs<F>, reason: &str) {
        self.set(Here::Failed(StartError {
            reason: reason.to_owned(),
            is_damage: true,
        }));
        // After this, the node has got all that the broker has changed.
        files.close();
        self.cluster.files_are_damaged(term);
    }

    /// Does `work` on a thread of its own, until this node has a role that `is_end` wants, and returns that. It also ends if it `has_failed`,
    /// and then, this node does not lead any more. Returns `None` if the node has to stop. In any case, `work` has ended, too.
    fn meanwhile(
        &self,
        service: &Service<'_, F, C>,
        work: impl FnOnce(&AtomicBool) -> io::Result<()> + Send,
        is_end: impl Fn(&Role<F>) -> bool,
        has_failed: impl Fn() -> bool,
    ) -> Result<Option<Role<F>>, String> {
        let is_over = AtomicBool::new(false);
        std::thread::scope(|threads| {
            let thread = std::thread::Builder::new().name("ironbus-accept".to_owned());
            let thread = thread.spawn_scoped(threads, || work(&is_over));
            let thread = thread.map_err(|error| format!("cannot start a thread: {error}"))?;
            let end = loop {
                if thread.is_finished() {
                    // It has failed.
                    break Ok(None);
                }
                if has_failed() {
                    break Ok(Some(Role::Follows(None)));
                }
                match self.look(service, LOOK_TIME) {
                    Ok(Change::Nothing) => {}
                    Ok(Change::Role(role)) if is_end(&role) => break Ok(Some(role)),
                    Ok(Change::Role(role)) => {
                        if let Role::Follows(Some(leader)) = role {
                            tracing::info!(leader, "another node leads the cluster now");
                        }
                    }
                    Ok(Change::Stop) => break Ok(None),
                    Err(reason) => break Err(reason),
                }
            };
            is_over.store(true, Ordering::Release);
            match thread.join() {
                Ok(Ok(())) => end,
                Ok(Err(error)) => Err(format!("cannot take connections: {error}")),
                Err(_) => Err("the thread that takes connections has panicked".to_owned()),
            }
        })
    }

    /// What has changed, or changes within `wait`.
    fn look(&self, service: &Service<'_, F, C>, wait: Duration) -> Result<Change<F>, String> {
        if service.is_stopped.load(Ordering::Acquire) {
            return Ok(Change::Stop);
        }
        match self.cluster.next_event(wait) {
            None => Ok(Change::Nothing),
            Some(Event::Role(role)) => Ok(Change::Role(role)),
            Some(Event::GoodFiles) => {
                let mut here = self.lock();
                if matches!(&*here, Here::Failed(error) if error.is_damage) {
                    *here = Here::Nothing;
                }
                Ok(Change::Nothing)
            }
            Some(Event::Failed(reason)) => Err(reason),
        }
    }
}

#[cfg(all(test, unix))]
pub(crate) mod tests;
