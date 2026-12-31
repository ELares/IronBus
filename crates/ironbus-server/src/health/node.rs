// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the health port says about a node of a cluster (#1378).
//!
//! If the broker runs on this node, it says the same as about any other broker, and also how the cluster is. If not:
//!
//! - `/healthz` says 200, unless the node hangs.
//! - `/readyz` says 200 while another node leads, and this one has what it had missed. It tells clients where the other one is, and can
//!   take over. So an orchestrator that restarts one node after the other knows when it can go on.
//! - `/metrics` has what there is without a broker.
//! - `/admin` says 503.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::Duration;

use ironbus_core::clock::Clock;
use ironbus_storage::fs::Filesystem;

use super::{
    connz_metric_lines, disk_lines, health_shed_lines, limits, process_lines, ready_text, respond,
    respond_state, DiskMetrics, HealthPort, HealthShedSnapshot, Request,
};
use crate::engine::crate_version;
use crate::replicated::broker::{ClusterBroker, Here};
use crate::replicated::cluster::{Phase, Status};
use crate::replicated::identity::list;

/// When the port was opened, which is when the process has started.
#[derive(Clone, Copy)]
struct Start {
    unix_seconds: u64,
    monotonic_nanos: u64,
}

impl<C: Clock + Clone + 'static> HealthPort<'_, C> {
    /// Answers requests about a node of a cluster until [`HealthPort::shutdown`] is set. If the node takes longer than `longest` for one
    /// thing, most likely because its disk hangs, `/healthz` says 503.
    ///
    /// # Errors
    /// As [`HealthPort::serve`].
    pub fn serve_node<F>(
        &self,
        node: &ClusterBroker<F, C>,
        longest: Option<Duration>,
    ) -> std::io::Result<()>
    where
        F: Filesystem + Clone + 'static,
    {
        let start = Start {
            unix_seconds: self.clock.now_unix_millis() / 1000,
            monotonic_nanos: self.clock.now_monotonic_nanos(),
        };
        self.answer_all(|request| self.answer_about_node(node, longest, start, request))
    }

    fn answer_about_node<F>(
        &self,
        node: &ClusterBroker<F, C>,
        longest: Option<Duration>,
        start: Start,
        mut request: Request,
    ) -> std::io::Result<()>
    where
        F: Filesystem + Clone + 'static,
    {
        let (here, status) = (node.here(), node.cluster().status());
        let stream = &mut request.stream;
        match request.path.as_str() {
            "/healthz" => {
                let state = self.liveness_of_node(&here, &status, longest);
                respond_state(stream, state.map(|()| "ok"))
            }
            "/readyz" => respond_state(stream, self.readiness_of_node(&here, &status)),
            "/metrics" => {
                let metrics = self.metrics_of_node(&here, &status, start, request.shed);
                respond(stream, 200, "OK", &metrics)
            }
            "/admin" if self.admin_enabled => {
                if let Here::Broker(engine) = &here {
                    return self.answer_admin(engine, &mut request);
                }
                let text = match status.leader.filter(|leader| *leader != status.node) {
                    Some(leader) => format!("the broker runs on node {leader} of the cluster"),
                    None => "no broker runs on this node".to_owned(),
                };
                respond(stream, 503, "Service Unavailable", &text)
            }
            _ => respond(stream, 404, "Not Found", "unknown endpoint"),
        }
    }

    /// Why somebody has to restart this node, if there is a reason. A cluster without a leader is none, since the restart of a node only
    /// makes that worse.
    fn liveness_of_node<F>(
        &self,
        here: &Here<F, C>,
        status: &Status,
        longest: Option<Duration>,
    ) -> Result<(), &'static str>
    where
        F: Filesystem + Clone + 'static,
    {
        if longest.is_some_and(|longest| status.busy > longest) {
            return Err("the disk of this node does not answer");
        }
        match here {
            Here::Broker(engine) => self.liveness(engine),
            _ => self.check_progress(),
        }
    }

    /// What `/readyz` says, or why this node cannot do its part.
    fn readiness_of_node<F>(&self, here: &Here<F, C>, status: &Status) -> Result<String, String>
    where
        F: Filesystem + Clone + 'static,
    {
        let mut limits = match here {
            Here::Broker(engine) => self.readiness(engine)?,
            _ if self.is_draining() => return Err("draining".to_owned()),
            Here::Starting => return Err("the broker is starting".to_owned()),
            Here::Failed(error) => {
                let why = &error.reason;
                return Err(format!("the broker cannot start on this node: {why}"));
            }
            Here::Nothing => limits(0, DiskMetrics::read(self.disk, false, false), false),
        };
        match status.phase {
            Phase::Waits => {
                let why = "the cluster begins when all of its nodes are there; the log says which are missing";
                return Err(why.to_owned());
            }
            Phase::Asks => {
                let why = "the cluster has not taken this node in yet; the log of the broker that serves clients says why";
                return Err(why.to_owned());
            }
            Phase::Reads => return Err("the node is starting".to_owned()),
            Phase::TakesPart => {}
        }
        limits.extend(missing_connections(&status.others));
        let damaged = status.checks.damaged;
        if damaged > 0 {
            limits.push(format!(
                "files of this node are damaged ({damaged}), and no other node has good bytes for them; the log says which"
            ));
        }
        if matches!(here, Here::Broker(_)) {
            return Ok(ready_text(&limits));
        }
        if status.is_stuck {
            return Err("the disk of this node does not answer".to_owned());
        }
        match status.leader {
            Some(leader) if leader == status.node => Err("the broker is starting".to_owned()),
            Some(_) if !status.figures.is_up_to_date => {
                Err("this node is still getting what it has missed".to_owned())
            }
            Some(leader) if limits.is_empty() => {
                Ok(format!("ready: node {leader} of the cluster leads"))
            }
            Some(_) => Ok(ready_text(&limits)),
            None => {
                let first = "no node of the cluster leads".to_owned();
                let all = [first].into_iter().chain(limits).collect::<Vec<_>>();
                Err(all.join("; and "))
            }
        }
    }

    fn metrics_of_node<F>(
        &self,
        here: &Here<F, C>,
        status: &Status,
        start: Start,
        shed: HealthShedSnapshot,
    ) -> String
    where
        F: Filesystem + Clone + 'static,
    {
        let of_broker = match here {
            // If it ends just now, there is none any more.
            Here::Broker(engine) => self.metrics(engine, shed).ok(),
            _ => None,
        };
        let mut text = of_broker.unwrap_or_else(|| {
            let mut text = connz_metric_lines(self.connz.snapshot());
            text.push_str(&health_shed_lines(shed));
            disk_lines(&mut text, DiskMetrics::read(self.disk, false, false));
            let now = self.clock.now_monotonic_nanos();
            let uptime = now.saturating_sub(start.monotonic_nanos) / 1_000_000_000;
            process_lines(&mut text, crate_version(), start.unix_seconds, uptime);
            text
        });
        cluster_lines(&mut text, status);
        text
    }
}

/// Says to which of the `others` this node has no connection, and why (see [`Status::others`]).
fn missing_connections(others: &BTreeMap<u64, Option<String>>) -> Vec<String> {
    // Often, the reason is the same for all of them.
    let mut missing: Vec<(&str, Vec<u64>)> = Vec::new();
    for (node, problem) in others {
        let Some(problem) = problem else { continue };
        match missing.iter_mut().find(|(known, _)| known == problem) {
            Some((_, nodes)) => nodes.push(*node),
            None => missing.push((problem, vec![*node])),
        }
    }
    let missing = missing.into_iter().map(|(problem, nodes)| {
        let nodes = list(&nodes);
        format!("there is no connection to node {nodes} of the cluster: {problem}")
    });
    missing.collect()
}

/// How the cluster is, as this node sees it.
fn cluster_lines(s: &mut String, status: &Status) {
    let _ = write!(
        s,
        "# HELP ironbus_cluster_leads Whether this node leads the cluster (1), so that the broker runs here, or not (0).\n\
         # TYPE ironbus_cluster_leads gauge\n\
         ironbus_cluster_leads {leads}\n\
         # HELP ironbus_cluster_leader The number of the node that leads, as far as this one knows, or 0.\n\
         # TYPE ironbus_cluster_leader gauge\n\
         ironbus_cluster_leader {leader}\n\
         # HELP ironbus_cluster_term A number that is larger for each new leader.\n\
         # TYPE ironbus_cluster_term gauge\n\
         ironbus_cluster_term {term}\n\
         # HELP ironbus_cluster_log_bytes The size of the log with which the nodes agree on changes, on this node.\n\
         # TYPE ironbus_cluster_log_bytes gauge\n\
         ironbus_cluster_log_bytes {log_bytes}\n\
         # HELP ironbus_cluster_connected Whether this node has a connection to another one (1) or not (0).\n\
         # TYPE ironbus_cluster_connected gauge\n",
        leads = u8::from(status.leader == Some(status.node)),
        leader = status.leader.unwrap_or(0),
        term = status.figures.term,
        log_bytes = status.figures.log_bytes,
    );
    for (node, problem) in &status.others {
        let is_there = u8::from(problem.is_none());
        let _ = writeln!(s, "ironbus_cluster_connected{{node=\"{node}\"}} {is_there}");
    }
    let _ = write!(
        s,
        "# HELP ironbus_cluster_missing_changes How many changes another node has not confirmed yet. Only the node that leads knows that.\n\
         # TYPE ironbus_cluster_missing_changes gauge\n"
    );
    for (node, missing) in &status.figures.missing {
        let _ = writeln!(
            s,
            "ironbus_cluster_missing_changes{{node=\"{node}\"}} {missing}"
        );
    }
    let _ = write!(
        s,
        "# HELP ironbus_cluster_repairs_total How many damaged places in the files of this node have got the good bytes of another one.\n\
         # TYPE ironbus_cluster_repairs_total counter\n\
         ironbus_cluster_repairs_total {repaired}\n\
         # HELP ironbus_cluster_damaged_files How many files of this node are damaged although it has asked the others for good bytes.\n\
         # TYPE ironbus_cluster_damaged_files gauge\n\
         ironbus_cluster_damaged_files {damaged}\n\
         # HELP ironbus_cluster_last_check_timestamp_seconds When this node has last looked at all its files, in Unix seconds, or 0.\n\
         # TYPE ironbus_cluster_last_check_timestamp_seconds gauge\n\
         ironbus_cluster_last_check_timestamp_seconds {ended}\n",
        repaired = status.checks.repaired,
        damaged = status.checks.damaged,
        ended = status.checks.ended.unwrap_or(0),
    );
}

#[cfg(all(test, unix))]
mod tests;
