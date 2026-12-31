// SPDX-License-Identifier: MIT OR Apache-2.0
use super::super::tests::{request, split_body};
use super::*;
use crate::clock::SystemClock;
use crate::connz::ConnectionMetrics;
use crate::liveness::LivenessBeacon;
use crate::replicated::broker::tests::{other_error, start_broker, Disk, Nodes, PATIENCE};
use crate::replicated::cluster::Checks;
use crate::replicated::node::Figures;
use ironbus_core::clock::ManualClock;
use ironbus_storage::fs::InMemoryFs;
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

/// What the health port of a node answers: the code and the text.
fn ask(node: &ClusterBroker<Disk, SystemClock>, path: &str) -> (u32, String) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let shutdown = AtomicBool::new(false);
    let port = HealthPort {
        listener: &listener,
        shutdown: &shutdown,
        draining: &AtomicBool::new(false),
        admin_enabled: true,
        progress: &LivenessBeacon::new(0),
        liveness_window_nanos: 0,
        clock: &SystemClock::new(),
        connz: &ConnectionMetrics::new(),
        disk: None,
        check: None,
        links: &[],
    };
    let answer = std::thread::scope(|threads| {
        threads.spawn(|| port.serve_node(node, None).unwrap());
        // The scope waits for the port, so that must end in any case.
        let line = format!("GET {path} HTTP/1.1\r\n\r\n");
        let answer = std::panic::catch_unwind(|| request(address, &line));
        shutdown.store(true, Ordering::Release);
        answer.unwrap()
    });
    let (head, body) = split_body(&answer);
    let code = head.split(' ').nth(1).unwrap().parse().unwrap();
    (code, body.to_owned())
}

/// Waits until `/readyz` says something that begins like this.
fn wait_for(nodes: &Nodes, at: usize, code: u32, begin: &str) {
    let start = Instant::now();
    loop {
        let answer = ask(nodes.node(at), "/readyz");
        if answer.0 == code && answer.1.starts_with(begin) {
            return;
        }
        assert!(start.elapsed() < PATIENCE, "{at}: {answer:?}, not {begin}");
    }
}

/// What the nodes say, if that is not right while the one at `leader` leads.
fn wrong_answers(nodes: &Nodes, leader: usize) -> Vec<String> {
    let mut wrong = Vec::new();
    let number = leader + 1;
    for at in 0..3 {
        let is_leading = at == leader;
        let mut check = |is_right: bool, what: String| {
            if !is_right {
                wrong.push(format!("node {}: {what}", at + 1));
            }
        };
        let ready = if is_leading {
            "ready".to_owned()
        } else {
            format!("ready: node {number} of the cluster leads")
        };
        for (path, code, text) in [
            ("/healthz", 200, "ok"),
            ("/readyz", 200, &ready),
            ("/other", 404, "unknown endpoint"),
        ] {
            let answer = ask(nodes.node(at), path);
            check(answer == (code, text.to_owned()), format!("{answer:?}"));
        }
        let (code, admin) = ask(nodes.node(at), "/admin");
        let text = format!("the broker runs on node {number} of the cluster");
        let is_right = if is_leading {
            code == 200 && admin.starts_with('{')
        } else {
            code == 503 && admin == text
        };
        check(is_right, format!("{code}: {admin}"));
        let (code, metrics) = ask(nodes.node(at), "/metrics");
        check(code == 200, metrics.clone());
        for (begin, expected) in [
            ("ironbus_build_info{", 1),
            ("ironbus_start_time_seconds ", 1),
            ("ironbus_uptime_seconds ", 1),
            ("ironbus_disk_free_bytes ", 1),
            ("ironbus_connections_open ", 1),
            ("ironbus_health_shed_total{reason=\"at_cap\"} ", 1),
            ("ironbus_cluster_term ", 1),
            ("ironbus_cluster_log_bytes ", 1),
            (&format!("ironbus_cluster_leader {number}"), 1),
            ("ironbus_cluster_leads 1", usize::from(is_leading)),
            ("ironbus_cluster_leads 0", usize::from(!is_leading)),
            ("ironbus_cluster_repairs_total 0", 1),
            ("ironbus_cluster_damaged_files 0", 1),
            ("ironbus_cluster_last_check_timestamp_seconds ", 1),
            ("ironbus_committed_offset ", usize::from(is_leading)),
            ("ironbus_cluster_connected{node=", 2),
            (
                "ironbus_cluster_missing_changes{node=",
                2 * usize::from(is_leading),
            ),
        ] {
            let lines = metrics.lines().filter(|line| line.starts_with(begin));
            let count = lines.count();
            check(count == expected, format!("{count} times {begin}"));
        }
    }
    wrong
}

/// Each node also says what the others have to know about it while its broker does not run.
#[test]
fn every_node_says_how_it_is() {
    let mut nodes = Nodes::new(3, Arc::new(start_broker));
    let start = Instant::now();
    let leader = loop {
        // On a slow machine, another node can begin to lead at any time.
        let leader = nodes.wait_for_broker();
        let wrong = wrong_answers(&nodes, leader);
        if wrong.is_empty() {
            break leader;
        }
        assert!(start.elapsed() < PATIENCE, "{wrong:#?}");
    };

    let (gone, other) = ((leader + 1) % 3, (leader + 2) % 3);
    // The reason depends on the system, and on what the node was doing.
    let without = |node: usize| format!("there is no connection to node {node} of the cluster: ");
    nodes.stop(gone).unwrap();
    let text = format!("ready, but {}", without(gone + 1));
    wait_for(&nodes, leader, 200, &text);
    wait_for(&nodes, other, 200, &text);
    let (_, metrics) = ask(nodes.node(other), "/metrics");
    for (at, is_there) in [(leader, 1), (gone, 0)] {
        let node = at + 1;
        let line = format!("ironbus_cluster_connected{{node=\"{node}\"}} {is_there}\n");
        assert!(metrics.contains(&line), "{metrics}");
    }

    // The last node alone is no majority. To start it again would not help.
    nodes.stop(leader).unwrap();
    let text = "no node of the cluster leads; and there is no connection to node ";
    wait_for(&nodes, other, 503, text);
    assert_eq!(ask(nodes.node(other), "/healthz"), (200, "ok".to_owned()));
    let none = (503, "no broker runs on this node".to_owned());
    assert_eq!(ask(nodes.node(other), "/admin"), none);
}

/// What a node says about itself if nothing is wrong, apart from this `change`.
fn status(change: impl FnOnce(&mut Status)) -> Status {
    let mut status = Status {
        node: 1,
        leader: Some(2),
        phase: Phase::TakesPart,
        others: BTreeMap::from([(2, None), (3, None)]),
        busy: Duration::from_secs(30),
        is_stuck: false,
        figures: Figures {
            is_up_to_date: true,
            ..Figures::default()
        },
        checks: Checks::default(),
    };
    change(&mut status);
    status
}

#[test]
fn a_node_says_why_it_has_no_connection() {
    let (hangs, is_off) = (Some("it hangs"), Some("it is off"));
    let first = "there is no connection to node 3 of the cluster: it hangs";
    let both = "there is no connection to node 2, 4 of the cluster: it is off";
    for (problems, texts) in [
        ([None; 3], vec![]),
        ([None, hangs, None], vec![first]),
        ([is_off, hangs, is_off], vec![both, first]),
    ] {
        let problems = problems.map(|problem| problem.map(str::to_owned));
        let others = (2..).zip(problems).collect();
        assert_eq!(missing_connections(&others), texts);
    }
}

#[test]
fn a_node_says_what_is_wrong() {
    let fine = status(|_| {});
    let leads = status(|it| it.leader = Some(1));
    let new = status(|it| {
        (it.leader, it.phase) = (None, Phase::Waits);
        it.others = BTreeMap::from([2, 3].map(|node| (node, Some("it is new".to_owned()))));
    });
    let asks = status(|it| (it.leader, it.phase) = (None, Phase::Asks));
    let reads = status(|it| (it.leader, it.phase) = (None, Phase::Reads));
    let hangs = status(|it| (it.busy, it.is_stuck) = (Duration::from_millis(30_001), true));
    let without_leader = status(|it| it.leader = None);
    let is_behind = status(|it| it.figures.is_up_to_date = false);
    let is_damaged = status(|it| it.checks.damaged = 2);
    let nothing = Here::<InMemoryFs, ManualClock>::Nothing;
    let failed = Here::Failed(other_error("a file is damaged"));
    let hanging = "the disk of this node does not answer";
    let clock = ManualClock::new();
    clock.advance_monotonic_nanos(1000);
    let draining = AtomicBool::new(false);
    let port = HealthPort {
        listener: &TcpListener::bind("127.0.0.1:0").unwrap(),
        shutdown: &AtomicBool::new(false),
        draining: &draining,
        admin_enabled: false,
        progress: &LivenessBeacon::new(0),
        liveness_window_nanos: 0,
        clock: &clock,
        connz: &ConnectionMetrics::new(),
        disk: None,
        check: None,
        links: &[],
    };
    let cases = [
        (&nothing, &fine, "ready: node 2 of the cluster leads"),
        (
            &nothing,
            &is_damaged,
            "ready, but files of this node are damaged (2), and no other node has good bytes for them; the log says which",
        ),
        (&nothing, &leads, "the broker is starting"),
        (&Here::Starting, &leads, "the broker is starting"),
        (
            &nothing,
            &asks,
            "the cluster has not taken this node in yet; the log of the broker that serves clients says why",
        ),
        (
            &nothing,
            &new,
            "the cluster begins when all of its nodes are there; the log says which are missing",
        ),
        (&nothing, &reads, "the node is starting"),
        (&nothing, &hangs, hanging),
        (
            &nothing,
            &is_behind,
            "this node is still getting what it has missed",
        ),
        (&nothing, &without_leader, "no node of the cluster leads"),
        (
            &failed,
            &fine,
            "the broker cannot start on this node: a file is damaged",
        ),
    ];
    for (here, status, text) in cases {
        let expected = if text.starts_with("ready") {
            Ok(text.to_owned())
        } else {
            Err(text.to_owned())
        };
        assert_eq!(port.readiness_of_node(here, status), expected);
        // To start it again would not help, unless its disk hangs for very long.
        let longest = Some(Duration::from_secs(30));
        let is_alive = port.liveness_of_node(here, status, longest);
        let expected = if text == hanging {
            Err(hanging)
        } else {
            Ok(())
        };
        assert_eq!(is_alive, expected, "{text}");
        assert_eq!(port.liveness_of_node(here, status, None), Ok(()));
    }
    draining.store(true, Ordering::Release);
    for (here, status, _) in cases {
        let state = port.readiness_of_node(here, status);
        assert_eq!(state, Err("draining".to_owned()));
    }
    // The loop that takes clients stands still.
    let port = HealthPort {
        liveness_window_nanos: 999,
        ..port
    };
    let state = port.liveness_of_node(&nothing, &fine, None);
    assert_eq!(state, Err("no event-loop progress"));
}
