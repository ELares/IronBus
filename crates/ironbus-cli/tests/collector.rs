// SPDX-License-Identifier: MIT OR Apache-2.0
//! What a real OpenTelemetry collector hears from a broker (#352). The nightly workflow does this:
//!
//! ```sh
//! docker run -d --name collector -p 127.0.0.1:4317:4317 otel/opentelemetry-collector
//! IRONBUS_COLLECTOR=collector cargo test -p ironbus-cli --features otlp --test collector -- --ignored
//! ```
#![cfg(all(unix, feature = "otlp"))]

mod broker;

use broker::{message, Broker, PATIENCE};
use ironbus_client::proto::PubBody;
use std::process::Command;
use std::time::{Duration, Instant};

/// Waits until the collector has printed a span with this name. Returns what it says about the sender, and about the span.
fn wait_for(name: &str) -> (String, String) {
    let container = std::env::var("IRONBUS_COLLECTOR").expect("the name of its container");
    let deadline = Instant::now() + PATIENCE;
    loop {
        let printed = Command::new("docker").args(["logs", &container]).output();
        let printed = printed.unwrap();
        let printed = [printed.stdout, printed.stderr].concat();
        let printed = String::from_utf8_lossy(&printed).into_owned();
        // It says once who has sent something, and then what that is.
        let found = printed.split("ResourceSpans #").find_map(|sent| {
            let (sender, spans) = sent.split_once("ScopeSpans #")?;
            let is_wanted = |span: &&str| span.contains(&format!(": {name}\n"));
            let span = spans.split("\nSpan #").find(is_wanted)?;
            Some((sender.to_string(), span.to_string()))
        });
        if let Some(found) = found {
            return found;
        }
        assert!(Instant::now() < deadline, "no {name}: {printed}");
        std::thread::sleep(Duration::from_millis(200));
    }
}

fn check(found: &str, expected: &[&str]) {
    for part in expected {
        assert!(found.contains(part), "no {part:?} in {found}");
    }
}

#[test]
#[ignore = "needs the container of a collector"]
fn a_collector_hears_who_has_got_which_message() {
    let trace = "4bf92f3577b34da6a3ce929d0e0e4736";
    let headers = format!("traceparent: 00-{trace}-00f067aa0ba902b7-01");
    let publish_and_fetch = |broker: &Broker, stream: &str| {
        let mut client = broker.connect();
        client.declare_stream(stream).unwrap();
        client.subscribe_to(stream, "billing").unwrap();
        let message = PubBody {
            headers: headers.as_bytes(),
            ..message(b"new")
        };
        assert_eq!(client.publish_to(stream, &message).unwrap(), 0);
        assert_eq!(client.fetch(1).unwrap().messages.len(), 1);
    };
    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &["--enable-otlp-export"]);
    publish_and_fetch(&broker, "orders");

    let (sender, span) = wait_for("publish orders");
    let version = format!("-> service.version: Str({})", ironbus_server::version());
    check(&sender, &["-> service.name: Str(ironbus)", &version]);
    check(
        &span,
        &[
            &format!("Trace ID       : {trace}"),
            "Parent ID      : 00f067aa0ba902b7",
            "Kind           : Producer",
            "-> messaging.system: Str(ironbus)",
            "-> messaging.operation: Str(publish)",
            "-> messaging.destination.name: Str(orders)",
        ],
    );
    assert!(!span.contains("Start time     : 1970"), "{span}");

    let (_, span) = wait_for("deliver orders");
    check(
        &span,
        &[
            "Kind           : Consumer",
            "-> messaging.operation: Str(deliver)",
            "-> messaging.consumer.group.name: Str(billing)",
            &format!("-> Trace ID: {trace}"),
        ],
    );
    assert!(
        !span.contains(&format!("Trace ID       : {trace}")),
        "{span}"
    );
    broker.stop();

    // Whoever starts the broker can say more.
    let env = [
        ("OTEL_SERVICE_NAME", "shop"),
        (
            "OTEL_RESOURCE_ATTRIBUTES",
            "service.name=no,service.instance.id=broker-1",
        ),
    ];
    let broker = Broker::start_with_env(&env, data.path(), &["--enable-otlp-export"]);
    publish_and_fetch(&broker, "invoices");
    let (sender, _) = wait_for("publish invoices");
    let expected = [
        "-> service.name: Str(shop)",
        &version,
        "-> service.instance.id: Str(broker-1)",
    ];
    check(&sender, &expected);
    broker.stop();
}
