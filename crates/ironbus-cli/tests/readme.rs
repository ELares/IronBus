// SPDX-License-Identifier: MIT OR Apache-2.0
//! The program in the README's section about the Rust client works as it is printed there, and so do the commands for partitions.
#![cfg(unix)]

mod broker;

use broker::Broker;
use std::process::Command;

/// The program from the README, except for the address.
#[allow(unused_variables)]
fn first_steps(address: &str) -> Result<(), Box<dyn std::error::Error>> {
    use ironbus_client::Client;
    use ironbus_proto::message::PubBody;

    let mut client = Client::connect(address)?;

    // Produce: the returned offset means the record is fsync'd durable.
    let message = PubBody {
        flags: 0,
        timestamp_ms: 0, // now
        key: b"sensor-12",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload: br#"{"temp":21.4}"#,
    };
    let offset = client.produce(&message)?;

    // Consume: join a work-group, fetch a batch, ack each message.
    client.subscribe("workers")?;
    let fetched = client.fetch(10)?;
    for m in &fetched.messages {
        client.ack(m.offset, m.generation)?;
    }

    // Named streams, and a consumer that reads one in batches, from where its group has got to.
    client.declare_stream("events")?;
    client.publish_to("events", &message)?;
    let mut consumer = client.streaming_consumer("events", "replay")?;
    for m in consumer.next_batch()?.messages {
        println!("{}: {}", m.offset, String::from_utf8_lossy(&m.payload));
    }
    consumer.finish()?;

    // The end of the program.
    Ok(())
}

/// The lines of `text` after the one that ends with `first`, up to `last`.
fn between<'a>(text: &'a str, first: &str, last: &str) -> Vec<&'a str> {
    let lines = text.lines().map(str::trim);
    let after = lines.skip_while(|line| !line.ends_with(first)).skip(1);
    after.take_while(|line| *line != last).collect()
}

#[test]
fn the_program_in_the_readme_works() {
    let readme = include_str!("../../../README.md");
    let (_, rust) = readme.split_once("\n### Rust\n").unwrap();
    let printed = between(rust, "```rust", "```");
    let start = "-> Result<(), Box<dyn std::error::Error>> {";
    let mut run = between(
        include_str!("readme.rs"),
        start,
        "// The end of the program.",
    );
    assert_eq!(run.pop(), Some(""));
    let printed: Vec<_> = printed
        .iter()
        .map(|line| line.replace("\"127.0.0.1:7777\"", "address"))
        .collect();
    assert_eq!(printed, run);

    let data = tempfile::tempdir().unwrap();
    let broker = Broker::start(data.path(), &[]);
    first_steps(broker.addr()).unwrap();
    // Both groups are done with their message.
    let mut client = broker.connect();
    client.subscribe("workers").unwrap();
    assert!(client.fetch(10).unwrap().messages.is_empty());
    let consumer = client.streaming_consumer("events", "replay").unwrap();
    assert_eq!(consumer.next_offset(), 1);
    broker.stop();
}

#[test]
fn the_commands_for_partitions_in_the_readme_work() {
    let readme = include_str!("../../../README.md");
    let (_, section) = readme
        .split_once("\n### Partitions and priority levels\n")
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start(&dir.path().join("data"), &[]);
    let run = |arguments: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_ironbus"))
            .args(arguments)
            .env("IRONBUS_CONFIG", dir.path().join("contexts.toml"))
            .output()
            .unwrap();
        assert!(output.status.success(), "{arguments:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap()
    };
    run(&["context", "create", "x", "--addr", broker.addr(), "--use"]);
    let commands = between(section, "```sh", "```");
    let said = commands.iter().map(|command| {
        let command = command.split(" #").next().unwrap();
        run(&command.split_whitespace().skip(1).collect::<Vec<_>>())
    });
    let said: Vec<String> = said.collect();
    assert_eq!(said.len(), 4, "{commands:?}");
    assert!(said[2].contains("payload=hello"), "{said:?}");
    broker.stop();
}
