// SPDX-License-Identifier: MIT OR Apache-2.0
//! TIER-S STREAMING CONSUME: high-throughput replay with periodic cumulative commit.
//!
//! The work-group consumer ([`Client::fetch`] + per-lease [`Client::ack`], see the
//! `consume_ack_group` example) leases each record and settles it individually — the model for a
//! COMPETING pool where any worker may take any record. The Tier-S STREAMING consumer is the other
//! model: a single ordered reader that pulls the log in WINDOWS by offset and commits its cursor
//! CUMULATIVELY (not per record), the shape a throughput drain or a replay wants.
//!
//! [`Client::streaming_consumer`] joins a group of a stream. [`StreamingConsumer::next_batch`]
//! fetches the next window, advances the cursor, PREFETCHES the window after it (bounded read-ahead),
//! and commits the cumulative offset every few windows. The caller processes each window and calls
//! `next_batch` again, and does NOT ack records one by one.
//!
//! Delivery is at-least-once: everything in `[committed_offset(), next_offset())` redelivers on a
//! crash, so processing must be idempotent. [`StreamingConsumer::finish`] flushes a final commit. The
//! next consumer of the group goes on there, so a rerun of this example only reads the new messages.
//!
//! Run a broker, then the example:
//!
//! ```sh
//! ironbus serve --data-dir /tmp/ironbus-data
//! cargo run -p ironbus-client --example streaming_consumer
//! cargo run -p ironbus-client --example streaming_consumer -- 127.0.0.1:7777
//! ```

use ironbus_client::Client;
use ironbus_proto::message::PubBody;

/// The broker address: the first CLI argument, else `IRONBUS_ADDR`, else the loopback default.
fn broker_addr() -> String {
    std::env::args()
        .nth(1)
        .or_else(|| std::env::var("IRONBUS_ADDR").ok())
        .unwrap_or_else(|| "127.0.0.1:7777".to_string())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = broker_addr();

    // Seed a durable prefix for the streaming consumer to read (one connection could produce and
    // stream; two mirror a real topology).
    let mut producer = Client::connect(&addr)?;
    let seeded = 25u64;
    for i in 0..seeded {
        let payload = format!("event-{i}");
        producer.produce(&PubBody {
            flags: 0,
            timestamp_ms: now_ms(),
            key: b"",
            headers: b"",
            dedup: None,
            fire_and_forget: false,
            payload: payload.as_bytes(),
        })?;
    }
    println!("seeded {seeded} records");

    // Open the batched-default streaming consumer. The empty name is the default stream. What the group has
    // committed is durable broker-side state, keyed by its name. The window size, the commit cadence and the start
    // come from `StreamConsumerConfig::default()`; `streaming_consumer_with` takes other ones.
    let mut consumer = Client::connect(&addr)?;
    let mut stream = consumer.streaming_consumer("", "example-stream-reader")?;
    println!(
        "connected to {addr}, starting at offset {}",
        stream.next_offset()
    );

    let mut total = 0u64;
    // Pull windows until the stream drains to its durable head (an EMPTY window). Asking for the next one
    // says that the previous ones are processed, and `next_batch` periodically commits those; we never
    // ack individual records.
    loop {
        let batch = stream.next_batch()?;

        // A window can also carry a notice about messages that are gone: the broker has deleted them because of
        // its limits, or they are damaged on its disk. A real reader should at least log it. (With
        // `request_gap_marker` it arrives in `batch.gaps` instead.)
        for lost in &batch.truncations {
            println!(
                "{} messages before offset {} are lost",
                lost.skipped, lost.earliest_retained
            );
        }

        if batch.is_empty() {
            break;
        }
        for m in &batch.messages {
            total += 1;
            if total <= 3 || total % 10 == 0 {
                println!(
                    "processed #{total}: {:?}",
                    String::from_utf8_lossy(&m.payload)
                );
            }
        }
    }

    // Flush a final commit and report the durable cursor. The next run goes on from here.
    let committed = stream.finish()?;
    println!("done: streamed {total} records; durable cursor now at offset {committed}");
    Ok(())
}
