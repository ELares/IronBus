// SPDX-License-Identifier: MIT OR Apache-2.0
//! A producer that goes on when another broker of a CLUSTER takes over, and loses no message and stores none twice.
//!
//! It knows the addresses of all brokers, and the client finds the one that serves clients by itself. If the connection ends,
//! nobody knows whether the last message was stored. So the producer connects again and sends it once more, with the same
//! number, and the broker recognises it.
//!
//! This works with a single broker, too:
//!
//! ```sh
//! ironbus serve --data-dir /tmp/ironbus-data
//! cargo run -p ironbus-client --example cluster
//! ```
//!
//! With a cluster (docs/CLUSTER.md), stop the broker that serves clients in the meantime:
//!
//! ```sh
//! cargo run -p ironbus-client --example cluster -- 10.0.0.1:7777,10.0.0.2:7777,10.0.0.3:7777
//! ```

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ironbus_client::{resolve, Client, ClientError};
use ironbus_proto::message::{PubBody, PubDedup};

/// The addresses of the brokers: the first CLI argument, else `IRONBUS_ADDR`, else the loopback default.
fn broker_addrs() -> String {
    std::env::args()
        .nth(1)
        .or_else(|| std::env::var("IRONBUS_ADDR").ok())
        .unwrap_or_else(|| "127.0.0.1:7777".to_string())
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let brokers = resolve(&broker_addrs())?;
    let mut client = Client::connect(&brokers[..])?;

    // Each run counts from 0 again, in a higher epoch than the one before.
    let epoch = now_ms();
    for number in 0..20 {
        let payload = format!("order {number}");
        let message = PubBody {
            flags: 0,
            timestamp_ms: now_ms(),
            key: b"",
            headers: b"",
            dedup: Some(PubDedup {
                producer_id: b"cluster-example",
                epoch,
                msg_id: b"",
                seq: Some(number),
            }),
            fire_and_forget: false,
            payload: payload.as_bytes(),
        };
        let ack = loop {
            match client.produce_dedup(&message) {
                Ok(ack) => break ack,
                Err(ClientError::Io(_) | ClientError::Closed) => {
                    println!("the connection has ended, looking for the broker that goes on");
                    // If there is none yet, this asks all of them again, for up to 10 seconds.
                    client = Client::connect(&brokers[..])?;
                }
                Err(refused) => return Err(refused.into()),
            }
        };
        let before = if ack.duplicate { "already " } else { "" };
        println!("{payload} is {before}stored at offset {}", ack.offset);
        std::thread::sleep(Duration::from_millis(500));
    }
    Ok(())
}
