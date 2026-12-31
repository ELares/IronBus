// SPDX-License-Identifier: MIT OR Apache-2.0
//! REQUEST AND REPLY: two responders share the work, and a client asks them.
//!
//! All of them only talk to the broker. The responders register for a subject in the same group, so each request is answered by one
//! of them. If one fails, the other one gets its request.
//!
//! Run a broker, then the example:
//!
//! ```sh
//! ironbus serve --data-dir /tmp/ironbus-data
//! cargo run -p ironbus-client-async --example request_reply_async
//! cargo run -p ironbus-client-async --example request_reply_async -- 127.0.0.1:7777
//! ```

use ironbus_client_async::AsyncClient;
use std::time::Duration;

const SUBJECT: &str = "text.upper";

/// The broker address: the first CLI argument, else `IRONBUS_ADDR`, else the loopback default.
fn broker_addr() -> String {
    std::env::args()
        .nth(1)
        .or_else(|| std::env::var("IRONBUS_ADDR").ok())
        .unwrap_or_else(|| "127.0.0.1:7777".to_string())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = broker_addr();
    let mut responders = Vec::new();
    for _ in 0..2 {
        // Whoever asks before the first responder has registered gets the error `NoResponders`.
        let mut responder = AsyncClient::connect(&addr).await?;
        responder.register_responder(SUBJECT, "workers").await?;
        responders.push(tokio::spawn(async move {
            let answer = |payload: Vec<u8>| async move {
                // Here it could ask a database, for example.
                tokio::time::sleep(Duration::from_millis(10)).await;
                payload.to_ascii_uppercase()
            };
            // It ends when nobody has asked for a second.
            let idle = Duration::from_secs(1);
            responder.serve_requests(usize::MAX, idle, answer).await
        }));
    }

    let mut client = AsyncClient::connect(&addr).await?;
    for text in ["one", "two", "three", "four"] {
        let patience = Duration::from_secs(5);
        let reply = client.request(SUBJECT, text.as_bytes(), patience).await?;
        println!("{text} -> {}", String::from_utf8_lossy(&reply.payload));
    }
    for (number, responder) in responders.into_iter().enumerate() {
        println!("responder {number} has answered {}", responder.await??);
    }
    Ok(())
}
