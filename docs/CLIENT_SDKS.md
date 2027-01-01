<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# Client SDKs — getting started

IronBus ships first-party clients that speak the wire protocol
([docs/TRANSPORT.md](TRANSPORT.md)) natively — no HTTP, no protobuf:

| Language | Crate / module | Model |
| --- | --- | --- |
| **Rust (blocking)** | [`ironbus-client`](../crates/ironbus-client/) | one TCP connection, request/response |
| **Rust (async)** | [`ironbus-client-async`](../crates/ironbus-client-async/) | the tokio twin — same surface, `.await`ed |
| **Go** | [`sdk/go`](../sdk/go/) (`github.com/ELares/IronBus/sdk/go`) | one connection, `context`-driven |

Every client shares the same connection contract: **request/response, FIFO, one
in-flight call per connection.** Scale out with more connections, not by sharing
one. A connection that errors mid-reply is terminally broken by design (retrying
would read the previous request's reply) — drop it and reconnect.

This guide walks the common tasks. Every snippet has a runnable counterpart under
[`crates/ironbus-client/examples/`](../crates/ironbus-client/examples/),
[`crates/ironbus-client-async/examples/`](../crates/ironbus-client-async/examples/),
and [`sdk/go/examples/`](../sdk/go/examples/) — see [Examples](#examples).

## Install

**Rust** (first-party workspace crates; add by git until a crates.io release):

```toml
[dependencies]
ironbus-client = { git = "https://github.com/ELares/IronBus" }
# or the async twin:
ironbus-client-async = { git = "https://github.com/ELares/IronBus" }
```

**Go**:

```sh
go get github.com/ELares/IronBus/sdk/go
```

You also need a broker. From this repo:

```sh
cargo run -p ironbus-cli --release -- serve --data-dir /tmp/ironbus-demo --addr 127.0.0.1:7777
```

## Connect

Capabilities (credit, gap markers, streaming tier, named streams, auth) are
negotiated once in the handshake; the client adopts what the server confirms.

```rust
// Rust (blocking) — defaults, or connect_with(&ClientConfig) to set capabilities.
use ironbus_client::Client;
let mut client = Client::connect("127.0.0.1:7777")?;
```

```rust
// Rust (async)
use ironbus_client_async::AsyncClient;
let mut client = AsyncClient::connect("127.0.0.1:7777").await?;
```

```go
// Go — Config always carries the address (and any capabilities/credential).
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
client, err := ironbus.Connect(ctx, ironbus.Config{Addr: "127.0.0.1:7777"})
if err != nil { /* ... */ }
defer client.Close()
```

## Produce

Every durable ack means the record is **fsync-durable** on the broker (subject to
the broker's `--durability-level`). Pick the shape by your latency/throughput need:

| Shape | Rust | Go | When |
| --- | --- | --- | --- |
| Awaited durable | `produce` | `Produce` | one record, simplest; ~one fsync per record |
| **Pipelined durable** | `pipelined_producer[_with_window]`, `produce_window` | `ProduceWindow` | high single-producer throughput: a window shares one group-commit fsync |
| Many messages in one call | `produce_stream` | | you have all of them at hand: the client takes the answers while it still sends |
| The same for any streams, levels and subjects | `publish_window` | `ProduceWindowTo` | many messages at once that belong to different streams, with a result for each |
| Fire-and-forget (QoS 0) | `produce_fire_and_forget` | `ProduceFireAndForget` | max speed, loss acceptable |
| Confirmed by a consumer | `produce_confirmed` | | you want to know that somebody has read it, see [below](#until-a-consumer-has-confirmed-it) |
| Idempotent (dedup) | `produce_dedup` | `ProduceDedup` | safe retries: a message with a number (`seq`) is stored once, also if the broker crashes in between ([one exception](CONTRACTS.md#producer-mark-on-disk-behind-the-headers-conditional): if the power fails while the disk writes, a few that had no confirmation yet can be there twice); a repeated `MsgID` returns the original offset, for two minutes and until the broker restarts |
| The same for a named stream, or by subject | `publish_to_dedup`, `publish_subject_dedup` | `ProduceToDedup`, `ProduceSubjectDedup` | only for messages with a number |

```rust
// Rust: awaited durable produce. The offset is durable on return.
use ironbus_client::proto::PubBody;
let offset = client.produce(&PubBody {
    flags: 0, timestamp_ms: 0, key: b"sensor-12", headers: b"",
    dedup: None, fire_and_forget: false, payload: br#"{"temp":21.4}"#,
})?;
```

```rust
// Rust: high-throughput single producer. The window is buffered and flushed as
// ONE group-committed batch, so a single connection sustains far more than the
// awaited path (which has one record in flight). Tune the window for your workload.
let mut producer = client.pipelined_producer_with_window(1024);
for i in 0..10_000u32 {
    let payload = format!("event-{i}");
    producer.produce(&PubBody {
        flags: 0, timestamp_ms: 0, key: b"", headers: b"",
        dedup: None, fire_and_forget: false, payload: payload.as_bytes(),
    })?;
}
let summary = producer.finish()?; // every acked record is durable
```

The async client has the same functions. `produce`, `flush` and `finish` of its producer are awaited. Its
`produce_stream` can also be used over TLS, which that of the blocking client cannot.

```go
// Go: awaited durable produce.
offset, err := client.Produce(ctx, &ironbus.Message{Key: []byte("sensor-12"), Payload: []byte(`{"temp":21.4}`)})
```

```go
// Go: pipelined windowed produce — N frames in one write, one group-commit fsync,
// N acks drained FIFO. The durable-throughput lever a single Go producer needs.
batch := []*ironbus.Message{{Payload: []byte("a")}, {Payload: []byte("b")}, {Payload: []byte("c")}}
acks, err := client.ProduceWindow(ctx, batch) // acks[i] is durable; acks[i].Offset is FIFO
```

One window can also have messages for different streams. Each has a result of its own, because the broker
can refuse one of them and store the others:

```rust
// Rust, in both clients
use ironbus_client::Destination;
let results = client.publish_window(&[
    (Destination::Stream("orders"), order),
    (Destination::Priority("jobs", 1), job),
    (Destination::Subject("audit.orders"), entry),
])?;
for result in results {
    match result {
        Ok(ack) => println!("stored at offset {}", ack.offset),
        Err(error) => eprintln!("not stored: {error}"),
    }
}
```

```go
// Go
results, err := client.ProduceWindowTo(ctx, []ironbus.Outgoing{
    {Stream: "orders", Message: order},
    {Stream: "jobs", Priority: 1, Message: job},
    {Subject: "audit.orders", Message: entry},
})
if err != nil { /* The connection is gone, or a message cannot be sent. */ }
for _, result := range results {
    if result.Err != nil { /* The broker has not stored this one. */ }
}
```

### Until a consumer has confirmed it

`produce_confirmed` first waits until the message is stored, and then until a consumer has confirmed it:

```rust
// Rust, in both clients
use ironbus_client::ConfirmOutcome;
let confirmation = client.produce_confirmed(&message, Duration::from_secs(30))?;
match confirmation.outcome {
    ConfirmOutcome::Consumed => println!("a consumer has confirmed it"),
    // It is stored, so a consumer can still get it.
    ConfirmOutcome::LocalTimeout | ConfirmOutcome::TimedOut => println!("nobody so far"),
    // It was rejected, it is too old, it was deleted, or something like that.
    other => println!("no consumer will confirm it: {other:?}"),
}
```

- This is only for the default stream of the broker, and what counts is what the consumers of its default
  group do, the one without a name. A tenant has a default stream of its own, so its message is refused.
- The broker remembers for 5 minutes who waits (`TimedOut`), but not after a restart.
- If you want an answer from the consumer, or use named streams, send a
  [request](#request-and-reply-rust).

### Later, or not for good

A message can have a **delay**: no consumer group gets it before that is over. It can also have a **TTL**:
no group gets it any more after that. This works with every function above, for every kind of stream.

```rust
// Rust: in ten minutes, but not after an hour.
use ironbus_client::DeliveryTimes;
let times = DeliveryTimes {
    delay: Some(Duration::from_secs(600)),
    ttl: Some(Duration::from_secs(3_600)),
};
client.publish_to("reminders", &PubBody {
    flags: 0, timestamp_ms: 0, key: b"", headers: &times.with_headers(b""),
    dedup: None, fire_and_forget: false, payload: b"the meeting begins",
})?;
```

```go
// Go
_, err = client.ProduceTo(ctx, "reminders", &ironbus.Message{
    Payload: []byte("the meeting begins"), Delay: 10 * time.Minute, TTL: time.Hour,
})
```

A message that a consumer has got says when its times are over: `due_at_ms` and `expires_at_ms` in Rust,
`DueAtMS` and `ExpiresAtMS` in Go. On the command line, it is `ironbus pub --delay-ms --ttl-ms`.

- A group gets the messages of a stream in their order. So those after a delayed one wait as long as it
  does, also for other groups. If some have to wait and others not, use a stream of their own for them.
- The delay begins when the broker stores the message, and the TTL with its timestamp. A broker refuses a
  delay above its `--max-delay-ms`, which is 3 days by default (`ERR_DELAY_TOO_LONG`).
- An expired message is gone for the group. The broker only keeps it as a dead letter if it has
  `--dead-letter-exchange` and `--dead-letter-expired`.
- Streaming consumers read the stream as it is, so they get such messages at once, and also when they
  have expired. A delay does not keep anything secret.

## Consume

Two consume models over the same log:

### Work-group (competing, at-least-once)

Subscribe to a named group; each record is **leased** to one consumer as an
`(offset, generation)` fencing token. Settle every lease exactly one way:

- **ack**: done; the group commits past it.
- **nack**: failed here, redeliver (optionally after a delay); after
  `max_deliver` attempts the record is dead-lettered (poison quarantine).
- **term**: intentional drop; commit past it without dead-lettering.

This is the same for every kind of stream. A consumer that needs more time for a record
says so with **progress**, up to a limit for each delivery.

An unsettled lease redelivers after the visibility timeout, so a crashed consumer
loses nothing. Until somebody else has got the record, a late `ack` still counts. `ack`
returning `false` means the lease was *fenced* (it already redelivered elsewhere), so
process idempotently.

```rust
// Rust
client.subscribe("workers")?;
let batch = client.fetch(64)?;
for m in &batch.messages {
    // ... process m.payload ...
    let committed = client.ack(m.offset, m.generation)?;
    if !committed { /* fenced: someone else owns it now */ }
}
for dl in &batch.dead_letters { eprintln!("poison at offset {}", dl.offset); }
```

```go
// Go
if err := client.Subscribe(ctx, "workers"); err != nil { /* ... */ }
res, err := client.Fetch(ctx, ironbus.FetchOptions{MaxRecords: 64, Expires: 2 * time.Second})
for _, m := range res.Messages {
    committed, err := client.Ack(ctx, m.Offset, m.Generation)
    _ = committed // false == fenced
    _ = err
}
```

`fetch` returns at once if there is no message, unless the broker is set up to wait
(`--consume-longpoll-ms`). So do not call it in a loop without a pause. Rather say how long the broker
may wait, with `fetch_batch(64, 0, Duration::from_secs(10), false)` in Rust or `Expires` in Go. The
answer comes as soon as there is a message. The broker waits for 30 seconds at most (or as long as its
setting says if that is more). The connection can do nothing else in this time, and a consumer that
still holds messages gets its answer early enough to confirm them.

The clients decompress what is stored compressed. A producer can also send messages that are
compressed already, and the broker does not check whether anybody can decompress them. The Rust
clients return one that they cannot decompress in `batch.unreadable`, with the reason and the
payload as it is stored. It is leased like the others. So drop it with **term**, or leave it:
then it comes again, and is dead-lettered after `max_deliver` attempts. For a Go client, the broker
decompresses the messages. It leaves out one for which it cannot do that, which is dead-lettered in
the end, too.

A program that only passes messages on to another broker can leave them as they are, with
`ClientConfig { decompresses: false, .. }` in Rust. A compressed message then has the bit
`RecordFlags::COMPRESSED` in its `flags`, and is published with the same payload and the same bit.
[`ironbus link`](LINKS.md) does this, and everything else that a good copy needs.

#### Groups that only live as long as their consumers

The broker keeps the position of a group for good, so that its consumers can go on after a
restart. That is wrong for a dashboard, or for anything else that makes a new group with a new
name at each start: the old ones stay, and hold back messages that could be deleted. An
**ephemeral** group goes with its last consumer, and the broker saves nothing about it. It starts
with the first message that the stream still has.

```rust
client.subscribe_ephemeral("orders", "dashboard-1")?; // Rust; "" is the default stream
```

```go
err := client.SubscribeEphemeral(ctx, "orders", "dashboard-1") // Go
```

#### Only the new messages

A new group starts with the first message that the stream still has. If the old messages are of no
use, a consumer can ask for the new ones only:

```rust
// Rust
let options = SubscribeOptions { only_new: true, ..SubscribeOptions::default() };
client.subscribe_with("orders", "alerts", &options)?;
```

```go
// Go
err := client.SubscribeWith(ctx, "orders", "alerts", ironbus.SubscribeOptions{OnlyNew: true})
```

This only makes a difference for a new group. One that is there goes on where it is, so a consumer
can ask for this each time it starts, and still gets what was published while it was away. An
ephemeral group is new each time. A streaming consumer has `StreamStart::OnlyNew` for this. A broker
of version 0.1.0 cannot do it, and the clients return an error instead of asking it.

In the synchronous Rust client, `subscribe_subject_with` takes these options for a subscription by
subject: `SubjectOptions` with `ephemeral`, `only_new`, and `filtered`.

### Streaming (Tier-S, ordered replay — Rust)

A single ordered reader that pulls the log in **windows** by offset and commits
its cursor **cumulatively** (not per record) — the shape a throughput drain or a
replay wants.

```rust
let mut stream = client.streaming_consumer("events", "replay")?; // "" is the default stream
loop {
    let batch = stream.next_batch()?;        // periodically commits the batches BEFORE this one
    if batch.is_empty() { break; }
    for m in &batch.messages { /* ... process ... */ }
}
let committed = stream.finish()?;            // commits the last batch too
```

Asking for the next batch says that the previous ones are processed, so the batch in
hand is not committed yet and a crash does not skip it. If processing a batch fails, drop
the consumer instead of calling `finish`.

An empty batch means that this is the end of the stream. A program that goes on with the
messages to come sets `wait`. Then the broker answers as soon as there is one, and the batch
is only empty if none has come for so long:

```rust
let config = StreamConsumerConfig { wait: Duration::from_secs(20), ..StreamConsumerConfig::default() };
let mut stream = client.streaming_consumer_with("events", "live", &config)?;
loop {
    for m in &stream.next_batch()?.messages { /* ... process ... */ }
}
```

Before it waits, the consumer commits everything that is processed. The broker waits for 30
seconds at most (or as long as `--consume-longpoll-ms` says if that is more), and the
connection can do nothing else in this time. A broker of version 0.1.0 cannot wait, and the
clients return an error instead of asking it.

A consumer goes on where its group has got to with its commits, and a new group starts with
the first message, or [with the new ones](#only-the-new-messages).
`StreamConsumerConfig::start` can also be an offset or a time. If the broker has deleted the
next messages, or they are damaged, the batch says which ones and goes on after them
(`gaps` or `truncations`). A refused commit is returned as an error once;
the next call goes on with the next batch. If the client cannot decompress a message,
`next_batch` returns those in front of it, and then `ClientError::Decompress`, until
`stream.seek(offset + 1)` goes on after it.

`stream.lag()` asks the broker how many messages come after the batch in hand.

Streams with partitions or priority levels cannot be read like this. With
`--storage-mode shared-wal`, only the default stream can.

The Go client has no streaming consumer yet.

## Transactions (2PC half-messages)

Solve the dual-write problem ("update my DB **and** publish, atomically").
`transact` durably buffers an invisible half message, runs your closure, then
**commits** it (visible, exactly once) on `Ok` or **rolls it back** (discarded) on
`Err`. No consumer ever sees a record whose local transaction did not commit.

```rust
use ironbus_client::TxnId;
let txn = TxnId::new(b"order-4711".to_vec());
let offset = client.transact(&txn, "", &message, || {
    charge_customer()?;   // your local transaction; Ok commits, Err rolls back
    Ok::<(), MyError>(())
})?;
```

If the broker cannot take the message, `transact` fails before it runs your closure. A delay of the
message begins with the commit, but its TTL begins before the closure. In the async client, the local
transaction is a future: `client.transact(&txn, "", &message, async { charge_customer().await }).await?`.

```go
offset, err := client.Transact(ctx, "order-4711", "", message, func() error {
    return chargeCustomer() // your local transaction: nil commits, an error rolls back
})
```

If the connection breaks after the local transaction, you get the error of the commit. Nobody may have
the message then. So commit again with a new connection and the same id (`commit`/`Commit`), or let the
broker ask. The message is stored only once, however often you commit it.

### If a producer is gone in between

A producer can crash after its local transaction, but before it has said how that ended. The broker then
asks a producer of the same group. So a producer says to which group it belongs before it begins
transactions, and answers from time to time:

```rust
client.register_transaction_listener(b"billing")?;
// Answers what the broker asks within the next second.
client.run_transaction_listener(|txn| match orders.state_of(txn) {
    State::Paid => TxnDecision::Commit,
    State::Failed => TxnDecision::Rollback,
    State::Unknown => TxnDecision::Unknown,   // the broker asks again later
}, Duration::from_secs(1))?;
```

```go
err := client.RegisterTransactionListener(ctx, "billing")
// Answers what the broker asks within the next second.
second, stop := context.WithTimeout(ctx, time.Second)
defer stop()
answered, err := client.RunTransactionListener(second, func(txn string) ironbus.TxnDecision {
    switch orders.StateOf(txn) {
    case Paid:
        return ironbus.TxnCommit
    case Failed:
        return ironbus.TxnRollback
    default:
        return ironbus.TxnUnknown // the broker asks again later
    }
})
```

Every producer of a group must be able to answer for the transactions of all others, for example because
they have the same database. In the async client, the function gets a `TxnId` and returns a future. What
nobody has ended after 15 minutes is rolled back
([RECOVERY.md section 9.4](RECOVERY.md#94-transactions-that-nobody-ends-640)).

## Streams with partitions or priority levels

A stream with **partitions** has several logs. Each message goes to one of them: those with
the same key always to the same one, and those without a key to each in turn. The order of
the messages is kept within a partition. So several consumers can read a stream at the same
time, one partition each, and still get the messages of a key in their order. If a partition
has reached the limit of `--max-total-bytes`, messages without a key only go to the others.

```rust
// Rust
client.declare_partitioned_stream("orders", 8)?;    // once, or `ironbus stream create orders --partitions 8`
client.publish_to("orders", &message)?;             // the key picks the partition

let partitions = client.stream_info("orders")?.partitions;
client.subscribe_to_partition("orders", 3, "billing")?; // the first one is 0
let batch = client.fetch(64)?;
```

```go
// Go
_ = client.DeclarePartitionedStream(ctx, "orders", 8)
_, _ = client.ProduceTo(ctx, "orders", &ironbus.Message{Key: []byte("customer-12"), Payload: p})
info, _ := client.QueryStream(ctx, "orders") // info.Partitions
_ = client.SubscribeToPartition(ctx, "orders", 3, "billing")
res, _ := client.Fetch(ctx, ironbus.FetchOptions{MaxRecords: 64})
```

A group has a position in each partition. A client reads one partition at a time, so it
takes one client for each. The broker does not share the partitions out among the consumers
of a group: they have to agree on who reads which, for example by a number in their
configuration. Offsets count within a partition. How many partitions a stream has never changes.

A stream with **priority levels** (2 to 256) also has several logs, and a consumer gets the
messages of the highest level first. It subscribes to the stream as to any other.

```rust
client.declare_priority_stream("alarms", 3)?;              // Rust: the levels are 0, 1 and 2
client.publish_to_with_priority("alarms", 2, &message)?;   // 2 comes first
client.subscribe_to("alarms", "desk")?;
```

```go
_ = client.DeclarePriorityStream(ctx, "alarms", 3) // Go
_, _ = client.ProduceToWithPriority(ctx, "alarms", 2, &ironbus.Message{Payload: p})
_ = client.SubscribeTo(ctx, "alarms", "desk")
```

Neither kind can have ephemeral groups, groups with a filter, or streaming consumers. There is
none of them with `--storage-mode shared-wal`. Each partition and each level counts as one of the
`--max-streams`.

## Subjects (NATS-style routing — Rust & Go)

Bind a subject **pattern** (`*` = one token, `>` = trailing tokens) to a named
stream, then publish/subscribe by subject. Resolution is fail-closed: an unbound
subject is rejected, not silently dropped.

```rust
client.bind_subject("orders", "orders.*.created")?; // Rust: the stream, then the pattern
client.publish_subject("orders.eu.created", &message)?;
client.unbind_subject("orders", "orders.*.created")?; // takes the pattern back
```

```go
_ = client.BindSubject(ctx, "orders", "orders.*.created") // Go
_, _ = client.ProduceSubject(ctx, "orders.eu.created", &ironbus.Message{Payload: p})
_, _ = client.UnbindSubject(ctx, "orders", "orders.*.created")
```

Every message says with which subject it was published: `message.subject` in Rust, `Subject` in Go. So a
consumer that reads a whole stream can tell its messages apart. The subject is empty if the producer
has only named a stream, and with a broker of version 0.1.0, which does not say it
(`client.tells_subjects()`, `client.Info().Subjects`).

A producer can also name both the stream and the subject. Then the message goes to that stream, and the
subject does not have to be bound to it, or to any other one:

```rust
// Rust, in both clients
let to = Destination::Exact { stream: "orders", priority: 0, subject: "orders.eu.created", after: None };
client.publish(to, &message)?;
```

```go
results, err := client.ProduceWindowTo(ctx, []ironbus.Outgoing{ // Go
    {Stream: "orders", Subject: "orders.eu.created", Message: &ironbus.Message{Payload: p}},
})
```

- A consumer that wants some subjects only finds the message if the pattern is bound to that stream.
- The clients do not send such a message to a broker of version 0.1.0, which would lose the subject
  (`client.takes_stream_and_subject()`, `client.Info().StreamAndSubject`).
- In Go, a message with a subject and without a stream goes to where the subject leads to. So the default
  stream cannot be named together with a subject there.
- With `--storage-mode shared-wal`, only the default stream can have such messages.

## Request and reply (Rust)

A client can ask others, and wait for the answer. Both sides only talk to the broker, so they do not
have to know each other's address.

```rust
// Who answers. The responders with the same group share the requests.
responder.register_responder("prices.get", "pricing")?;
while let Some(request) = responder.next_request(Duration::from_secs(60))? {
    let price = look_up(&request.payload);
    responder.reply(&request, &price)?;
}
```

```rust
// Who asks.
let reply = client.request("prices.get", b"tea", Duration::from_secs(5))?;
```

The async client has the same functions. With `serve_requests`, a responder answers one request after
the other, and there it can call other async functions for that:

```rust
// Rust (async)
let look_up = |name: Vec<u8>| async move { prices_from_the_database(&name).await };
responder.serve_requests(usize::MAX, Duration::from_secs(60), look_up).await?;
```

- If nobody has ever registered for the subject, `request` fails at once with `NoResponders`. If there
  is no reply in time, it fails with `RequestTimeout`.
- The request expires when its sender gives up. So a responder that was away does not work on requests
  that nobody waits for any more.
- If a responder fails, another one of its group gets the request, and also if it takes longer than
  `--visibility-timeout-ms` (30 seconds by default) and does not call `progress`. So it can happen that
  two of them work on the same request. The sender gets the first reply.
- Every group gets all requests. `request_many` waits for several replies, for example one from each
  group.
- A connection that is subscribed to something cannot send requests, and a responder has one subject
  for each connection.
- Requests and replies are stored like other messages. The replies are in the stream `_INBOX`. A
  responder makes a stream for its subject, unless the subject is bound to one already. Both only get
  smaller if the broker deletes old messages, so set a limit such as `--max-age-ms`.
- Each request that waits for its reply is a consumer group of `_INBOX`. So there can be as many of them
  at a time as `--max-groups` says, which is 1,024 by default.
- On a broker with a login, both sides need the scopes `publish` and `subscribe`. A responder that has
  to make a stream for its subject also needs `admin`. An operator can do that beforehand while the broker
  is stopped, for example with `ironbus stream bind "prices.>" prices --data-dir <dir>`.
- Both sides must belong to the same tenant. With `--storage-mode shared-wal`, a broker has no subjects,
  so this does not work there.

## Authentication

An auth-enabled broker requires a credential in the handshake. Secrets are
**redacted** when the config/credential is logged.

```rust
// Rust
use ironbus_client::{AuthCredential, AuthMechanism, ClientConfig};
let cfg = ClientConfig {
    credential: Some(AuthCredential { mechanism: AuthMechanism::Bearer, material: token.into_bytes() }),
    ..ClientConfig::default()
};
let mut client = Client::connect_with("127.0.0.1:7777", &cfg)?;
```

```go
// Go
bearer, _ := ironbus.Bearer(token)                       // or ironbus.Password(user, pass)
client, err := ironbus.Connect(ctx, ironbus.Config{Addr: addr, Credential: bearer})
```

See [docs/AUTHENTICATION.md](AUTHENTICATION.md) for broker-side setup and scopes.

### TLS

A broker with `--tls-cert` and `--tls-key` only talks TLS 1.3. The Go client can do that as it
is, and the Rust clients with the Cargo feature `tls`. All of them check the broker's
certificate. Nothing is sent before that, not even the credential.

```rust
// Rust, with `features = ["tls"]`
use ironbus_client::TlsClientConfig;
let ca = std::fs::read("ca.pem")?; // or the broker's own certificate
let cfg = ClientConfig {
    tls: Some(TlsClientConfig::new(ca, "broker.example")), // the name in the certificate
    ..ClientConfig::default()
};
```

```go
// Go
roots := x509.NewCertPool()
roots.AppendCertsFromPEM(ca) // or the broker's own certificate
cfg := ironbus.Config{Addr: "broker.example:7777", TLS: &tls.Config{RootCAs: roots}}
```

If the broker wants a certificate from its clients, too (`--tls-client-ca`), add one: with
`TlsClientConfig::with_client_cert` in Rust, or as `Certificates` of the `tls.Config` in Go. A
client can also log in with it. Then its credential is `AuthMechanism::Mtls` without material in
Rust, or `ironbus.ClientCertificate()` in Go.

## Errors and clusters

If a client connects to a node of a cluster that does not lead, it goes on to the leader by itself.
If there is none at the moment, because the nodes are choosing a new one, it asks again, for as long
as it may take to connect or for 10 seconds. After that, the error is `NotLeader`. A client can know
several nodes, so that one of them can be down. Then it also asks again if a node ends the
connection, because nodes do that when they begin or stop to lead:

```rust
// Rust, in both clients. `resolve` is in ironbus-client, and blocks.
let nodes = ironbus_client::resolve("node-1:7777,node-2:7777,node-3:7777")?;
let mut client = Client::connect(&nodes[..])?;
```

```go
// Go
client, err := ironbus.Connect(ctx, ironbus.Config{Addr: "node-1:7777,node-2:7777,node-3:7777"})
```

With TLS, all nodes have to show a certificate for the name that the client expects.

If the leader is gone, or if another node leads now, the connection ends. The call that waits for an
answer then returns `Io` or `Closed` (in Go, any error that is not a `*ServerError`), and it is not
known whether the broker has done what it was asked for. Connect again, which finds the new leader,
and go on from the last answer that you have got:

```rust
// Rust
let offset = loop {
    match client.produce(&message) {
        Ok(offset) => break offset,
        // The message may be there twice then. With a number (`produce_dedup`), it is not.
        Err(ClientError::Io(_) | ClientError::Closed) => {
            client = Client::connect_with(&nodes[..], &config)?;
        }
        Err(refused) => return Err(refused.into()),
    }
};
```

The same holds for every other error in the middle of an answer: the connection cannot be used any
more, so build a **fresh** client.

Every client enforces this. Replies carry no request id, so after a request that did
not get its whole reply the next one could read the late reply as its own. A timeout
counts: a Rust read or write timeout, or the deadline of a Go context. So does a Rust
async call that is cancelled, its future dropped by `tokio::time::timeout` or
`select!`. The client then refuses every further call: Rust returns
`ClientError::Closed` (check with `client.is_closed()`), and Go returns the same error
again. In Go, cancelling a context does not end a call that is already waiting, so give
every context a deadline.

## Capability matrix

What each client supports today. Both Rust clients have everything, the Go client lacks a
few things.

| Capability | Rust (sync) | Rust (async) | Go |
| --- | :---: | :---: | :---: |
| Awaited durable produce | ✅ | ✅ | ✅ |
| Fire-and-forget (QoS 0) | ✅ | ✅ | ✅ |
| Produce that waits for a consumer | ✅ | ✅ | ⏳ |
| Idempotent produce (dedup) | ✅ | ✅ | ✅ |
| Pipelined / windowed produce | ✅ | ✅ | `ProduceWindow`, `ProduceWindowTo` |
| Work-group consume (ack/nack/term) | ✅ | ✅ | ✅ |
| Cumulative ack (broadcast) | ✅ | ✅ | ✅ |
| Ephemeral groups | ✅ | ✅ | ✅ |
| New groups that skip old messages | ✅ | ✅ | ✅ |
| Batched ack (`ack_many`) | ✅ | ✅ | ⏳ |
| Streaming consume (Tier-S) | ✅ | ✅ | ⏳ |
| Named streams | ✅ | ✅ | ✅ |
| Subjects (bind/pub/sub) | ✅ | ✅ | ✅ |
| Request and reply | ✅ | ✅ | ⏳ |
| Transactions (2PC) | ✅ | ✅ | ✅ |
| Auth (bearer / password) | ✅ | ✅ | ✅ |
| Finds the leader of a cluster when it connects | ✅ | ✅ | ✅ |
| TLS 1.3, also with client certificates | with the feature `tls` | with the feature `tls` | ✅ |

✅ supported · ⏳ not yet.

## Examples

Each runs against a live broker (`ironbus serve --data-dir /tmp/ironbus-demo`):

| Topic | Rust (blocking) | Rust (async) | Go |
| --- | --- | --- | --- |
| Produce (awaited / QoS0 / dedup / pipelined) | `produce` | `produce_async` | `produce`, `produce_window` |
| Work-group consume + ack | `consume_ack_group` | `consume_async` | `consume_ack_group` |
| Streaming consume (Tier-S) | `streaming_consumer` | `streaming_consumer_async` | — |
| Transactions (2PC) | `transactions` | | `transactions` |
| Named streams | `streams` | — | `streams` |
| Subjects + wildcards | `subjects_wildcard` | — | `subjects_wildcard` |
| Request and reply | | `request_reply_async` | |
| A producer in a cluster | `cluster` | | `cluster` |
| Authentication | `auth` | — | `auth` |

Run them with, e.g., `cargo run -p ironbus-client --example produce` or
`go run ./examples/produce` (from `sdk/go`).
