# IronBus Go SDK

The official Go client for [IronBus](../../README.md) (issue #1021): a minimal,
wire-exact client over the frozen versioned protocol.

```go
import ironbus "github.com/ELares/IronBus/sdk/go"

client, err := ironbus.Connect(ctx, ironbus.Config{Addr: "127.0.0.1:7777"})
offset, err := client.Produce(ctx, &ironbus.Message{Payload: []byte("hello")})

err = client.Subscribe(ctx, "workers")
res, err := client.Fetch(ctx, ironbus.FetchOptions{MaxRecords: 64})
for _, m := range res.Messages {
    _, _ = client.Ack(ctx, m.Offset, m.Generation)
}
```

## Scope (MVP)

- Connect/Info handshake with capability negotiation (credit / credit-bytes /
  gap-marker / default ack level), Bearer + Password auth with redacting
  `String()`/`GoString()` on the credential.
- TLS 1.3 with `Config.TLS`, which always checks the broker's certificate. A
  client can show one of its own, and log in with it (`ClientCertificate`).
- Produce: awaited (level 1), fire-and-forget (level 0), level-2 wire bits,
  opt-in dedup (duplicate returns the original offset), and pipelined
  `ProduceWindow` (one coalesced write of N `Pub` frames + FIFO ack drain, so a
  single connection shares one group-commit `fdatasync` across the window: the
  durable-throughput lever the awaited path can't reach). `ProduceWindowTo` does
  that for messages to any streams, priority levels and subjects, with a result
  for each.
- Tier-W consume: `Subscribe` + batch `Fetch` (tag 23),
  `Ack`/`Nack`/`Term`/`Progress` with offset+generation fencing,
  `CumulativeAck` for broadcast groups, DeadLetter / Truncated / GapMarker
  advisory decode, transparent broker-side lz4 BLOCK decompression (per-record
  8 MiB cap before allocation plus an aggregate fetch-window ceiling).
- Named streams: `DeclareStream` / `QueryStream` / `ProduceTo` /
  `SubscribeTo`, with partitions (`DeclarePartitionedStream`,
  `SubscribeToPartition`) or priority levels (`DeclarePriorityStream`,
  `ProduceToWithPriority`); subjects incl. `*`/`>` wildcard BIND patterns:
  `BindSubject` / `ProduceSubject` / `SubscribeSubject`, and `UnbindSubject`
  takes a pattern back. `Delivery.Subject` is the subject of a message, and
  `ProduceWindowTo` can also store one with a subject in a stream by its name.
  `ProduceToDedup` and
  `ProduceSubjectDedup` do the same for messages with a number, which the
  broker stores only once. Reading from a named stream needs a broker that is
  newer than 0.1.0, which answers a `Fetch` from the default stream.
- Ephemeral groups (`SubscribeEphemeral`), which go with their last consumer,
  and new groups that skip the old messages (`SubscribeWith` with `OnlyNew`).
- Transactions: `Transact` publishes a message if, and only if, a function of
  yours succeeds. `Prepare`, `Commit` and `Rollback` are its single steps. If a
  producer crashes in between, `RunTransactionListener` tells the broker what
  became of the transaction.
- `Connect` finds the node of a cluster that leads. `Config.Addr` can have the
  addresses of several nodes, with commas between them, so that one of them can
  be down. If there is no leader for a while, the error is a `NotLeaderError`.

Deliberately OFF (capabilities not advertised, so the broker never sends the
frames): Tier-S streaming (`StreamFetch`/`StreamCommit`), raw-framed
`DeliverBatch` (tag 26), the zstd codec.

## Concurrency model

A `Client` owns ONE TCP connection driven request-response FIFO, mirroring the
reference clients: it is NOT goroutine-safe. Use one `Client` per goroutine.
Context deadlines map onto the socket's read/write deadlines (cleared after
each call); the read path is cancellation-safe (scratch-then-extend), so a
deadline mid-frame never desyncs the framing. A deadline that passes while a
reply is pending is TERMINAL for the connection, matching the Rust reference
client: the FIFO is still owed that reply, so a timed-out `Client` must be
discarded and a new one dialed. Cancelling a context does not wake a call that
is already waiting for the broker, so give every context a deadline.

## Wire conformance

`internal/wire/testdata/golden_vectors.json` is the language-neutral
golden-frame corpus exported by the NORMATIVE Rust encoders. `go test ./...`
decodes every vector and re-encodes it byte-identically. A test in Rust fails if
the file is not what these encoders write today. After a deliberate change of
the protocol, write it anew:

```sh
IRONBUS_WRITE_GO_VECTORS=1 cargo test -p ironbus-proto --test go_vectors
```

## Live integration tests

They start a broker and use it. CI runs them for every change, with the broker
of the same commit. Locally:

```sh
cargo build --release
cd sdk/go && IRONBUS_LIVE=1 go test ./...
```

`IRONBUS_BIN` overrides the broker binary path. The test of TLS needs a broker
that is built with `--features tls`, and is skipped without it.

## Examples

Each example runs against a live broker
(`ironbus serve --data-dir /tmp/ironbus-demo`):

- `examples/produce`: awaited, fire-and-forget, and dedup produces.
- `examples/produce_window`: pipelined windowed produce (one group-commit fsync
  per window) with a measured throughput print.
- `examples/consume_ack_group`: the work-group fetch/ack loop.
- `examples/streams`: named-stream declare / query / produce / consume.
- `examples/subjects_wildcard`: wildcard subject binding + subject pub/sub.
- `examples/transactions`: messages that consumers only get if the work that
  belongs to them is done.
- `examples/cluster`: a producer that goes on when another broker of a cluster
  takes over, and loses no message and stores none twice.
- `examples/auth`: connecting with a bearer or username+password credential
  (secret redacted when logged; safe to run against a no-auth broker, which
  ignores it).

The only dependency is `github.com/pierrec/lz4/v4` (the broker compresses
stored payloads transparently, so the SDK must decode lz4 blocks).
