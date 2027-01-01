<p align="center">
  <img src="docs/assets/ironbus-logo.png" alt="IronBus logo" width="360">
</p>

# IronBus

**A durable, crash-safe message broker for the edge, in one static Rust binary.**

> Status: in active development. What this page describes is built, and tested with every change: single brokers and clusters, named streams with subjects, wildcards, partitions and priority levels, delayed messages, numbered producers and transactions, three ways to log in, and the tools to watch, check and repair a broker. [What is missing](#what-is-not-shipped-the-roadmap-and-the-non-goals) has a list of its own, with the issue for each item. Changes land as small, reviewed, CI-gated pull requests. The design starts at the [vision EPIC (#1)](https://github.com/ELares/IronBus/issues/1).
>
> **Where this is going:** IronBus is to have more features than NATS and to be clearly better on every front, **as a single broker and as a cluster**. **[docs/MISSION.md](docs/MISSION.md)** says for each capability whether it is measured, built, or still a target.

IronBus is a message broker that lives on the device, survives power loss and corrupt files on its own, and fans out to many consumers. Each of its streams is a durable, ordered log of its own, and one of them is there from the start (think of a single AWS SQS queue). It ships as a single static binary you can drop onto a Raspberry Pi. It takes the best small, composable ideas from MQTT, NATS, Kafka, Pulsar, Redpanda, RocksDB, Redis Streams, and SQS, and leaves behind the operational weight and the silent durability footguns that do not survive a battery-less edge node. A single broker, named streams, and clusters all run today, and [docs/MISSION.md](docs/MISSION.md) has the status of each capability. A KV store and an object store are non-goals: IronBus stays a pure message bus.

---

## Why IronBus exists

Every existing broker is wrong for a resilient durable-log edge workload in a different way, and each wrongness maps to one of our tenets:

- **Kafka** defaults to NOT calling `fsync` per write and leans on replication for durability. On an edge box that loses power, the page-cache loss window is real, and replicas usually share the same power rail, so the independent-failure assumption is false. It also drags in a JVM.
- **NATS Core** is beautifully simple but has no persistence. JetStream adds durability but a heavier surface.
- **MQTT** is edge-friendly and simple, but it is a protocol, not a durable, replayable log.
- **SQS** is the delivery model we want (visibility-timeout leases, dead-letter queues, dedup), but it is a managed cloud service, the opposite of embeddable and edge-first.
- **RocksDB, Pulsar, Redpanda, Redis Streams** each solved one piece beautifully (a checksummed log, segment-centric storage, a single self-contained binary, lease-based consumer groups), but none is the whole thing.

None of them is a single static cross-platform binary that self-heals against corrupt files with bounded, reported loss. IronBus exists to be exactly that intersection.

---

## The five tenets

We rank the tenets, and when two conflict we resolve in this order: **Resilient > Simple > Edge First > HyperScale > Cross Platform.**

| Tenet | What it means in practice |
| --- | --- |
| **Simple** | One binary, defaults that are safe without any config file, a tiny length-framed binary wire protocol whose stored records you can decode with the built-in `ironbus peek` and `ironbus dump` commands. Install to first message in under a minute (see the [Quick start](#quick-start-from-install-to-many-producers-and-consumers)). No ZooKeeper, no JVM, no external dependencies. |
| **Resilient** | Every acknowledged durable write survives power loss, and what a crash left unfinished is cut off at the next start. Damaged messages are skipped and reported, and how much may be lost is bounded. If older messages are damaged, an operator has to accept their loss before the broker starts. In a named stream, that only makes this stream unavailable. |
| **HyperScale** | High per-core throughput on edge hardware (not horizontal scale-out): one thread appends all messages, from a bounded queue in front of it. Many messages share one `fdatasync`, and consumers get them as they are stored, without encoding them again. Measured head-to-head against Redpanda on real durable hardware in the [Benchmarks](#benchmarks) section, not asserted. |
| **Edge First** | RAM ceilings, flash-wear budgets, and brownout behavior are first-class configuration, not afterthoughts. Messages wait on the disk and not in memory. When there is no room left, the broker refuses new ones or deletes the oldest ones, as you like, and never blocks the producers. |
| **Cross Platform** | One static musl binary per architecture (aarch64, armv7, x86_64), kernel-only dependency, reproducible builds, embedded SBOM. |

---

## What IronBus is, and is not

**IronBus v1 IS:**

- A durable, append-only log for each stream, consumed by many consumers. Its messages have one total order. If a stream has partitions or priority levels, each of them has an order of its own.
- At-least-once delivery with SQS-style visibility-timeout leases, redelivery, a max-deliver limit, and a dead-letter queue.
- Local-first and embeddable, durable on one node by calling `fdatasync` before it acknowledges a write.
- Self-healing: it detects corruption, skips damaged messages, goes on with the next intact one, and reports exactly what was lost. Damage in older messages that it finds when it starts has to be accepted first (`serve --damaged-segments accept`). Until then, a named stream with such damage is unavailable, and all others are served.
- A single static binary that is both the broker and the CLI.

**Most of the v2 mission has shipped, too. [docs/MISSION.md](docs/MISSION.md) §2 has the status of every item.** The
mission is for IronBus to have more features than NATS and to be clearly better on every front, as a single broker
**and as a cluster**. A single broker needs no configuration, but it is not the limit:

- **Streams, subjects, wildcards, partitions and priority levels ship today.** Named streams, subject
  routing, and `*` / `>` wildcards work end to end (a message for a subject that belongs to no stream is
  refused), and a stream can have partitions or priority levels (#693, #553). A KV store and an object
  store are non-goals: IronBus stays a pure message bus.
- **Clusters ship today.** Three or five brokers have the same messages, and one of them serves the clients
  (`--cluster-id`, `--cluster-peer`). They agree on every change of the broker's files, so everything is copied:
  streams, groups, dead letters, transactions. A message is confirmed when it is on the disks of more than half of
  them. If the one that serves clients is gone, another one goes on, and the clients find it by themselves. A broker
  that has lost its disk gets everything from the others, and a cluster can begin with the backup of a single broker.
  Brokers can be added and removed while it runs. See [Clustering](#clustering).

**IronBus is explicitly NOT (these are durable non-goals):**

- Not exactly-once. At-least-once is the contract, with an optional fire-and-forget fast path. No exactly-once handshake. Effectively-once is available via the opt-in [idempotent producer](#idempotent-producer-effectively-once).
- Not a key/value store. A KV store (the NATS JetStream KV analog) is a different product category; IronBus stays a pure message bus.
- Not an object store. Chunked object storage is out of scope. (Tiered storage of cold log segments to an object-storage backend is core log infrastructure and stays on the roadmap, which is distinct from being an object store.)
- Not a Kafka wire-protocol clone, and not a Windows product in v1 (Windows fsync and path semantics differ enough to threaten the durability guarantee).

---

## Benchmarks

Performance ([#19](https://github.com/ELares/IronBus/issues/19)) is measured, not asserted, on the substrate that actually decides a durable broker: **real network-attached durable storage**, where a `fdatasync` ack means the bytes survived power loss. IronBus is benchmarked head-to-head against **Redpanda v26.1.12** on real AWS **t4g / EBS** hardware, cross-checked in a matched Linux VM — and against **NATS** (core and JetStream) on the same instance class ([below](#measured-against-nats)). Everything in the Redpanda studies is **3-run medians** with each broker pinned to a matched, labeled durability tier; full methodology, per-broker configs, and harnesses live under **[docs/benchmarks/](docs/benchmarks/)**.

**All of these measurements are from July 2026.** Much has changed since, for example how messages share a sync, and how
consumers read. The comparisons have not been repeated with the version of today.

### Matched-conditions: IronBus vs Redpanda, both inside one Linux VM

Redpanda is Linux-only, so to rank it fairly against IronBus this study puts **both brokers inside the same Linux VM** — same kernel, same ext4-on-virtio disk, same guest loopback, same real `fdatasync` (~200–300 µs) — the identical substrate for both. Full methodology, every cell, and the harness: **[docs/benchmarks/REDPANDA_MATCHED_2026_07.md](docs/benchmarks/REDPANDA_MATCHED_2026_07.md)**.

The single-connection matrix there has IronBus winning P3/1 KiB, both consume rows, and both durable-latency rows (L1 ~7×, real sub-millisecond fsync-ack vs Redpanda's tool-quantized 2 ms), tying P1, and trailing on **P2 group-commit produce** — the gap that motivated the **pipelined sync tier** ([#1040](https://github.com/ELares/IronBus/issues/1040): `fdatasync` decoupled from and overlapped with the append path, self-clocking group commit). That single-connection P2 gap is the IronBus **client**, not its broker: the session drains its parked-produce window each pass, so one connection cannot fill the pipeline — while Redpanda's Kafka client already pipelines 5-in-flight on one connection.

Given each broker the client concurrency that saturates it (IronBus `bench --producers N`; Redpanda N parallel perf clients), the durable-produce result inverts:

| P2 durable produce | IronBus peak | Redpanda peak | IronBus advantage |
| --- | ---: | ---: | :-- |
| 128 B | **1.68 M** (8 conns) | 1.51 M (4 clients) | **1.11×** |
| 1 KiB | **657 k** (8 conns) | 300 k (4 clients) | **2.19×** |

**Redpanda does not scale with more clients** (its single raft group is saturated by one 5-in-flight client — throughput peaks at 4 and drops at 8); **IronBus scales up and passes Redpanda's peak on both sizes** (1.44×/2.46× at matched 8 clients). The single-connection row remains the honest exception, addressed by the session-side per-connection reorder ring ([#1045](https://github.com/ELares/IronBus/issues/1045)) — reported here unhidden.

### Real hardware: AWS t4g / EBS — the authoritative durable numbers

The VM's virtio `fdatasync` is real but cheap (~200–300 µs); the toughest test of a group-commit engine is a barrier expensive enough that the only way to sustain throughput is to coalesce and overlap many records per sync. So the matched study was **re-run on a single AWS t4g.large** Graviton node with both brokers writing an **EBS gp3** volume (real `fdatasync` ~2.8 ms, ~10× the VM's virtio flush). The result **reproduces and sharpens** the VM verdict: on the expensive real sync, Redpanda peaks at *one* client and falls monotonically, while IronBus climbs to **256 k @128 B / 62 k @1 KiB** — beating Redpanda's peak **1.21× / 1.67×** (2.25× / 2.46× at matched 8 clients). The pricier the durability barrier, the wider IronBus's group-commit margin. See §7 of the study doc.

A subsequent configurable **io-mode** ([#1054](https://github.com/ELares/IronBus/issues/1054); `serve --io-mode auto`, which auto-detects EBS as network-durable) closes the *single-connection* rows too. On EBS the residual `fdatasync` cost is pure extent-metadata journaling, so an `O_DIRECT` write plus a now-free barrier (~1 µs, the full fsync guarantee kept) turns single-connection sync-per-message from a loss into a **1.7–2.5× win**, single-connection group-commit at 1 KiB into a **3.7× win** (128 B lands at par), and drops durable-ack **median** latency to ~1 ms so IronBus now leads L1 at the median as well as the ~100× tail. `buffered` stays the default; `auto`/`direct` are the network-durable opt-in.

The single-connection medians on that substrate, with `--io-mode auto` (3-run medians, same box class and Redpanda build, `write_caching=false`):

| Row (durability label) | Size | IronBus (`--io-mode auto`) | Redpanda | Result |
| --- | --- | ---: | ---: | :-- |
| **P1** sync-per-message (fsync before **every** ack) | 128 B | **898** | 520 | IronBus **1.7×** |
| | 1 KiB | **897** | 364 | IronBus **2.5×** |
| **P2** single-conn group-commit (`pubwindow=4096`) | 128 B | 130,035 | 140,805 | par (0.92×) |
| | 1 KiB | **125,163** | 33,763 | IronBus **3.7×** |
| **L1** durable ack, p50 / p99 µs (lower is better) | 128 B | **1,039 / 3,155** | 2,000 / 317,000 | IronBus **1.9× / ~100×** |
| | 1 KiB | **1,045 / 3,172** | 2,000 / 301,000 | IronBus **1.9× / ~95×** |

On this real durable substrate IronBus **wins or ties every row**; the single non-win is P2/128 B single-connection, at par (within the study's ~8 % cell spread). Redpanda's L1 p50 is throttled-tool-quantized to whole milliseconds, but its ~300 ms p99 tail is real. Full medians and the harness are in **[§7 of the study doc](docs/benchmarks/REDPANDA_MATCHED_2026_07.md)**.

### Measured against NATS

The NATS head-to-head ([#606](https://github.com/ELares/IronBus/issues/606), [#1100](https://github.com/ELares/IronBus/issues/1100)) ran both brokers on one **AWS t4g.large** (2 vCPU Graviton2), single-host loopback, 256 B payloads — `ironbus` 2607.109.15 / 2607.110.11 vs `nats-server` 2.14.3. The headlines, wins and losses both:

- **Filtered consumers: ~1x penalty vs JetStream's measured ~7x.** A subject-filtered IronBus consumer drains at ~1x its unfiltered rate (coalesced gap markers, exact gap accounting on every run), where JetStream's filtered consumer measured 13.5–14.8k msg/s against 105k unfiltered — a ~7x re-scan penalty. On a sparse 1-in-100 subject, the IronBus filtered consumer traverses the same window ~21x sooner; durable/fsynced filtered stays at ~1.3x per-delivered cost.
- **Flat subject routing.** Going from 1 to 10,000 subjects costs IronBus **-10.9%** publish throughput; NATS core measured ~35% degradation on the same climb.
- **Consume: acked beats their unacked.** IronBus streaming consume at **716–735k msg/s, acked over a replayable log**, vs NATS core's **unacked** delivery at 667–681k. Durable consume: **333k msg/s = 3.4x JetStream** (file storage, explicit acks). Push delivery (`serve --consume-longpoll-ms`) is **2.1x better at p50** than pull-poll (175–198 µs vs 372–383 µs round-trip at 2,000 msg/s).
- **Where NATS wins, stated plainly:** NATS core's fire-and-forget (unacked) ingest is ~6.7x higher than IronBus's acked ingest, and JetStream's async ingest is ~1.7x higher — though JetStream's publish ack is not fsynced and IronBus's is, a strictly stronger guarantee. Different guarantees; the loss rows are reported, not hidden.

Single-host loopback on a burstable instance: p50/p99-grade numbers, directional at the tails. **[docs/BENCHMARKS.md](docs/BENCHMARKS.md)** has every table, every caveat, and the reproduction commands (`ironbus bench --subjects/--filter`, `nats bench` on the other side).

### Performance targets

The measured table above does not retire the SLO discipline: the provisional marquee **target** (a floor, not a measurement) remains 256-byte messages, a single consumer, durable group-commit `fdatasync`, sustaining at least 60,000 messages per second with p99 latency under 6 ms **on a Raspberry Pi 4**. Every published SLO is a measured floor (the on-device p99 minus a 20 percent margin), recorded with an HdrHistogram against a single monotonic clock, and gated against regression on a rolling baseline. See [docs/SLO.md](docs/SLO.md) and [docs/PERF_LEDGER.md](docs/PERF_LEDGER.md) for the on-device (t4g / edge) measured history, including the ~80x-NATS durable-produce and ~6–8x consume results from the on-device history.

---

## Quick start: from install to many producers and consumers

IronBus is one static binary that is **both the broker and the CLI**. Below is the whole loop: install it, start the broker on your edge device, then point producers and consumers at it. The local examples use the default address `127.0.0.1:7777`, so you can drop `--addr` when everything runs on the same box.

> Security heads-up: the released binaries do not encrypt connections. TLS 1.3 needs a build with the `tls` feature (`cargo build --release -p ironbus-cli --features tls`). So keep the broker on its loopback address, which is the default, or behind a firewall or an SSH / WireGuard tunnel. On any other address, clients need a login (a bearer token, a password or a certificate), and the broker does not start without one. Do not expose an unencrypted port to the open internet.

### 1. Install

**The seamless path (recommended).** One line auto-detects your CPU arch, downloads the matching static `musl` binary from the latest release, and verifies its checksum before installing (fail-closed, no skip-verify override):

```sh
curl -fsSL https://raw.githubusercontent.com/ELares/IronBus/main/scripts/install.sh | sh
```

Prefer to grab the binary yourself? Download the static `musl` binary for your CPU from the [latest release](https://github.com/ELares/IronBus/releases/latest), `chmod +x`, and run it (no runtime dependencies, not even a libc to install):

| Edge CPU | Asset |
| --- | --- |
| arm64 / Raspberry Pi 4 / 5 (64-bit) | `ironbus-linux-arm64` |
| armv7 / Raspberry Pi (32-bit) | `ironbus-linux-armv7` |
| x86_64 / amd64 | `ironbus-linux-amd64` |

**Debian, Ubuntu or Raspberry Pi OS?** The package `ironbus-linux-<arch>.deb` in the same place also brings a [systemd unit](docs/DISTRIBUTION.md#2-the-debian-deb-package). It takes the old version back if a new one does not start.

Every push to main publishes a fresh `YYMM.1DD.1{Build}` build (calendar-versioned, the three static binaries and their Debian packages plus a consolidated `SHA256SUMS` and a Sigstore provenance attestation), so `releases/latest` and the installer always resolve to the newest build. See [docs/DISTRIBUTION.md](docs/DISTRIBUTION.md) for every channel.

**Prefer a container?** Every build also publishes a multi-arch (amd64 / arm64 / armv7) distroless image to `ghcr.io/elares/ironbus`. A broker in a container wants a login, because other containers can reach it, too. So create a user first, and then start it (here for programs on the same computer only):

```sh
printf %s 'choose a password' | docker run --rm -i -v ironbus-config:/etc/ironbus \
  ghcr.io/elares/ironbus passwd --auth-config /etc/ironbus/users.toml --user app --scopes publish,subscribe

docker run -d --name ironbus -p 127.0.0.1:7777:7777 \
  -v ironbus-data:/var/lib/ironbus -v ironbus-config:/etc/ironbus \
  ghcr.io/elares/ironbus serve --auth-config /etc/ironbus/users.toml --insecure-plaintext-wire

printf %s 'choose a password' | docker run --rm -i --network container:ironbus \
  ghcr.io/elares/ironbus pub --user app --password-file - 'hello'
```

[docs/DISTRIBUTION.md](docs/DISTRIBUTION.md#starting-it) explains these commands.

**Build from source** (the developer / alternative path, on any host with a Rust toolchain):

```sh
git clone https://github.com/ELares/IronBus.git
cd IronBus
cargo build --release
# the single binary is now at target/release/ironbus
```

For an **edge device** without network access to the release, cross-compile the one static `musl` binary and copy it over:

```sh
rustup target add aarch64-unknown-linux-musl   # or armv7-unknown-linux-musleabihf, x86_64-unknown-linux-musl
cargo build --release --target aarch64-unknown-linux-musl
scp target/aarch64-unknown-linux-musl/release/ironbus pi@edge-device:/usr/local/bin/ironbus
```

### The fastest local loop: `ironbus dev`

Just want to see a message move? After installing, **one command** stands up a throwaway local broker — friendly loopback ports, a pre-declared `demo` stream with a couple of `demo.*` subjects, and a copy-paste produce/consume snippet — all backed by an **ephemeral temp data dir that is removed on exit** (a clean stop *and* `Ctrl-C` / `SIGTERM`). Nothing to configure, nothing to clean up:

```sh
ironbus dev
```

It prints exactly what to paste into another terminal, pointed at the address it bound, for example:

```sh
# print the messages of the `demo` stream, and wait for more (Ctrl-C ends it):
ironbus sub --addr 127.0.0.1:7777 --stream demo --follow

# publish a message, and see the command above print it:
ironbus pub --addr 127.0.0.1:7777 --subject demo.events.hello 'hello from ironbus dev'
```

Want instant activity in `ironbus top` and `/admin`? Seed some synthetic messages into the demo stream on startup:

```sh
ironbus dev --seed 1000
```

`dev` is **pure sugar** over the normal `serve` / `top` / `/admin` surfaces — the same single binary, no extra process, no Docker, no config file, no embedded console. If `127.0.0.1:7777` / `:7778` are already in use it picks free ports and tells you. It is for local exploration only; for a real node use `serve` below. (Unix only, like the broker itself.)

### 2. Start the broker on the edge

The only required flag is `--data-dir` (the durable log, the consumer cursors, and the dead-letter sink all live there). Use the `edge-tiny` profile for a small-RAM, flash-gentle node:

```sh
ironbus serve --data-dir /var/lib/ironbus --profile edge-tiny
```

- `--profile edge-tiny` selects the small-RAM preset (8 MiB segments, tiny credits, 32 connections) plus a **64 MiB RAM ceiling that refuses to boot if the configured caps cannot fit**, so the broker can never surprise you by growing past its budget. `balanced` (the default) and `throughput` are the other two presets; any env var or flag still overrides an individual knob, and `--config <file>` slots a strictly-validated TOML file into the precedence chain (see the [config feature](#config-file-profiles-and-hot-reload) and [docs/CONFIG.md](docs/CONFIG.md)).
- By default the broker binds **loopback only** (`127.0.0.1:7777`) and acknowledges a write **only after `fdatasync`**, so a power cut loses zero acknowledged messages. To let producers and consumers on **other machines** reach it, create a user and bind the device's address (mind the security note above):

  ```sh
  ironbus passwd --auth-config /etc/ironbus/users.toml --user app --scopes publish,subscribe
  ironbus serve --data-dir /var/lib/ironbus --profile edge-tiny --addr 0.0.0.0:7777 \
    --auth-config /etc/ironbus/users.toml --insecure-plaintext-wire
  ironbus pub --addr <device>:7777 --user app --password-file <file> 'hello'   # on another machine
  ```

- Optional health and metrics: add `--health-addr 127.0.0.1:9090` to expose `GET /healthz`, `/readyz`, and `/metrics`.
- `Ctrl-C` (or `SIGINT` / `SIGTERM`) stops gracefully: it flushes every consumer cursor and exits cleanly, and a restart resumes from the durable log. `SIGHUP` (or `systemctl reload`) re-reads `--config` and applies the live-reloadable subset (the consumer-safe retention bounds, the disk-full policy and the log level) without stopping the broker (#380); a change to a restart-required key is reported but needs a restart. Mind that the unit ships `Restart=on-failure`: a clean stop (`SIGTERM`) stays down until you `systemctl start ironbus` again. For an always-on node, run it under systemd (the `.deb` ships a ready unit, so `sudo systemctl enable --now ironbus` is all you need once it is installed).

### 3. Producers: one, or many

Each stream is **one durable, totally ordered log** (a single-stream broker is the default). Any number of producers append to it; the order is the order the broker fsynced them.

```sh
# Publish one message. It prints the durable offset once the record is fsynced
# (a printed offset means the message is on disk).
ironbus pub 'hello edge'

# Attach a key (keys drive key-shared ordering on the consumer side).
ironbus pub --key sensor-12 '{"temp":21.4}'

# Take the payload from a pipeline (stdin) instead of an argument.
read_sensor | ironbus pub --key sensor-12

# Publish to a named stream. The broker creates it if it is not there.
ironbus pub --stream orders 'hello orders'
```

**Many producers** is just running `ironbus pub` from as many processes or hosts as you like; each opens its own connection and the broker serializes them all into the single ordered log. A quick local burst:

```sh
for i in $(seq 1 1000); do ironbus pub "event-$i"; done
```

(For a long-lived, high-rate producer, link the [`ironbus-client` Rust crate](#client-sdks) or the [Go SDK](#go) instead of forking a process per message.)

### 4. Consumers: one, or many

A consumer joins a named **work-group**, fetches messages, and disposes of each: `--ack` (commit, never redelivered), `--nack` (redeliver later), or `--term` (drop). Delivery is at-least-once, so an un-acked message redelivers after its visibility timeout.

```sh
# Read up to 10 from the "orders" group and commit them.
ironbus sub --group orders --max 10 --ack
```

Each message prints as `#<offset> gen=<token> key=<key> payload=<payload>` (with ` subject=<subject>` after the key, if it has one), followed by `fetched <n> message(s)`. Omit the disposition to **peek** (print without committing; the messages redeliver after the timeout):

```sh
ironbus sub --group orders --max 5
```

Without a group, `sub` only looks at a named stream: it starts with the first message each time, and leaves nothing behind. With `--follow`, it goes on and prints new messages as they come:

```sh
ironbus sub --stream orders --follow
```

**Many consumers** is where the work-group model matters — see [Work-groups](#work-groups-competing--key-shared--broadcast) in the feature tour for the three patterns (competing, key-shared, broadcast).

### 5. Inspect the data directly (no running broker)

Because the durable log is just files, you can decode it with the broker stopped:

```sh
ironbus peek  --data-dir /var/lib/ironbus   # a bounded window of durable records
ironbus dump  --data-dir /var/lib/ironbus   # every durable record
ironbus scrub --data-dir /var/lib/ironbus   # read-only integrity scan that reports any corruption
```

For every flag, default, and exit code, see the [CLI reference (docs/CLI.md)](docs/CLI.md); for a longer narrative walkthrough see [docs/USAGE.md](docs/USAGE.md).

---

## Feature tour

Everything below is **shipped and wired** — every command in this tour was verified against the current binary. Each subsection names its scope edge where one exists. (What is *not* built is consolidated in [What is NOT shipped](#what-is-not-shipped-the-roadmap-and-the-non-goals).)

### The durable ordered log

One crash-safe append-only log per instance — `fdatasync` before ack, so a printed offset means the record is on disk — consumed by many consumers at-least-once.

```sh
ironbus serve --data-dir /var/lib/ironbus
ironbus pub 'hello edge'
ironbus sub --group orders --max 10 --ack
```

### Durability levels

The operator picks the ack/durability tradeoff per broker. `sync` (fsync-before-ack, zero acked loss) is the default; the relaxed levels (`interval`, `async`, `none`) are strictly opt-in and gated behind an explicit `--async-loss-ack` consent flag so a config typo can never silently weaken the contract. See [docs/DURABILITY.md](docs/DURABILITY.md).

```sh
ironbus serve --data-dir /var/lib/ironbus --durability-level sync
```

### Multi-stream, subjects, and wildcards

N named independent logs plus subject routing with `*` / `>` wildcards, wired end-to-end (engine → wire frames → CLI). A message for a subject that belongs to no stream is refused, never dropped silently. Broadcast groups only work on the default stream ([#681](https://github.com/ELares/IronBus/issues/681)).

```sh
ironbus stream create events --data-dir /var/lib/ironbus
ironbus stream bind 'sensors.>' events --data-dir /var/lib/ironbus
ironbus stream ls --data-dir /var/lib/ironbus
```

### Partitions and priority levels

A stream can have up to 4,096 partitions. The messages of a key are always in the same one, in their order, and several consumers can read a stream at the same time, one partition each. Or it has up to 256 priority levels, and consumers get the messages of the highest one first. Not there yet: consumers that share the partitions of a stream among themselves without an agreement of their own.

```sh
ironbus stream create orders --partitions 8     # asks the running broker
ironbus pub --stream orders --key customer-7 hello
ironbus sub --stream orders --partition 0 --group billing --ack
ironbus stream create jobs --priority-levels 3
```

The [client libraries](docs/CLIENT_SDKS.md#streams-with-partitions-or-priority-levels) can do all of that, too:

```rust
client.declare_partitioned_stream("orders", 8)?;
client.publish_to("orders", &message)?; // the key picks the partition
client.subscribe_to_partition("orders", 3, "billing")?;
```

### Work-groups: competing / key-shared / broadcast

SQS-style competing consumers by default, per-key ordered fan-out (`--key-shared-group`), or a group-of-one broadcast tap (`--broadcast-group`) — all three over one ordered log with durable cursors, pickable per group at serve time.

```sh
ironbus serve --data-dir /var/lib/ironbus --key-shared-group orders --broadcast-group audit
# competing (default): run N of these and each gets a disjoint slice
ironbus sub --group workers --max 100 --ack
# broadcast: observe everything, then commit the cursor in one move
ironbus sub --group audit --max 100
ironbus cumulative-ack --group audit --up-to 5000
```

### Tier-S streaming consume (consumer-managed offsets)

The Kafka-style high-throughput consume tier: zero-copy `DeliverBatch` delivery over a resident sparse byte index, with consumer-managed offsets and cumulative commits — measured at **716–735k msg/s acked** on AWS t4g.large, ahead of NATS core's unacked delivery on the same host, and **333k msg/s durable = 3.4x JetStream** (see [Measured against NATS](#measured-against-nats) and [docs/BENCHMARKS.md](docs/BENCHMARKS.md)). The lease-rich work-queue tier (Tier-W) stays the default for per-message semantics.

```sh
ironbus bench --count 100000 --mode subscribe --consume-tier streaming
```

### Idempotent producer (effectively-once)

PID + epoch + sequence dedup (`Fresh` / `Duplicate` / `Fenced` / `OutOfOrder`) that survives a broker restart, a crash (`kill -9`, a power loss) and an arbitrarily long offline gap. Off by default; opt-in per producer, on every kind of stream. Those with partitions or priority levels, and those that share a log (`--storage-mode shared-wal`), know the numbers only until the broker stops.

```rust
// Rust: every message has the next number, and a repeated one is not stored again (ack.duplicate).
let dedup = PubDedup { producer_id: b"billing-1", epoch: 1, msg_id: b"", seq: Some(42) };
let ack = client.produce_dedup(&PubBody { dedup: Some(dedup), ..message })?;
```

### Transactional half-messages

Produce in two steps, as with RocketMQ: prepare a message that no consumer gets, run your local transaction, then commit or roll back. If a producer crashes in between, the broker asks the producers of its group what became of the transaction (`TxnCheck`). If nobody ends it within 15 minutes (`--txn-timeout-ms`), the broker rolls it back. The Rust API has `prepare` / `commit` / `rollback` / `transact`, plus `register_transaction_listener` and `run_transaction_listener` for the questions. The Go client has the same (`Prepare`, `Commit`, …).

```rust
let txn = client.prepare("events", &message)?;
// ... local work ...
let offset = client.commit(&txn)?;   // or client.rollback(&txn)?
```

### Fire-and-forget fast path

An optional un-acked produce path with its own rate/byte budget, for telemetry-style throughput where at-most-once is acceptable.

```sh
ironbus bench --count 100000 --mode publish --fire-and-forget
```

### Multi-node clustering and replication

See the dedicated [Clustering](#clustering) section.

### Links: copies of streams at another broker

`ironbus link` copies streams from one broker or cluster to another, and goes on with each new message: from many sites to a data center, back to them, or to a second data center. The copy has the same messages in the same order, and none of them twice, whatever fails in between. A file says what to copy:

```toml
[[link]]
name = "site-7"
streams = ["orders", { from = "alarms", to = "site-7.alarms" }]
from = { addr = "127.0.0.1:7777" }
to = { addr = "hub.example.org:7777", token_file = "/etc/ironbus/hub-token" }
```

```sh
ironbus link --file links.toml
```

A broker can also do that itself, with `ironbus serve --links-file links.toml`. [docs/LINKS.md](docs/LINKS.md) explains what else can be in the file, and what happens when something breaks.

### Security: authentication, pre-auth DoS defenses, graceful drain

See the dedicated [Security](#security) section.

### Observability: Prometheus, health, live views

Built-in `/metrics` (no sidecar — NATS needs one), split `/healthz` + `/readyz` liveness/readiness, latency histograms and recovery counters, a live TUI, operator reports, and an optional read-only `/admin` snapshot.

```sh
ironbus serve --data-dir /var/lib/ironbus --health-addr 127.0.0.1:9090 --enable-admin
ironbus top --health-addr 127.0.0.1:9090
ironbus report groups --health-addr 127.0.0.1:9090
ironbus server check --health-addr 127.0.0.1:9090   # Nagios-style one-liner, frozen exit codes
```

OpenTelemetry traces need a build with the `otlp` feature, which the released binaries do not have ([METRICS.md](docs/METRICS.md#tracing-and-the-otlp-export-feature-gate-99-352)).

### Recovery as a feature: verify / repair / backup / restore

The recovery tooling NATS lacks: an offline fsck (`verify`), an explicit mutating repair (quarantine-by-copy, truncation of a torn end, and giving up damaged messages while keeping all others, under the exclusive data-dir lock, `--apply --force` required), and point-consistent backup/restore with a CRC'd manifest and fail-closed validation.

```sh
ironbus verify  --data-dir /var/lib/ironbus
ironbus repair  --data-dir /var/lib/ironbus                 # read-only plan
ironbus repair  --data-dir /var/lib/ironbus --apply --force # the actual repair
ironbus backup  --data-dir /var/lib/ironbus --out /backups/ib-2026-07-01
ironbus restore --from /backups/ib-2026-07-01 --data-dir /var/lib/ironbus
```

### Bounded, reported, fail-closed corruption recovery

Startup recovery cuts off a write that a crash left unfinished. Of what the disk has damaged, it gives up as little as it can be certain about: usually the damaged message alone, while all others keep their offsets. Loss caps (≤64 MiB per event, in total ≤1% of durable bytes or 64 MiB if that is more), quarantine-by-copy, and a typed LossReport (log line + report file + Prometheus counter). A log that exceeds a cap is not opened, and stays as it is. Damage in older, finished segments keeps the broker from starting, or makes the named stream unavailable that has it; `serve --damaged-segments accept` gives up the damaged messages and keeps all others ([RECOVERY.md](docs/RECOVERY.md)). See [Resilience](#resilience-designed-for-failure-first).

```sh
ironbus scrub --data-dir /var/lib/ironbus   # read-only: report what recovery would do
```

### Dead-letter queue + crash-safe redrive

A message that was delivered `--max-deliver` times (default 5) and never confirmed becomes a dead letter: a durable copy that you can look at, put back into the stream it comes from, or delete. Putting dead letters back, a feature NATS lacks, can be repeated: another run only takes those that are new. Every stream has its own, and so does every partition and priority level.

```sh
ironbus dlq ls --data-dir /var/lib/ironbus                        # those of all streams, by group
ironbus dlq peek --stream orders --limit 20 --data-dir /var/lib/ironbus
ironbus dlq redrive --stream orders --data-dir /var/lib/ironbus   # without --stream: the default stream
ironbus dlq purge --stream orders --force --data-dir /var/lib/ironbus
```

### Backpressure and credit-based flow control

An auto-tuning per-connection credit window (message count + byte budget), and a limit for the messages that each group can have at work. A publish for which there is no room is refused, or the oldest messages go (`--disk-full-policy`). No producer has to wait for room. Limits for the time in the broker's queue, for redeliveries and for fire-and-forget messages are off until you set them. See [docs/BACKPRESSURE.md](docs/BACKPRESSURE.md).

```sh
ironbus serve --data-dir /var/lib/ironbus --consumer-credit 2048 --consumer-credit-bytes 8388608 --max-in-flight 1024
```

### Retention: size / age / count

Three limits (each 0 = off) that work together. The broker deletes the oldest messages, in whole segments, but none that a consumer group has not confirmed yet. If a stream has no group, nothing keeps its messages. (Flag values are raw numbers; the config file additionally accepts `KiB`/`MiB`/`GiB` units.)

```sh
ironbus serve --data-dir /var/lib/ironbus \
  --max-retained-bytes 1073741824 --max-age-ms 604800000 --max-messages 1000000
```

### Compression: lz4

Per-record, self-describing lz4 compression on the default path (pure Rust `lz4_flex`). Applications only see the original payload: the Rust clients decompress it, and for clients that do not, the broker does. There is no zstd yet ([#1459](https://github.com/ELares/IronBus/issues/1459)).

```sh
ironbus serve --data-dir /var/lib/ironbus --compression lz4   # the default, shown explicitly
```

### In-memory (ephemeral) storage backend

The same engine over an in-memory filesystem — no files, no fsync, explicitly no restart durability — for hot-path fan-out and test rigs. It refuses to boot without the explicit loss consent **and** a RAM cap (`0 = unlimited` would OOM the device, so it is rejected).

```sh
ironbus serve --storage memory --ephemeral-loss-ack --max-total-bytes 268435456 \
  --max-retained-bytes 268435456   # when it is full, delete what has been read
```

### Checkpoints

Crash-safe dual-slot consumer-cursor checkpointing at a configurable interval, so work-groups resume exactly where they committed after a restart or power cut.

```sh
ironbus serve --data-dir /var/lib/ironbus --checkpoint-interval 1000
```

### Offline data inspection: peek / dump

Decode the durable log and the DLQ straight from the data directory, with no broker running, bounded to one segment of memory at a time. `dump --raw` shows the on-disk frame, compression descriptor included.

```sh
ironbus peek --data-dir /var/lib/ironbus --limit 20
ironbus dump --data-dir /var/lib/ironbus --json     # NDJSON, one record per line
ironbus dump --data-dir /var/lib/ironbus --dlq      # the dead-letter sink
```

### Group and stream management + offline consumer reset

Offline management verbs over a stopped broker's data dir (those that change something take the same exclusive lock `serve` holds, so they can never race a live writer): list/inspect/purge/rm the work-groups and streams, move a group to an offset, put dead letters back or delete them. They know every kind of stream, also with partitions or priority levels. Destructive verbs refuse without `--force`.

```sh
ironbus group ls --data-dir /var/lib/ironbus
ironbus group reset workers --data-dir /var/lib/ironbus --stream orders --to earliest
ironbus stream info orders --data-dir /var/lib/ironbus
```

### Config file, profiles, and hot reload

A strictly-validated TOML config (`--config`; an unknown key is a **fatal error with a did-you-mean suggestion**), versioned `edge-tiny` / `balanced` / `throughput` profiles, `flag > env > file > default` precedence, and SIGHUP live-reload of the consumer-safe subset. Durations and byte sizes in the file carry required units (`8MiB`, `500ms`). See [docs/CONFIG.md](docs/CONFIG.md).

```sh
ironbus serve --data-dir /var/lib/ironbus --config /etc/ironbus/ironbus.toml --profile edge-tiny
```

### CLI ergonomics: contexts, JSON envelope, completion, cheat sheet

Named connection profiles (address + token + data-dir; the token file must be `chmod 0600`: a secret that other users can read is refused), a **frozen** machine-readable `ironbus.cli.v1` `--json` envelope with frozen exit codes (0 clean, 1 usage, 2 not found, 3 handled corruption, 4 corrupt data, 5 broker unreachable, 70 internal), shell completion, and a cheat sheet.

```sh
ironbus context create edge --addr 10.0.0.1:7777 --token-file /etc/ironbus/token --use
ironbus pub hello   # goes to 10.0.0.1:7777 and logs in with the token
ironbus --json verify --data-dir /var/lib/ironbus
ironbus completion zsh
ironbus cheat
```

### Upgrade / rollback / migrate

An atomic staged binary swap (a power cut mid-upgrade leaves the old or the new binary, never a truncated one) with one-command rollback, a systemd-consulted failed-start counter, and a never-silent on-disk format migration gate. The new program runs after a restart of the broker, and in a cluster, [one broker after the other](docs/OPERATIONS.md#the-brokers-of-a-cluster) gets it. [What an update from version 0.1.0 changes](docs/UPDATING.md) is a short list.

```sh
ironbus upgrade --new-binary ./ironbus-new --dest /usr/local/bin/ironbus
ironbus rollback --dest /usr/local/bin/ironbus
ironbus migrate --data-dir /var/lib/ironbus
```

### Load generator: bench

A production-safe benchmark: by default it spawns its own **isolated** broker over a fresh throwaway data dir (it refuses to target a live broker without an explicit consent flag) and reports throughput, p50/p99/p999 latency, produce-ack RTT percentiles, and fsync cost. This is the driver the [benchmark studies](docs/benchmarks/) used.

```sh
ironbus bench --duration 30 --mode round-trip --payload-bytes 256 --pubwindow 64 --json
```

---

## Client SDKs

The wire protocol is a small, versioned, length-framed binary protocol ([docs/TRANSPORT.md](docs/TRANSPORT.md)); the official clients speak it natively — no HTTP, no protobuf.

**New to the clients?** [docs/CLIENT_SDKS.md](docs/CLIENT_SDKS.md) is the full getting-started walkthrough for both languages — connect, every produce/consume shape, transactions, subjects, auth, cluster redirects, and a capability matrix across the Rust (sync/async) and Go clients.

### Rust

Two first-party crates in this workspace, sharing every wire codec and type: [`ironbus-client`](crates/ironbus-client/) (blocking, minimal, edge-first) and [`ironbus-client-async`](crates/ironbus-client-async/) (its tokio twin — same API surface, `.await`ed). Broker-side lz4 compression is transparent in both; auth rides `ClientConfig::credential` (`AuthCredential` bearer/password). Runnable examples live in [`crates/ironbus-client/examples/`](https://github.com/ELares/IronBus/tree/main/crates/ironbus-client/examples).

```rust
use ironbus_client::Client;
use ironbus_proto::message::PubBody;

let mut client = Client::connect("127.0.0.1:7777")?;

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
```

The async twin is the same call surface with `.await`:

```rust
use ironbus_client_async::AsyncClient;
use ironbus_client_async::proto::PubBody;

let mut client = AsyncClient::connect("127.0.0.1:7777").await?;
let offset = client
    .produce(&PubBody {
        flags: 0,
        timestamp_ms: 0,
        key: b"key",
        headers: b"",
        dedup: None,
        fire_and_forget: false,
        payload: b"hello",
    })
    .await?;
client.subscribe("workers").await?;
let fetched = client.fetch(10).await?;
for m in &fetched.messages {
    client.ack(m.offset, m.generation).await?;
}
```

Both clients are one-connection, request-response FIFO: drive concurrency with one client per thread/task. In a cluster, they find the broker that serves clients by themselves.

### Go

The official Go SDK lives at [`sdk/go`](https://github.com/ELares/IronBus/tree/main/sdk/go) (module `github.com/ELares/IronBus/sdk/go`, [#1021](https://github.com/ELares/IronBus/issues/1021)): the same versioned wire, byte-identical framing, transparent lz4 deliveries, bearer/password auth, contexts on every call. Like the Rust clients, a `*Client` owns one connection and is used from one goroutine. Runnable examples live in [`sdk/go/examples/`](https://github.com/ELares/IronBus/tree/main/sdk/go/examples).

```go
import (
	"context"

	ironbus "github.com/ELares/IronBus/sdk/go"
)

ctx := context.Background()
client, err := ironbus.Connect(ctx, ironbus.Config{Addr: "127.0.0.1:7777"})
if err != nil { /* ... */ }
defer client.Close()

// Produce: the returned offset means the record is fsync'd durable (server ack).
offset, err := client.Produce(ctx, &ironbus.Message{
	Key:     []byte("sensor-12"),
	Payload: []byte(`{"temp":21.4}`),
})
_ = offset

// Consume: join a work-group, fetch a batch, ack each by (offset, generation).
if err := client.Subscribe(ctx, "workers"); err != nil { /* ... */ }
res, err := client.Fetch(ctx, ironbus.FetchOptions{MaxRecords: 10})
for _, m := range res.Messages {
	// handle m.Payload ...
	_, _ = client.Ack(ctx, m.Offset, m.Generation)
}
```

---

## Clustering

Three or five brokers can be a cluster. All of them have the same messages, and one of them serves the clients. If it is gone, another one goes on after a few seconds, and the clients find it by themselves. The first of three:

```sh
ironbus serve --data-dir /var/lib/ironbus --addr 10.0.0.1:7777 \
  --auth-config /etc/ironbus/users.toml --insecure-plaintext-wire \
  --cluster-id 1 \
  --cluster-peer 1=10.0.0.1:7400 --cluster-peer 2=10.0.0.2:7400 --cluster-peer 3=10.0.0.3:7400 \
  --cluster-secret-file /etc/ironbus/cluster.secret --insecure-plaintext-peers
```

- **A message is confirmed when it is on the disks of more than half of the brokers.** So nothing that was confirmed is lost while more than half of them still have their disks.
- **Everything is copied**: all streams with their partitions and priority levels, the positions of all groups, dead letters, open transactions, subjects, and the numbers of producers.
- Nothing encrypts what the brokers send each other, so this needs a private network or a VPN.
- A broker that has lost its disk, or was away for long, gets all files from the others.
- A cluster can begin with the backup of a single broker (`ironbus restore --cluster-id`).
- Brokers can be added and removed while it runs.
- Each broker looks for damage on its disk once a day, and gets good bytes from another one.

**[docs/CLUSTER.md](docs/CLUSTER.md)** explains how to start one, what clients have to do, and what happens when a broker is gone. The [benchmark table](#benchmarks) above is for a single broker.

---

## Security

Security ([#18](https://github.com/ELares/IronBus/issues/18)) is shaped for devices on untrusted networks. What ships today, and what does not:

- **Authentication ships and is enforced**: three mechanisms (a bearer token, a username with an Argon2id password and, in builds with TLS, a client certificate) and three independent scopes (**publish, subscribe, admin**), configured via `--auth-config`. `ironbus passwd` manages users with a password, and `ironbus pub`, `sub` and `bench` [can log in](docs/CLI.md#logging-in):

  ```sh
  ironbus passwd --auth-config /etc/ironbus/auth.toml --user alice --scopes publish,subscribe
  ironbus serve --data-dir /var/lib/ironbus --auth-config /etc/ironbus/auth.toml \
    --addr 0.0.0.0:7777 --insecure-plaintext-wire
  ```

- **TLS 1.3 needs a build with the `tls` feature** ([#766](https://github.com/ELares/IronBus/issues/766)). There, `--tls-cert` and `--tls-key` encrypt the port for clients, and `--tls-client-ca` only lets in clients with a certificate. The released binaries leave it out, because it brings C code (aws-lc): their wire is plaintext, and they refuse to start with any `--tls-*` setting. So a **non-loopback bind is an explicit decision** with them: `--insecure-plaintext-wire` accepts connections that are not encrypted, for setups in which a proxy, a service mesh or a VPN does that. Without it, keep the broker on loopback or behind a tunnel.
- **Encryption at rest needs a build with the `encryption` feature** ([#780](https://github.com/ELares/IronBus/issues/780)). There, `--encryption-key-file` encrypts the messages on the disk with a key from a file. The released binaries are built without it. [AT_REST_ENCRYPTION.md](docs/AT_REST_ENCRYPTION.md) says how to switch it on, what stays readable, and what does not work with it yet.
- **Tenants** share a broker without seeing each other: an identity can belong to a tenant, which has its own streams, subjects, groups and limits, and shares with others only what it exports ([AUTHENTICATION.md](docs/AUTHENTICATION.md#tenants)).
- **Fail-closed secret handling**: IronBus refuses to start (and `passwd`/`context` refuse to read) if other users can read or change a file with a secret: `chmod 0600` your token and password files.
- **Pre-auth DoS defenses**: half-open connection caps, per-source connection rate limits, and failed-auth lockout, so a handshake flood cannot exhaust a small device; plus graceful drain (SIGTERM flips readiness, lets in-flight work finish) and a secret-free audit stream.

---

## Resilience: designed for failure first

Resilience is the top tenet, so failure is planned, not patched. Every subsystem carries a failure-mode and mitigation matrix, aggregated into a [consolidated FMEA (#129)](https://github.com/ELares/IronBus/issues/129); the invariants every subsystem must uphold are tracked in [shared invariants and glossary (#131)](https://github.com/ELares/IronBus/issues/131):

- No acknowledged write is ever lost below its configured durability level.
- Recovery never reads past a torn or partially written tail record.
- Loss from a corruption skip is bounded (at most 64 MiB per event, and at most 1 percent of durable bytes per recovery, or 64 MiB if that is more) and is always reported, never silent and never partial within a record.
- Each log preserves a single total durable order.

Concretely, IronBus treats a failed `fsync` as fatal and freezes the writer read-only (the PostgreSQL fsyncgate lesson), checksums every record so a flipped bit on an SD card is caught on read, copies damaged bytes into a capped quarantine store rather than moving them, and goes on behind a damaged record so one bad region does not poison the rest of the log. Recovery is not only automatic. It is a **first-class operator feature**: `verify` (offline fsck), `repair` (explicit, locked, plan-first), `backup` / `restore` (point-consistent, manifest-validated), and `scrub` (read-only scan) make every recovery path inspectable and drivable on demand (see the [feature tour](#recovery-as-a-feature-verify--repair--backup--restore)).

These claims are not taken on faith. Verification ([#21](https://github.com/ELares/IronBus/issues/21)) is built around a bespoke, in-tree deterministic simulation (a single seeded PRNG threaded through every IO, clock, and scheduling decision) so a power cut can be replayed bit for bit. Five crash classes are hard release gates: `kill -9`, simulated power cut with write reordering, a one-shot `fsync` error, and block-layer fault injection for dropped writes and per-block read errors. Every pull request runs a 256-seed sweep, the record and segment parsers are continuously fuzzed, a tiered corpus of deliberately corrupted files is asserted on, and a sim-versus-real conformance gate on a reference edge device keeps the simulation honest.

---

## The CLI

The same binary that runs the broker is the CLI, in the spirit of the NATS CLI but with a real view into the stored data. The shipped verbs, grouped:

- **Interact**: `pub`, `sub`, `cumulative-ack`, `link` (copies streams to another broker), and `bench` (the production-safe load generator).
- **Observe**: `top` (live TUI or offline file-derived view), `report groups|streams|storage|recovery|connections`, `server info|healthz|ready|check`, and the read-only `admin` snapshot.
- **Recover**: `verify`, `repair`, `backup`, `restore`, `scrub` — the [recovery-as-a-feature](#recovery-as-a-feature-verify--repair--backup--restore) set.
- **Inspect offline**: `peek`, `dump` (`--json`, `--dlq`, `--raw`), straight from the data directory with no broker running.
- **Manage**: `group ls|info|reset|purge|rm`, `stream ls|info|create|bind|unbind|purge|rm`, `dlq ls|peek|redrive|purge`, `admin consumer-reset|dlq-redrive`, `cluster remove`, `passwd`.
- **Operate**: `config validate`, `upgrade`, `rollback`, `record-start`, `migrate`, `dict` (dictionaries for zstd), and `dev` (a broker to try things out).
- **Ergonomics**: `context` (named connection profiles), `completion`, `cheat`, and the global `--json` flag — one frozen `ironbus.cli.v1` envelope per command, with frozen exit codes, safe to script against forever.

Every command speaks human-readable output by default and `--json` for machines. The full contract is [docs/CLI.md](docs/CLI.md) and [docs/CLI_CONTRACT.md](docs/CLI_CONTRACT.md).

---

## How it works

The data path is deliberately short. A producer sends a record. A single append actor frames and checksums it, appends it to the active log segment, group-commits an `fdatasync`, and only then acknowledges. The active segment **is** the write-ahead log: there is no separate WAL file to keep in sync. Many consumers read the segments through an offset index in memory, which the broker makes from the log. Every record on disk carries a CRC32C, so corruption is always caught, and every recovery path is bounded and reported.

```
producer ─▶ wire protocol ─▶ bounded queue + credit-based backpressure
                                   │  single append actor, monotonic u64 offsets
                                   ▼
              active log segment, CRC32C framed  (this IS the WAL)
                                   │  group-commit fdatasync, then ack
                                   ▼
              sealed segments  +  derived offset / time index
                                   │
   many consumers ◀─ leases, acks, redelivery, DLQ ─▶ dead-letter queue
                                   │
   corruption found ─▶ skip record / quarantine a copy ─▶ bounded, reported loss
```

### Subsystems (each is a design issue)

| Area | Issue | What it covers |
| --- | --- | --- |
| Queue semantics | [#3](https://github.com/ELares/IronBus/issues/3) | Single ordered log, many consumers, at-least-once, ordering guarantees, opt-in dedup |
| Storage engine | [#4](https://github.com/ELares/IronBus/issues/4) | Append-only segmented log (the active segment is the WAL), derived indexes, directory layout |
| Record format | [#5](https://github.com/ELares/IronBus/issues/5) | On-disk byte framing, CRC32C, record-aligned layout, torn-write detection, versioning |
| Durability | [#6](https://github.com/ELares/IronBus/issues/6) | `fsync` strategy, group commit, ack contract, power-loss guarantees |
| Crash recovery | [#7](https://github.com/ELares/IronBus/issues/7) | Startup replay, torn-tail truncation, index rebuild, longest-valid-prefix |
| Corruption skip | [#8](https://github.com/ELares/IronBus/issues/8) | Detect, skip, quarantine, resync, bounded and reported loss |
| Consumer model | [#9](https://github.com/ELares/IronBus/issues/9) | Cursors, groups, acks, redelivery, visibility timeout, dead-letter queue |
| Backpressure | [#10](https://github.com/ELares/IronBus/issues/10) | Credit-based flow control, spill-to-disk, overflow policy, load shedding |
| Wire protocol | [#11](https://github.com/ELares/IronBus/issues/11) | Length-framed binary protocol, verbs, capability negotiation |
| Compression | [#12](https://github.com/ELares/IronBus/issues/12) | lz4_flex default (pure Rust), per-record self-describing descriptor. zstd is not on the default path (#139, ADR-0003), and no broker writes it yet (#1459) |
| Retention | [#13](https://github.com/ELares/IronBus/issues/13) | Time, size, and count retention, whole-segment deletion, lifecycle |
| Configuration | [#14](https://github.com/ELares/IronBus/issues/14) | Layered config, hot reload, profiles, safe zero-config defaults |
| CLI | [#15](https://github.com/ELares/IronBus/issues/15) | pub, sub, bench, offline data inspection, scrub, live TUI, management verbs |
| Observability | [#16](https://github.com/ELares/IronBus/issues/16) | Prometheus metrics, tracing, health, structured introspection |
| Build and distribution | [#17](https://github.com/ELares/IronBus/issues/17) | Single static binary, cross-compilation, packaging, supply chain |
| Security | [#18](https://github.com/ELares/IronBus/issues/18) | AuthN and authZ, TLS, encryption at rest, edge threat model |
| Performance | [#19](https://github.com/ELares/IronBus/issues/19) | SLO targets, benchmark methodology, regression gating |
| Edge constraints | [#20](https://github.com/ELares/IronBus/issues/20) | Flash wear, RAM ceilings, fsync cost, brownout behavior |
| Verification | [#21](https://github.com/ELares/IronBus/issues/21) | Crash injection, fuzzing, property tests, deterministic simulation |
| Governance | [#22](https://github.com/ELares/IronBus/issues/22) | License, repo structure, RFC process, versioning |

---

## Key decisions already committed

A fresh-eyes second pass over every issue resolved over one hundred design questions across the 22 subsystem issues. The headline decisions that define the product:

| Question | Decision |
| --- | --- |
| Logical scope | Streams, subjects, wildcards, partitions and priority levels (see [docs/MISSION.md](docs/MISSION.md)). A KV store and an object store are non-goals (IronBus stays a pure message bus). |
| Delivery contract | At-least-once, pull-based in v1. SQS-style visibility-timeout leases (default 30s, hard cap 5 minutes), persisted redelivery count, default max-deliver 5, then dead-letter queue. |
| Ordering | Total durable order of the log. Per-group at-least-once, not per-group strict in-order delivery. Exactly-once is a non-goal. |
| Storage model | Log-is-WAL: a publish is one framed, checksummed, record-aligned append to the active segment, and that append is the durable record. No separate WAL file. The offset index is derived and rebuildable. |
| Durability default | Group-committed `fdatasync` of the active log before ack. Each sync covers all messages that have come during the previous one. If syncs are slow, it also covers those from the producers that have just got their answers. Levels (`--durability-level`): `sync` (default, ack-after-`fdatasync`, I2, zero acked loss), `interval` (bounded by the flush window), `async`/`none` (relaxed, gated behind `--async-loss-ack`). |
| Checksum | CRC32C (Castagnoli) on every record, using the hardware instruction with a software fallback. Payloads over 64 KiB carry a second independent xxh3-64 checksum. CRC32C gates resync. |
| Message and segment sizes | A message has at most 16,842,722 bytes of key, headers, payload and subject together (a little more than 16 MiB). This is fixed. 64 MiB segments (8 MiB on the edge profile). A message never spans two segments. |
| Backpressure | Credit-based pull (auto-tuning window, default ceiling 2048 messages / 8 MiB in-flight per connection). If a stream is at its limit or the disk is full, `drop-new` (the default) refuses the new message, and `drop-oldest` deletes the oldest ones. Both are counted. No producer has to wait for room. CoDel sojourn control plus a hard depth backstop, off by default. |
| Dedup | Off by default. Opt-in per-producer window (100,000 ids or 2 minutes), in memory. A producer that numbers its messages, with a stable producer-id and epoch, is recognised after a restart, a crash and an arbitrarily long offline gap, too. |
| Bounded loss report | After any skip, report (records_lost, bytes_lost, segments_affected) plus the offset range and a reason enum, via a log line, a recovery report file, and a Prometheus counter. Loss is capped at 64 MiB per event and at 1 percent of durable bytes per recovery, or 64 MiB if that is more; a log that exceeds either is not opened. |
| Runtime | Plain threads: one appends all messages, one syncs them, and each connection has its own. No async runtime. io_uring is a deferred, feature-flagged, Linux 5.10 and newer optimization, never the foundation, to protect the Cross Platform tenet. |
| Targets | First-class: aarch64, x86_64, armv7 musl static binaries, kernel floor Linux 4.19. Best-effort, CI-built: macOS. Windows is a non-goal for v1. |
| Replication | One Raft group for everything. The nodes of a cluster agree on each change of the broker's files, and each makes it in its own. A message is confirmed when more than half of them have it on their disks. One broker serves all clients, and another node goes on when it is gone. There is no group for each stream, so nodes that have nothing to do exchange the same few messages however many streams there are. See [docs/CLUSTER.md](docs/CLUSTER.md). |
| License | Dual `MIT OR Apache-2.0` across the whole workspace. |
| MSRV | Rust 1.78, may rise only in a minor release, new floor always at least 6 months old. |

The full, immutable record of these decisions lives in the [ADR index (#130)](https://github.com/ELares/IronBus/issues/130) and as ADR files as they are ratified.

---

## What is NOT shipped: the roadmap, and the non-goals

The honesty section, mirroring [docs/MISSION.md](docs/MISSION.md) §2c — everything here is genuinely not built and is marked as such everywhere it appears:

| Not built yet | Tracking | Note |
| --- | --- | --- |
| TLS in the released binaries | [#766](https://github.com/ELares/IronBus/issues/766) | TLS 1.3 and client certificates work in builds with the `tls` feature. The released binaries are built without it and refuse any `--tls-*` setting. The ports between brokers have no TLS in any build. |
| Encryption at rest in the released binaries, and for everything | [#1173](https://github.com/ELares/IronBus/issues/1173) | A build with the `encryption` feature encrypts the messages of a single broker (`--encryption-key-file`, [AT_REST_ENCRYPTION.md](docs/AT_REST_ENCRYPTION.md)). Not there yet: compaction, clusters, and changing the key. |
| OpenTelemetry in the released binaries | [#770](https://github.com/ELares/IronBus/issues/770) | A build with the `otlp` feature sends a span for each message that is published, and for each one that a consumer group gets (`--enable-otlp-export`, [METRICS.md](docs/METRICS.md#tracing-and-the-otlp-export-feature-gate-99-352)). The released binaries are built without it. |
| Broadcast groups on named streams | [#681](https://github.com/ELares/IronBus/issues/681) | Named streams have work groups, key-shared groups, dead letters, streaming consumers and metrics, as the default stream does. Only there: broadcast groups, and producers that wait until a consumer has confirmed their message (level 2). |
| Tiered storage (post-1.0) | [#643](https://github.com/ELares/IronBus/issues/643) | The storage library can move finished segments to a directory or to S3 (feature `s3`), but `serve` has no setting for it. This is about the log of a stream, and no object store. |
| Links with everything | [#1426](https://github.com/ELares/IronBus/issues/1426) | [Links](docs/LINKS.md) copy streams to another broker. Not there yet: copies of streams with partitions or priority levels. |
| zstd and trained dictionaries | [#1459](https://github.com/ELares/IronBus/issues/1459) | A build with the `zstd` feature can train and install [dictionaries](docs/DICTIONARY_LIFECYCLE.md), and read such messages from the files of a stopped broker. But no broker compresses with zstd, and no client can read it. |
| Benchmarks of a cluster | [#636](https://github.com/ELares/IronBus/issues/636) | There are none. All figures above are for a single broker. |

And the **permanent non-goals**, deliberately never built: exactly-once (at-least-once is the contract; effectively-once via the idempotent producer), a KV store, an object store, a Kafka wire-protocol clone, and Windows in v1. zstd will never be the default codec, because it needs C code.

---

## How this repository is organized

The design came first and still anchors the code: issues [#3](https://github.com/ELares/IronBus/issues/3)–[#22](https://github.com/ELares/IronBus/issues/22) are the 20 vetted subsystem designs, [#1](https://github.com/ELares/IronBus/issues/1) is the vision EPIC and index, and [#2](https://github.com/ELares/IronBus/issues/2) is the comparative prior-art analysis. The implementation now lives in a small Rust workspace built from those designs:

- `crates/ironbus-core` — I/O-free types and logic; `crates/ironbus-storage` — the segmented log; `crates/ironbus-proto` — the frozen wire codecs; `crates/ironbus-server` — the broker; `crates/ironbus-client` / `crates/ironbus-client-async` — the Rust clients; `crates/ironbus-cli` — the CLI; `crates/ironbus-bench` — bench internals; `sdk/go` — the Go SDK.
- `docs/` — the contracts (durability, recovery, invariants, config, CLI, transport, mission) plus [docs/benchmarks/](docs/benchmarks/) for the measured studies; `fuzz/` — the fuzz targets; `scripts/ci/` — the CI gates (including the docs link-integrity checks).
- Meta issues tie it together: [consolidated FMEA (#129)](https://github.com/ELares/IronBus/issues/129), [ADR index (#130)](https://github.com/ELares/IronBus/issues/130), [invariants and glossary (#131)](https://github.com/ELares/IronBus/issues/131), [compatibility and versioning policy (#132)](https://github.com/ELares/IronBus/issues/132), and the [golden-path acceptance scenario (#133)](https://github.com/ELares/IronBus/issues/133).

Browse by [milestone](https://github.com/ELares/IronBus/milestones) or by [label](https://github.com/ELares/IronBus/labels) (for example `area:storage`, `area:recovery`, `area:backpressure`, or `sub-issue`).

---

## Project status and how to get involved

The architecture was vetted in the design issues before code began, and the implementation is now broad: the durable single-node broker, multi-stream + subjects + wildcards, the multi-node cluster, idempotent + transactional produce, auth, and the full observability/recovery tooling are merged, each landed as a small, reviewed, CI-gated pull request. The best ways to help right now: challenge the design decisions (every decision states the alternative it rejected and why, so disagreement is easy to ground), reproduce the [benchmarks](#benchmarks) (the harness is in the repo), and kick the tires on the [feature tour](#feature-tour) against your own edge hardware.

Releases are reproducible, signed (cosign keyless plus an offline signature), and shipped with an embedded SBOM and a fail-closed verifying installer. Contribution, security, and code-of-conduct policies are defined in the [governance issue (#22)](https://github.com/ELares/IronBus/issues/22) and [CONTRIBUTING.md](CONTRIBUTING.md), including a Developer Certificate of Origin sign-off, a Contributor Covenant code of conduct, and private security disclosure through GitHub Security Advisories.

---

## License

IronBus is dual-licensed under your choice of [MIT](https://opensource.org/license/mit) or [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0), as decided in the [governance issue (#22)](https://github.com/ELares/IronBus/issues/22). See [LICENSE-MIT](LICENSE-MIT) and [LICENSE-APACHE](LICENSE-APACHE).
