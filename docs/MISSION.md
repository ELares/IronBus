# IronBus mission: the durable log broker — single node or clustered — that beats NATS on every front

> Status: MISSION + ROADMAP. This document states the GOAL and tracks progress to it. It is scrupulously
> explicit, in three tiers: what is **measured today**, what is **shipped and wired (with scope edges)**,
> and what is **still target**. Read the honesty tables in [§2](#2-honesty-measured-today-shipped-and-wired-and-still-target)
> before reading any superlative as a present-tense claim. "Better on every front" is the destination;
> clustering, multi-stream, and the single-consumer consume win have since shipped (§2b), each marked at
> its true status below.

---

## 1. The mission

**IronBus is the durable log broker — single node OR clustered — that is feature-rich and decisively
better than NATS on every front.** It pairs Kafka-class consume speed (zero-copy delivery,
consumer-managed offsets) with SQS-class per-message semantics (visibility leases, per-message
dead-letter, generation fencing) that Kafka and Redpanda structurally lack — on top of **bounded,
reported, fail-closed corruption recovery that NATS cannot do** — and a **real multi-node cluster with
NATS-cluster feature parity and better**.

**Clustering is first-class, not a post-1.0 afterthought.** A single broker needs no configuration, no quorum
and no heartbeats, and confirms a message after its own `fsync`. Three or five of them can be a cluster. Then
one Raft group agrees on every change of the broker's files, and a message is confirmed when it is on the disks
of more than half of the nodes. There is one group for everything, so what the nodes say to each other when
nothing happens does not grow with the number of streams and consumers: the **inverse** of the design that
limits NATS today.

We have no installed customer base, so we are free to rearchitect. Every feature is justified by Big-O
and first principles; every milestone ships under PR + adversarial review + the full CI gate battery +
an on-device benchmark versus NATS JetStream **and** Core (and a multi-node rig for the cluster work).
("Adversarial review" stated precisely, per GOVERNANCE.md's honesty note: with a single maintainer
today this means independent review lenses run against the diff on the PR, findings addressed before
merge — not yet an independent human approver; that stricter bar arrives with a second maintainer,
#1077.)

The single-node tenets are unchanged and remain the tie-breaker order:
**Resilient > Simple > Edge First > HyperScale > Cross Platform** (see [the tenets in the README](../README.md#the-five-tenets)).
A cluster keeps them. What is confirmed has been synced by more than half of the nodes, so the promise of a
single broker gets stronger there, and not weaker. The [shared invariants](INVARIANTS.md#shared-invariants-i1-to-i8)
hold [in a cluster, too](INVARIANTS.md#in-a-cluster).

---

## 2. Honesty: measured today, shipped and wired, and still target

This is the most important section. It splits every capability three ways: a measured win (§2a),
shipped-and-wired with a stated scope edge (§2b), or still target (§2c). A superlative in §1 is the
destination until the capability reaches §2a.

### 2a. Achieved and measured today (single node)

These are real, on-device, measured wins — the foundation the mission builds on.

| Capability | Status | The measured / mechanical fact |
| --- | --- | --- |
| Durable produce throughput | **ACHIEVED, measured on-device** | Durable pipelined produce measured at **~80x NATS JetStream at `sync_interval=always`** (matched-durability label) on the reference edge device — `fsync`-before-ack, group-committed. See [docs/PERF_LEDGER.md](../docs/PERF_LEDGER.md#round-5-458-the-half-duplex-window-was-the-leg-4-gap-full-duplex-produce_stream--928ks-all-five-legs-cleared). |
| Single-consumer durable consume | **ACHIEVED, measured** | The Tier-S streaming consumer (consumer-managed offsets, a resident sparse byte index, zero-copy `DeliverBatch`) measures **~6–8x NATS JetStream pull** across the 20k→200k sweep on t4g.large ([docs/PERF_LEDGER.md](../docs/PERF_LEDGER.md), 2026-06-19). This used to be the one axis we lost; the [V2-M1](#v2-roadmap-the-single-node-milestones) fix landed and the win is now unconditional. |
| In-memory (RAM) throughput | **ACHIEVED, measured** | In-memory stream measured **~3.3x** NATS JetStream in-memory at matched workload (PERF_LEDGER round 5). |
| Corruption recovery | **ACHIEVED** | Bounded, reported, fail-closed: a start cuts off an unfinished write and gives up damaged messages only, loss caps (≤64 MiB per event, in total ≤1% of durable bytes or 64 MiB if that is more), quarantine-by-copy, typed loss report; see [docs/RECOVERY.md](../docs/RECOVERY.md#1-the-recovery-model-ratified) and [I3](../docs/INVARIANTS.md#i3-bounded-reported-loss). NATS truncate-and-drops are unbounded and silent. |
| Native Prometheus metrics | **ACHIEVED** | `/metrics` is built in (NATS needs a sidecar). |
| Multi-consumer durable consume | **ACHIEVED** | Competing / key-shared / broadcast work-groups over one ordered log. |
| Single static binary, kernel-only deps | **ACHIEVED** | One musl binary, broker + CLI, no JVM, no ZooKeeper, no external dependency. |

### 2b. Shipped and wired (functionally complete; broader verification in progress)

These are built, wired end-to-end (engine → wire frames → CLI) and covered by tests. They do not yet carry the full CI-gated head-to-head benchmark that the §2a rows do, and each has a stated scope edge — but "not built" is no longer true for any of them.

| Capability | Status | What ships, and the scope edge |
| --- | --- | --- |
| Multi-stream + subjects + wildcards | **SHIPPED, wired** | N named streams + subject routing + `*` / `>` wildcards are wired end-to-end (`streamset.rs` → engine → `StreamDeclare` / `PubTo` / `SubTo` / `BindSubject` / `PubSubject` frames → the `ironbus stream` CLI); an unbound subject is a typed fail-closed reject. Streams can have partitions (#693) or priority levels (#553). Scope edge: broadcast groups, and producers that wait for a consumer (level 2), only work on the default stream (#681). |
| Clusters | **SHIPPED, wired** | `ironbus serve --cluster-id / --cluster-peer`: one Raft group (tikv/raft-rs) agrees on every change of the broker's files. So everything is copied: all streams with their partitions and priority levels, groups, dead letters, transactions, subjects, and the numbers of producers. A message is confirmed when more than half of the nodes have synced it. One node runs the broker, another one goes on when it is gone, and all client libraries find it. Tests with three real brokers that crash run for every change. A node that has lost its disk gets everything from the others, nodes can be added and removed while it runs, and a cluster can begin with the backup of a single broker. Each node looks for damage in its messages once a day, and gets good bytes from another one. Scope edge: that does not cover the small files next to the messages (#1451). Consumers cannot read from the other nodes. There are no benchmarks of a cluster (#636). See [CLUSTER.md](CLUSTER.md). |
| Links between brokers and clusters | **SHIPPED, wired** | `ironbus link` copies streams from one broker or cluster to another, and goes on with each new message ([LINKS.md](LINKS.md)). A broker can also run links itself, with metrics and alerts for them. The destination knows how far the copy has got, so that no message is missing or there twice after a failure; tests cut the connections, kill all three programs, and take disks away. It takes the place of mirrors, sources, leaf nodes and federation. Scope edge: see §2c. |
| Reliability: idempotent producer + transactional messaging | **SHIPPED, wired** | Idempotent producer (PID + epoch + sequence; Fresh / Duplicate / Fenced / OutOfOrder), effectively-once proven across restart, `kill -9` AND a long offline gap; RocketMQ-style transactional half-messages (`TxnPrepare` through `TxnListen` frames, crash-safe commit + broker back-check) with over-the-wire frame-level tests ([V2-M8](#v2-roadmap-the-single-node-milestones)). |
| Observability + recovery-as-feature | **SHIPPED, wired** | `ironbus verify` (offline fsck), `repair` (`--apply` under a data-dir lock), `backup` / `restore`, latency histograms (`ironbus_*_seconds_bucket`), and recovery-event counters from the live loss report ([V2-M6](#v2-roadmap-the-single-node-milestones)). Scope edge: OpenTelemetry traces need a build with the `otlp` feature, which the released binaries do not have (#770). |
| Security: auth + pre-auth DoS + graceful drain | **SHIPPED, wired** | Three auth mechanisms (bearer token, Argon2id password, client certificate) × three independent scopes, pre-auth DoS defenses (per-IP rate limit, half-open cap, failed-auth lockout), graceful drain + SIGTERM readiness-flip, and a secret-free audit stream, wired into the accept loop ([V2-M7](#v2-roadmap-the-single-node-milestones)). Scope edge: client certificates need TLS, see §2c. |

### 2c. Still target — not built

Genuinely not shipped, marked as such everywhere they appear:

| Roadmap item | Status | Note |
| --- | --- | --- |
| The search for damage, for everything | **TARGET** | So far, brokers look for it in the messages while they run, and those of a cluster also repair it. Not there yet: the small files next to the messages, and a single broker with `--compact` (#1451). |
| TLS in the released binaries | **TARGET** | TLS 1.3 and client certificates work in builds with the `tls` feature. The released binaries are built without it and refuse any `--tls-*` setting. The ports between brokers have no TLS in any build (#766). [V2-M7](#v2-roadmap-the-single-node-milestones). |
| Links with everything | **TARGET** | Copies of streams with partitions or priority levels. [V2-C7](#v2-roadmap-the-clustering-milestones), #1426. |
| Tiered storage | **TARGET (post-1.0)** | The storage library can move finished segments to a directory or to S3 (feature `s3`), but `serve` has no setting for it. [V2-M10](#v2-roadmap-the-single-node-milestones), #643. This is about the log of a stream, and no object store (a non-goal). |
| Benchmarks of a cluster | **TARGET** | There are none (#636). |

**Rule:** every capability is marked at its true status — a measured win (§2a), shipped-and-wired with a stated scope edge (§2b), or still target (§2c). A superlative in §1 is the destination, not a present-tense claim, until it reaches §2a.

---

## 3. Strategic scorecard

Verified against the `nats-server` source, the Jepsen NATS 2.12.1 report, Antithesis, and ~35 GitHub
issues. This is a competitive map, not a claim that the gaps are closed.

### Already winning (achieved, measured)

- **Durable produce** — ~80x NATS `sync_interval=always`, pipelined, on-device (PERF_LEDGER round 5).
- **Single-consumer durable consume** — ~6–8x NATS JetStream pull, the Tier-S streaming tier (PERF_LEDGER 2026-06-19). The axis we used to lose is now an unconditional win.
- **In-memory RAM** — ~3.3x NATS JetStream in-memory; more memory-efficient.
- **Corruption recovery** — bounded / reported / fail-closed, vs NATS unbounded / silent / unrecoverable.
- **Native Prometheus** — built in, vs NATS needing a sidecar.
- **Multi-consumer consume** — work-groups over one ordered log.

### Shipped and wired (feature parity reached; scope edges in §2b)

- **Streams, subjects, wildcards, partitions, priority levels, delayed messages, per-message TTL**: wired end to end (#693, #553, #555, #549).
- **Clusters**: one Raft group agrees on every change of the broker's files, so everything is copied. A message is confirmed when more than half of the nodes have synced it, and another node goes on when the one that serves clients is gone.
- **Links**: copies of streams at another broker or cluster, with each message once (#1075).
- **Reliability** — idempotent producer + transactional messaging (M8), effectively-once across restart + offline gap.
- **Observability**: verify / repair / backup / restore, latency histograms, recovery counters (M6), and OpenTelemetry traces in builds with `otlp`.
- **Security**: three ways to log in × three scopes, pre-auth DoS defenses, graceful drain (M7). The released binaries have no TLS.

### Still target (not built)

- The search for damage in small files, and in a broker with `--compact` while it runs (#1451).
- TLS in the released binaries, and between brokers → V2-M7 (#766).
- Links that copy streams with partitions → V2-C7 (#1426).
- Tiered storage → V2-M10 (#643).
- Benchmarks of a cluster (#636).

### Non-goals (deliberately not built)

- **KV store** and **object store** are non-goals: IronBus stays a pure message bus and does not grow into adjacent datastore categories (a KV store like the NATS JetStream KV, or an object store). These were formerly the V2-M5 and V2-M9 roadmap slots, now retired. Tiered storage (V2-M10) is unaffected: offloading cold sealed log segments to an object-storage backend is core log infrastructure, not an object-store product.

---

## 4. The NATS-shortfall ammunition (verified)

Every claim below cites a primary source. These are the documented failures the IronBus design is built
to beat — not by assertion, but by construction (see §5–§6 and the cluster milestones).

- **`ack` ≠ durable.** NATS defers `fsync` (default `sync_interval` 2 minutes); an `ack` does not mean
  the data is on disk. [#7564](https://github.com/nats-io/nats-server/issues/7564) (open, defended "by
  design"): a simulated power failure **lost 131,418 of 930,005 acknowledged writes**.
- **Truncate-and-drop recovery — unbounded and silent.**
  [#7549](https://github.com/nats-io/nats-server/issues/7549): a single-bit `.blk` error loses 20k–287k
  acked records **even with `sync_interval: always` on R5**.
  [#7556](https://github.com/nats-io/nats-server/issues/7556): a single-bit error on a **minority** can
  cause nodes to **permanently delete the entire stream directory**, and the cluster never recovers
  quorum. [#6752](https://github.com/nats-io/nats-server/issues/6752): KV corrupts within days, requiring
  a manual recreate.
- **Raft-per-asset scaling.** Each replicated stream and consumer is its own Raft group (N+M+1 groups),
  so background heartbeat traffic scales with **asset count** (a ~2000-HA-asset/server ceiling), and the
  meta group is a single point of failure ([#4502](https://github.com/nats-io/nats-server/issues/4502)).
- **Replica drift that never self-heals.** [#5576](https://github.com/nats-io/nats-server/issues/5576):
  a replica can return "with a stream containing no data at all while reporting it as current";
  `errFirstSequenceMismatch` is defined but not acted on.
- **Filtered-consumer throughput cliff.** [#7014](https://github.com/nats-io/nats-server/issues/7014): a
  filtered consumer can hit a ~99% throughput cliff.
- **Jepsen NATS 2.12.1.** A corrupt node **"managed to become the leader of the cluster despite its
  corrupt state"** and then deleted the stream; the run **lost 679,153 of 1,367,069 total acknowledged
  writes (≈ 49.7%)**. ([jepsen.io/analyses/nats-2.12.1](https://jepsen.io/analyses/nats-2.12.1).)

> Provenance note: "1,367,069" is the *total* acked writes, and "679,153" is the *lost* subset (≈ 49.7%),
> not two separate losses. "N+M+1 groups" / "heartbeat scales with asset count" are faithful
> characterizations of NATS's per-asset Raft structure, not verbatim NATS phrases.

---

## 5. How a cluster works (in brief)

A cluster runs **one broker**, on the node that leads, and only the disk of this broker is special. Each change that
it makes in a file (new bytes, a new file, a deletion) is first an entry in a list. The nodes agree on this list with
Raft, and each of them makes the changes in its own files, in the order of the list. When the broker syncs a file, it
waits until more than half of the nodes have stored all entries up to there. This is why:

- **Everything is copied.** The broker does not know that it is in a cluster, so nothing that it keeps in a file can
  be forgotten, and a new feature is copied without any code for it.
- **What is confirmed is on the disks of more than half of the nodes.** NATS R3 only wants it in their page caches, and
  Kafka's `acks=all` does without `fsync`. It is affordable because many messages share a sync, and so they share
  what the nodes say to each other, too.
- **Only a node that has everything that was confirmed can lead.** Raft does not elect any other. Each data directory
  has a number of its own, so a node whose files have been replaced is not taken for the old one.
- **One group is enough.** NATS has one for each replicated stream and each consumer of it, with heartbeats of its own.

The [invariants](INVARIANTS.md#in-a-cluster) of a single broker hold in a cluster as well. That section says what each of them
means there, which tests check it, and where there is a gap: the nodes that only follow do not look for damage in their files
yet. [CLUSTER.md](CLUSTER.md) is the guide for operators.

---

## 6. V2 roadmap and status ledger

Each milestone below is one line of SCOPE. Authoritative completion status is in §2 (measured /
shipped-and-wired / still target): several have shipped, such as M1 (consume), M2 (streams, subjects, wildcards),
M6, M7 (auth), M8, and clusters. So the bullets describe what each milestone covers, not that it is unbuilt.

### V2 roadmap the single-node milestones

- **V2-M1: Consume: beat NATS (SHIPPED, now ~6 to 8x, see §2a).** Resident byte index +
  zero-copy delivery + a streaming consumer-managed-offset tier, keeping the lease-rich work-queue tier.
- **V2-M2 — Multi-stream + subjects + wildcards (P0, biggest feature gap).** N independent logs +
  subject routing + partitions on one node, fail-closed on unbound subjects, flat per-record cost.
- **V2-M3 — Per-message-ack hardening.** Bound + persist the acked-ahead set; durable per-message
  delivery-count so the max-deliver→DLQ rule always fires.
- **V2-M4 — Routing & queue richness.** Per-message/stream TTL, dead-letter exchanges, optional
  priorities, scheduled/delayed messages.
- **V2-M6 — Observability + rich CLI + recovery-as-feature.** Latency histograms, recovery-event
  counters, an `ironbus verify` offline fsck, a first-class `repair`, backup/restore.
- **V2-M7 — Security & DoS hardening.** TLS 1.3 fail-closed bind, three-mechanism auth × three scopes,
  pre-auth DoS defenses, graceful drain.
- **V2-M8 — Reliability semantics.** Idempotent producer (PID + epoch + sequence), effectively-once
  survival across restart + long offline gap.
- **V2-M10 — Tiered storage (post-1.0).** Offload cold sealed segments to object storage behind the
  cursor abstraction.
- **V2-M11 — (folded into the clustering milestones below).** The thin "replication done right" is
  replaced by the first-class V2-C set.
- **V2-M12 — Prove the wins: head-to-head benchmarks vs NATS.** Corruption-recovery, write-amplification,
  durable produce + consume, and effectively-once survival, all CI-gated.

### V2 roadmap the clustering milestones

The milestones V2-C1 to V2-C6 were a first cluster mode: a Raft group for metadata, next to a data plane with leaders,
in-sync replicas and confirmation levels of its own, which copied only the default stream. The one in
[section 5](#5-how-a-cluster-works-in-brief) has replaced it (#1378). What is left:

- **The search for damage, for everything (#1451).** So far, the brokers only read the messages, and not the small files next to them.
- **V2-C7, links between clusters (asynchronous).** `ironbus link` and `serve --links-file` are there. What is left is in §2c (#1426).
- **V2-C8, benchmarks of a cluster against NATS (CI-gated).** Power cuts on more than half of the nodes, damaged files, nodes that
  are cut off from each other, the cost of an idle cluster, consumers, and three small edge devices as a cluster (#636).
  Each repeats a documented failure of NATS.

---

## 7. Cross-references

- The tenets and the current shipped scope: [README.md](../README.md).
- What a confirmation means: [docs/DURABILITY.md](../docs/DURABILITY.md).
- What a broker does with its files when it starts: [docs/RECOVERY.md](../docs/RECOVERY.md).
- The shared invariants, also in a cluster: [docs/INVARIANTS.md](../docs/INVARIANTS.md).
- Clusters: [docs/CLUSTER.md](../docs/CLUSTER.md).
- The limits of small devices: [docs/EDGE_CONSTRAINTS.md](../docs/EDGE_CONSTRAINTS.md).
- The log is the WAL: [docs/WAL.md](../docs/WAL.md).
- The measured produce/consume numbers cited here: [docs/PERF_LEDGER.md](../docs/PERF_LEDGER.md).
- The prior-art take/leave that grounds the architecture choices: [docs/PRIOR_ART.md](../docs/PRIOR_ART.md).
