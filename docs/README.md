# The documentation of IronBus

> **Start here for the direction:** [MISSION.md](MISSION.md) says what IronBus is to become (more features than NATS, and
> clearly better on every front, as a single broker and as a cluster), and for each capability whether it is measured, built,
> or still a target.

## Guides

### To use IronBus

- [Mission and roadmap](MISSION.md): what IronBus is to become, what of it is measured today, what is built, and what is still a target.
- [Usage guide](USAGE.md): install it, start a broker, publish and read messages.
- [Client libraries](CLIENT_SDKS.md): the clients for Rust (blocking and async) and Go, with an example for each task.
- [Commands](CLI.md): every command with all its flags and exit codes.
- [Output for programs](CLI_CONTRACT.md): the design of `--json` and of the exit codes. It says which parts of it exist.
- [Settings](CONFIG.md): every setting with its default, where it can come from, and what a reload changes.

### To run a broker

- [Distribution](DISTRIBUTION.md): the installer, the `.deb` package, the container image, and the systemd unit.
- [Upgrade and rollback](OPERATIONS.md): how to change the version of a running broker or cluster, and how to go back.
- [What an update from version 0.1.0 changes](UPDATING.md): what can keep a broker from starting, and what programs and scripts may trip over.
- [Monitoring](MONITORING.md): the dashboard, the alerts, and what to look at.
- [Metrics](METRICS.md): every metric and every line of the log.
- [Clusters](CLUSTER.md): three or five brokers with the same messages: how to start them, what is safe, and what happens when one is gone.
- [Links](LINKS.md): copies of streams at another broker, for example from many sites to a data center.
- [Recovery and backup](RECOVERY.md): what a broker does with unfinished and damaged files, and how to make and restore a backup.
- [Compaction](COMPACTION.md): how to keep only the newest message of each key.
- [Tiered storage](TIERED_STORAGE.md): finished segments in an object store. So far, only the storage library can do this.
- [Tuning for small devices](EDGE_TUNING.md): which settings help with little memory, slow flash, or a weak processor.

### Security

- [Threat model](THREAT_MODEL.md): who could attack a broker and how, what it does against that, and what is left open.
- [Logins and tenants](AUTHENTICATION.md): how clients log in, what they may do then, and the limits of a tenant.
- [Encrypted connections](TRANSPORT.md): TLS 1.3 and client certificates, and which addresses a broker refuses without them.
- [Encryption at rest](AT_REST_ENCRYPTION.md): encrypted messages on the disk.
- [Secrets](SECRETS.md): where secrets come from, how they stay out of logs, and the audit log.

### How it works

- [Durability](DURABILITY.md): what a confirmation means, and the levels that promise less.
- [The log and its files](WAL.md): how messages get to the disk, which files there are, and what happens when the disk is full.
- [Invariants and glossary](INVARIANTS.md): what always has to be true, and what the words mean.
- [Contracts](CONTRACTS.md): the layout of files, frames, settings and reports, byte by byte.
- [Compatibility](COMPATIBILITY.md): what may change between versions. The [version registry](compat/versions.md) has every number of a version.
- [Loss report](schemas/loss-report.v1.md): the format of the report about lost messages.
- [Backpressure](BACKPRESSURE.md): what the broker refuses when too much comes at once.
- [Flow control](FLOW_CONTROL.md): how a consumer says how much it can take.
- [Dictionaries](DICTIONARY_LIFECYCLE.md): better compression of small messages, in builds with the `zstd` feature.
- [Preallocation](PREALLOCATION.md): how a segment gets its space on each system, and why no segment is used twice.
- [Limits of small devices](EDGE_CONSTRAINTS.md) and [their memory](RAM_BUDGET.md): what the design does about each limit, and where the memory goes.

### Decisions, risks and measurements

- [Architecture decisions](adr/README.md), with an [index](adr/INDEX.md) of all of them.
- [Prior art](PRIOR_ART.md) and [the way IronBus writes to the disk](PRIOR_ART_AND_IO_STANCE.md): what other brokers do, and what IronBus took from them.
- [Risk register](RISK_REGISTER.md) and [failure modes](FMEA.md): what can go wrong, how it is noticed, and what is done about it.
- [Service-level objectives](SLO.md), [how to measure on small devices](EDGE_RUN_DISCIPLINE.md), and [the comparison with other brokers](BASELINE_RIG.md): the targets for speed, and how to check them.
- [Performance ledger](PERF_LEDGER.md) and [measured results](BENCHMARKS.md): what was tried to make it faster, and what came of it.
- [Acceptance test](ACCEPTANCE.md): one run from the installation over a power loss to an upgrade, before a release.

## Diagrams

These diagrams show the first design, from June 2026. Parts of it have changed since, for example the recovery (03) and the
commands (07). Where a diagram and a guide differ, the guide is right.

| # | Diagram | What it shows | Primary issues |
| --- | --- | --- | --- |
| 01 | [System architecture](diagrams/01-architecture.pdf) | The broker, clients, and on-disk data directory, and how a record flows from producer to durable log to consumers | #1, #4 |
| 02 | [Publish data path](diagrams/02-publish-path.pdf) | The eight steps of a publish and the durability boundary (ack only after the covering fdatasync) | #6 |
| 03 | [Crash recovery flow](diagrams/03-recovery-flow.pdf) | Longest-valid-prefix startup recovery, torn-tail truncation, corruption skip, and the bounded-loss freeze | #7, #8 |
| 04 | [On-disk record and segment layout](diagrams/04-record-layout.pdf) | The frozen v1 byte format: record frame (36-byte header), trailer, segment header and footer | #5 |
| 05 | [Consumer delivery state machine](diagrams/05-consumer-state-machine.pdf) | Message states under at-least-once leases: available, in-flight, acked, redelivery, DLQ, parked | #9 |
| 06 | [WAL and segment lifecycle](diagrams/06-wal-segment-lifecycle.pdf) | How the log-is-WAL files are sealed, retained, and retired, and which background actor owns each step | #135, #4, #7, #13, #10 |
| 07 | [CLI command tree](diagrams/07-cli-command-tree.pdf) | The full command surface of the single binary, color-coded by online versus offline | #136, #15 |
| 08 | [Contract models](diagrams/08-contract-models-er.pdf) | The on-disk, wire, config, runtime, and report schemas and their relationships | #137, #5, #11 |

Each diagram has a Graphviz source (`.dot`) next to the `.pdf`. This makes all PDFs again:

```sh
cd docs/diagrams
for f in *.dot; do dot -Tpdf "$f" -o "${f%.dot}.pdf"; done
```
