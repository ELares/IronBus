<!-- SPDX-License-Identifier: MIT OR Apache-2.0 -->
# IronBus CLI reference map

This is the exhaustive command-surface reference for the `ironbus` binary: every
subcommand, every flag with its type, default, and unit, every exit code, and which
verbs run **online** (connect to a broker) versus **offline** (read a data directory
directly). It is derived from and cross-checked against the CLI source,
[`crates/ironbus-cli/src/main.rs`](../crates/ironbus-cli/src/main.rs); the code is
canonical, so every default below cites the `DEFAULT_*` constant it comes from.

This document is the flag-and-exit-code map. For the worked examples, the narrative
walkthrough (durability, restart-and-resume, consumer groups, health endpoints), and the
end-to-end demo, see the prose guide [`USAGE.md`](USAGE.md). The two are complementary:
USAGE.md tells you how to use the binary, this file is the complete table of what every
flag and code does.

> Scope: what the `ironbus` binary does today. `ironbus help` lists the commands, and `ironbus help <command>`
> explains one of them in a few words, with all its flags. Tests compare these pages with what the program
> accepts, and the settings of `serve` with the tables below.

## Command summary

| Subcommand | Mode | Platform | What it does |
|------------|------|----------|--------------|
| `serve` | online (runs the broker) | Unix only in v1 | Open the on-disk log under `--data-dir` (or, with the opt-in `--storage memory`, an ephemeral in-memory log, #443) and serve the wire protocol on `--addr`. |
| `config validate` | offline (no broker) | any | Parse + fully validate a serve config (from the same flags / env / `--config` file `serve` reads) and report ok/errors WITHOUT starting the broker (#637). What a start would warn about is on stderr. Exit 0 valid, frozen nonzero usage code invalid. Same validator as `serve --check-only`. |
| `passwd` | neither (the `--auth-config` file) | Unix only in v1 | Create, change or remove a user who can log in. The broker reads the file at its next start. (#631) |
| `pub` | online (connects) | any | Append one message and print its durable offset. |
| `sub` | online (connects) | any | Fetch up to a credit of messages, print each, optionally dispose of the batch. |
| `cumulative-ack` | online (connects) | any | Commit a BROADCAST group's cursor up to (exclusive) `--up-to` in one move (ack-all-up-to-offset, #288). |
| `link` | online (connects to two brokers) | any | [Copy streams](LINKS.md) from one broker to another, and go on with each new message. |
| `cluster remove` | online (connects) | any | Take a broker out of its [cluster](CLUSTER.md) for good. |
| `peek` | offline (reads `--data-dir`) | Unix only in v1 | Show some messages of a stream, one per line, from a stopped broker's data directory. |
| `dump` | offline (reads `--data-dir`) | Unix only in v1 | Show all messages of a stream, one per line (or, with `--dlq`, its dead letters). |
| `scrub` | offline (reads `--data-dir`) | Unix only in v1 | Strictly read-only full integrity scan: report every corruption / torn-tail / checksum issue (the plan). Never writes. |
| `verify` | offline (reads `--data-dir`) | Unix only in v1 | Check everything a broker has stored: messages, positions of groups, bindings of subjects, dead letters, and the version of the format. Never writes. (#601) |
| `repair` | offline (reads `--data-dir`) | Unix only in v1 | Default the same read-only plan as `scrub`; `--apply` quarantines and truncates under the exclusive lock (recovery made explicit). |
| `backup` | OFFLINE (reads `--data-dir`, writes `--out`) | Unix only in v1 | Point-consistent snapshot of the log + cursors + DLQ into a backup directory tree (`MANIFEST` + `data/` copy + per-file CRC32C), under the exclusive lock on the source (exit 5 if a broker is running). (#607) |
| `restore` | OFFLINE (reads `--from`, writes `--data-dir`) | Unix only in v1 | Validate a backup WHOLE (version + every file's CRC) and materialize a data dir from it, fail-closed. Refuses a corrupt/wrong-version backup (nothing written) and a non-empty target without `--force`. A restored dir passes `verify`. (#607) |
| `migrate` | offline (reads `--data-dir`) | Unix only in v1 | Say whether this version can read the data directory, before an update: it looks at the header of every segment of every stream. All versions so far have the same format. (#104, #562) |
| `admin` | online (polls `/admin`) | any | Print the segments of the default stream of a running broker, and where each group of every stream is. (#99) |
| `admin consumer-reset` | OFFLINE MUTATING (reads + rewrites `--data-dir`) | Unix only in v1 | Another name for `group reset`. (#299) |
| `admin dlq-redrive` | OFFLINE MUTATING (reads + rewrites `--data-dir`) | Unix only in v1 | Another name for `dlq redrive`. (#299) |
| `group ls` / `group info <name>` | OFFLINE read-only (reads `--data-dir`) | Unix only in v1 | List the work-groups of every stream with their committed offset, their lag, and whether the offset is in range / those of one name. No lock. (#586) |
| `group reset <name> --to <…>` | OFFLINE MUTATING | Unix only in v1 | Move a work-group to an offset, or to the beginning or end of the stream. Under the exclusive lock. (#586) |
| `group purge <name>` / `group rm <name>` | OFFLINE MUTATING | Unix only in v1 | DROP a work-group: its position and its delivery counts. DESTRUCTIVE: requires `--force` (or `--yes`). Under the exclusive lock. (#586) |
| `stream ls` / `stream info <name>` | OFFLINE read-only | Unix only in v1 | List which messages every stream has, or each of its partitions or levels, and which subjects are bound to it / those of one stream. No lock. (#586) |
| `stream create <name>` | online (connects), or OFFLINE MUTATING with `--data-dir` | online any; OFFLINE Unix only in v1 | Create a stream, also with partitions or priority levels (idempotent). Offline under the exclusive lock. (#586) |
| `stream bind <subject> <stream>` / `stream unbind <subject> <stream>` | OFFLINE MUTATING | Unix only in v1 | Bind a subject to a stream, which is created if there is none / take that back. Under the exclusive lock. (#586) |
| `stream purge <name>` | OFFLINE MUTATING | Unix only in v1 | DROP the messages of a stream. DESTRUCTIVE: requires `--force` (or `--yes`). Under the exclusive lock. (#586) |
| `stream rm <name>` | OFFLINE MUTATING | Unix only in v1 | REMOVE a stream with its messages, its dead letters, and the positions of its groups. DESTRUCTIVE: requires `--force` (or `--yes`). Under the exclusive lock. (#586) |
| `dlq ls` | OFFLINE read-only | Unix only in v1 | Count the dead letters of every stream, by group, and say how many were not put back yet. No lock. (#595) |
| `dlq peek` | OFFLINE read-only | Unix only in v1 | Show the dead letters of a stream, one per line, as `dump --dlq` does. No lock. (#595) |
| `dlq redrive` | OFFLINE MUTATING | Unix only in v1 | Put the dead letters of a stream back into it. Can be repeated: another run only takes those that are new. Under the exclusive lock. (#595) |
| `dlq purge` | OFFLINE MUTATING | Unix only in v1 | DELETE the dead letters of a stream, also if they cannot be read. DESTRUCTIVE: requires `--force` (or `--yes`). Under the exclusive lock. (#595) |
| `context` | neither (a file of the user) | any | Save how to reach a broker under a name: its address, a login, TLS. `context use <name>` chooses one for the online commands. (#581) |
| `top` | LIVE (polls `/admin`) or OFFLINE (reads `--data-dir`) | LIVE any; OFFLINE Unix only in v1 | Strictly read-only status view. LIVE polls the broker's `/admin` v1 JSON; OFFLINE renders only the file-derived panels behind a mandatory banner. |
| `report <subject>` | online (polls `/metrics`) | any | Print the `groups`, `streams`, `storage`, `recovery` or `connections` of a running broker as a table. (#589) |
| `server <verb>` | online (health endpoints) | any | Ask a running broker how it is: `info`, `healthz`, `ready`, or `check` for monitoring like Nagios. (#592) |
| `bench` | online (starts its own broker, or `--addr`) | Unix only in v1 | Measure how many messages go through a broker in a second, and how long they take. (#94) |
| `dev` | online (runs the broker) | Unix only in v1 | Start a broker to try things out, with a stream to look at. It deletes its files at the end. (#796) |
| `upgrade` / `rollback` / `record-start` | neither (the program itself) | Unix only in v1 | Put a new version in the place of the old one, take the old one back, and count failed starts ([DISTRIBUTION.md](DISTRIBUTION.md)). |
| `dict train` / `dict install` / `dict ls` | offline | Unix only in v1 | Dictionaries for zstd, in builds with the `zstd` feature. No broker compresses with them yet ([DICTIONARY_LIFECYCLE.md](DICTIONARY_LIFECYCLE.md), #1459). |
| `completion <shell>` / `cheat` | neither | any | Print a script that completes commands, flags and their values (such as names of files) in `bash`, `zsh` or `fish` / examples of the most common commands. (#598) |
| `help` / `--help` / `-h` | neither | any | List all commands. `help <command>` and `<command> --help` explain one of them with all its flags, and `help serve` has all settings of the broker. |
| `version` / `--version` / `-V` | neither | any | Print a single `ironbus <version>` line. |

A subcommand is required; an unknown subcommand or a missing one is a usage error
(exit 1). Like all of them, it prints what is wrong and where to look, on stderr. `serve`, `peek`, `dump`, `scrub`, and `repair` are Unix only in v1 because the
on-disk storage uses positioned IO the Windows path does not yet implement; on a non-Unix
host they fail with exit 70. `pub` and `sub` are thin wrappers over `ironbus-client` and run
anywhere.

## Online versus offline

- **Online** verbs (`serve`, `pub`, `sub`) speak the length-framed TCP wire protocol on
  `--addr` (default `127.0.0.1:7777`, loopback only). `pub` and `sub` connect to a
  running broker; `serve` IS the broker. If the broker cannot be reached, an online verb
  exits 5 (unreachable).
- **Offline** verbs (`peek`, `dump`, `scrub`, `verify`, `repair`, `backup`, `restore`, `group`, `stream`,
  `dlq`) read the data directory themselves, with NO server running. They show what the broker would find at
  its next start: damaged messages are left out, and the ones after them are still there. Only the log of
  `--storage-mode shared-wal` ends at the first damage. What is missing is reported, never hidden. Those that
  only look never change the directory, and do not need the right to write to it. So they also work in a
  snapshot of the disk of a running broker that is mounted read-only. The others change it under its
  exclusive lock. In the data directory of a broker of a cluster, these commands can only look
  ([CLUSTER.md](CLUSTER.md#the-data-directory)). `stream create` can also ask a running broker.
- **Dual-mode**: `top` is BOTH. Its LIVE mode is an `/admin` HTTP client (any platform); its
  OFFLINE mode is a pure file-derived reader (Unix only in v1). Which mode runs is chosen by the
  flag (`--addr`/`--health-addr` vs `--data-dir`), and a mandatory banner names the active mode so
  the two are never confused.

### Logging in

`pub`, `sub`, `cumulative-ack`, `stream create`, `cluster remove` and `bench --addr` can log in at a broker that has an
[identity table](AUTHENTICATION.md). A login is either a token, or a user with a password:

| Flag | Environment variable | Meaning |
|------|----------------------|---------|
| `--token-file <path>` | `IRONBUS_TOKEN_FILE` | The file that the token is in. |
| `--user <name>` | `IRONBUS_USER` | The username. |
| `--password-file <path>` | `IRONBUS_PASSWORD_FILE` | The file that the password is in. |

The first of these that has a login counts, as a whole:

1. The flags.
2. The environment variables.
3. The [current context](#context-any-platform). Its secret only goes to the address of that context (to the default
   one if it has none), so a command with another `--addr` has to bring a login of its own.

The flags and variables only name the file. Other users of the computer can see the command line of a
program, so the secret itself does not belong there. On Unix, the file must be readable by its owner only
(`chmod 0600`), or [belong to root and be readable for a group](SECRETS.md#the-fail-closed-permission-check-strictmodes).
A line end at the end of the file is not a part of the secret. The path `-` stands for
stdin; `pub` then needs its payload as an argument.

If the broker refuses, the command ends with exit 70 and says whether the broker wants a login, does not
accept this one, or does not let it do what the command asked for.

**Without TLS, everybody who can read the traffic can read the login, too.** See
[TRANSPORT.md](TRANSPORT.md) for what TLS needs.

### The key for encrypted messages (#780)

If a broker encrypts its messages ([AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md)), the offline verbs that read or
write some take the key as `serve` does: `--encryption-key-file <file>`, or `IRONBUS_ENCRYPTION_KEY_FILE` without the
flag. The number of the key is in the data directory, so nobody has to give it. These verbs are `peek`, `dump`,
`verify`, `repair`, `dlq` and `admin dlq-redrive`, `stream ls`, `info`, `create` and `bind`, and `group ls`, `info`
and `reset` with `admin consumer-reset`. [Some of them](AT_REST_ENCRYPTION.md#commands-for-a-stopped-broker) also work
without it.

A missing key, another one than that of the broker, or a file that others have access to is exit `1`. Builds without
the feature `encryption` refuse the flag.

### Memory-mode brokers and the offline verbs (#443, #444)

A broker run with `serve --storage memory` keeps NO on-disk state: when it exits (cleanly or by
crash), it leaves NO data directory behind, so there is nothing for `peek`, `dump`, `scrub`,
`repair`, `admin consumer-reset`, `admin dlq-redrive`, `migrate`, or `top --data-dir` to inspect,
ever. The LIVE surfaces are the ONLY introspection story for a memory-mode broker: `/healthz`,
`/readyz`, `/metrics`, `/admin` (with `--enable-admin`), and `ironbus top --addr` all work
unchanged while it runs, and nothing works after it stops. The offline mutating verbs have no
memory-mode counterpart either: there is no stopped-broker state to reset or redrive (an
operator who needs a post-mortem or an offline mutation needs the disk backend, on tmpfs if
flash wear is the concern; see [`EDGE_TUNING.md`](EDGE_TUNING.md)).

`--storage` itself is a `serve`-only flag. Every offline verb's strict parser rejects it as an
unknown flag (a usage error, exit 1, before touching the filesystem), so `peek --storage memory`
can never be mistaken for a working invocation; this rejection is pinned by a test. The offline
verbs read none of the environment variables of `serve` but `IRONBUS_ENCRYPTION_KEY_FILE`, so an
`IRONBUS_STORAGE=memory` in a unit env file cannot leak into them. The residual confusion case is honest and unchanged: pointing an offline
verb's `--data-dir` at a directory that does not exist (for example, because the broker that
"owned" it was a memory broker and never created one) is the ordinary exit 2 not-found.

## `serve` (online; Unix only in v1)

Starts the broker: opens (creating if absent) the durable log under `--data-dir`, binds
the wire protocol on `--addr`, optionally binds the health endpoints on `--health-addr`,
and runs until signalled. SIGINT or SIGTERM triggers a graceful stop: the serve
loop stops accepting, flushes every work-group's committed cursor, and exits 0. The
[log](METRICS.md#logs) says which signal it was, and ends with `the broker has stopped`. SIGHUP does
not stop the broker: it [reads the config file again](CONFIG.md#what-a-reload-does).

`--data-dir` is REQUIRED under the default `--storage disk`; omitting it is a usage error.
Under the opt-in `--storage memory` (#443) the rule inverts: `--data-dir` must be ABSENT
(see the memory-mode notes below). `serve` takes no positional arguments. All numeric flags
reject a non-numeric value as a usage error before the broker opens.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--data-dir <dir>` | path | required (no default) | path | The directory holding the segmented log, the cursor checkpoints, and the `dlq/` sink. |
| `--config <path>` | path | none (no file) | path | Load a TOML configuration FILE (#382). Its variable is `IRONBUS_CONFIG_FILE`. It slots BETWEEN env and default, so the precedence is **flag > env > FILE > default**: a file key beats the compiled default, but an env var or a flag still overrides it. The file is whole-read, parsed (the pure-Rust `toml` crate), and STRICTLY validated before the broker opens: an unknown key is a fatal usage error with a did-you-mean (downgradable with `--allow-unknown-config`), a broken file fails with the path + line/column, durations use `{ms,s,m,h,d}` and byte sizes the binary `{B,KiB,MiB,GiB,TiB}` (unit required, decimal-SI rejected), and the coupled-set rules are checked as a whole. [CONFIG.md](CONFIG.md#3-the-full-typed-knob-table) has all keys, and says which settings have none. |
| `--allow-unknown-config` | bool flag | off | n/a | Downgrade an UNKNOWN config-FILE key from a fatal error to a warning (for a staged upgrade). The unknown key is logged and ignored, never wired into a knob. Has no effect without a file. |
| `--profile <edge-tiny\|balanced\|throughput>` | enum | `balanced` (the compiled `DEFAULT_*` set, `PROFILE_SCHEMA_VERSION`) | n/a | Select a compiled-in, versioned tuning PROFILE (#87): a coherent group of knobs (`--max-segment-bytes`, `--consumer-credit`, `--consumer-credit-bytes`, `--max-connections`, `--max-groups`, `--max-in-flight`, `--disk-full-policy`, `--checkpoint-interval`, `--visibility-timeout-ms`, `--max-deliver`) set in one move. Applied FIRST, then any explicit env var or flag overrides an individual knob, so the precedence is **profile < env < flag**. `balanced` IS the shipped default set (so it is byte-identical to passing no profile); `edge-tiny` is the small-RAM, flash-gentle edge preset (8 MiB segments, 8 / 256 KiB credits, 32 connections, `drop-new`); `throughput` widens every buffer for a multi-core hub (256 MiB segments, 512 / 64 MiB credits, 1024 connections, `drop-oldest`). A profile NEVER sets `--data-dir` or any network/TLS key. An unknown name is a usage error. The exact per-profile values are frozen in `docs/CONFIG.md` section 6. |
| `--addr <host:port>` | string | `127.0.0.1:7777` (`DEFAULT_ADDR`) | host:port | The wire-protocol listen address (loopback only by default). |
| `--max-connections <n>` | usize | `256` (`DEFAULT_MAX_CONNECTIONS`) | count | Connection cap, so a flood cannot spawn unbounded threads. Must be at least 1. Once a connection was refused because of it, clients that do nothing make room ([CONTRACTS.md](CONTRACTS.md#how-long-a-client-can-be-silent)). |
| `--checkpoint-interval <n>` | u64 | `1024` (`DEFAULT_CHECKPOINT_INTERVAL`) | messages | At most this many messages may be redelivered after an abrupt crash; the cursor also flushes on a clean disconnect. |
| `--max-deliver <n>` | u32 | `5` (`DEFAULT_MAX_DELIVER`) | attempts | Delivery attempts before a poison message is dead-lettered. `0` and `4294967295` both mean unlimited, allowed ONLY with `--allow-unlimited-deliver`, else a usage error. |
| `--allow-unlimited-deliver` | flag (no value) | off (false) | n/a | Permit `--max-deliver 0` (or the u32 max), unlimited delivery. Prints a startup WARN: a poison payload can then redeliver forever and is never dead-lettered. |
| `--backoff-ms <ms,ms,...>` | comma-separated u64 list | built-in schedule `100,500,2000,10000,30000` (`DEFAULT_NACK_BACKOFF_NANOS`) | milliseconds | Escalating per-attempt nack/redelivery delay, indexed by attempt and clamped to the last entry, applied when a nack carries no explicit delay. A single `0` disables backoff (retry as soon as the visibility timeout allows). An empty list or a non-numeric element is a usage error. |
| `--max-in-flight <n>` | u32 | `1024` (`DEFAULT_MAX_IN_FLIGHT`) | messages | The per-GROUP max-ack-pending window: at most this many messages leased above the committed cursor at once. Must be at least 1. |
| `--consumer-credit <n>` | u32 | `2048` (`DEFAULT_CONSUMER_CREDIT`, aliased to `ironbus_server::engine::DEFAULT_CONSUMER_CREDIT`, the Kafka-class auto-tune CEILING) | messages | The per-CONNECTION un-acked credit CEILING (#552). The window AUTO-TUNES: it starts at a 64-message floor and grows toward this ceiling as the consumer keeps draining (a TCP-congestion-style AIMD), so a fast/loopback consumer is not pinned at 64/RTT, then backs off under backpressure. A fetch delivers `min(requested, current credit window, byte budget, group window)`, so one stuck consumer cannot drain a peer's budget. This ceiling is also the worst-case in-flight count the refuse-to-boot RAM guard charges. Must be at least 1; a value below 64 caps the auto-tune below the floor. |
| `--consumer-credit-bytes <n>` | u64 | `8388608` (8 MiB, `DEFAULT_CONSUMER_CREDIT_BYTES`, aliased to `ironbus_server::engine::DEFAULT_CONSUMER_CREDIT_BYTES`); `0` = unlimited | bytes | The per-CONNECTION un-acked BYTE budget (key + headers + payload), so a large-payload consumer cannot blow the RAM ceiling despite a small message count. Effective credit per fetch is `min(message credit, byte budget)`. NOT floored: a single message larger than the whole budget is still delivered when nothing is in flight (so it never wedges), but is otherwise blocked. |
| `--consume-longpoll-ms <n>` | u64 | `0` = off (`DEFAULT_CONSUME_LONGPOLL_MS`) | milliseconds | How long a `Flow` or a `Fetch` waits for a message if there is none (#1098). The consumer gets one as soon as it is published, is due, or comes back from another consumer, and does not have to ask again and again. A `Fetch` can say itself how long it waits (`expires`). Then this counts instead, up to 30 s, or up to this setting if it is more. With `no_wait`, a `Fetch` does not wait at all. A streaming consumer only waits if it says how long, with the same limit. While a request waits, the connection does nothing else. So the consumer has its answer earlier if it holds messages: at once if it has to settle one before it can get more (`--consumer-credit`, `--consumer-credit-bytes`, `--max-in-flight`), and otherwise while there is still time to settle them (`--visibility-timeout-ms`). Nor does it wait if the client has sent it together with earlier requests, because their answers would have to wait, too. A client may give up after a time limit of its own (the synchronous Rust client does after 30 s by default), so stay below that. |
| `--max-segment-bytes <n>` | u64 | `67108864` (64 MiB, `DEFAULT_MAX_SEGMENT_BYTES`) | bytes | The soft per-segment size cap. A quarter of `--max-total-bytes` applies if that is less. Must be at least `4096` (`MIN_MAX_SEGMENT_BYTES`); smaller caps make segments proliferate one record at a time. |
| `--max-total-bytes <bytes>` | u64 | `0` = unlimited (`DEFAULT_MAX_TOTAL_BYTES`) | bytes | The hard durable-log byte cap (the drop-new shed backstop). At or over it, a produce is rejected until retention has made room, so set one of its bounds too, unless `--disk-full-policy` is `drop-oldest`. Each stream, partition and priority level has a log of its own, to which this applies (a message without a key goes to a partition that has room, as long as there is one); with `--storage-mode shared-wal`, the named streams share one. With `--storage memory`, it is one limit for all messages together. |
| `--min-free-bytes <bytes>` | u64 | a twentieth of the disk, at most `67108864` (64 MiB) | bytes | How much of the disk stays free. The disk is full for a produce that needs some of it: it is refused with `at capacity`, unless `--disk-full-policy` is `drop-oldest` and old messages can make room. Consumers go on. `0` uses the disk up to the end ([CONFIG.md](CONFIG.md#min_free_bytes-leaves-some-of-the-disk-free)). |
| `--daily-write-budget-bytes <bytes>` | u64 | `0` = no limit | bytes | How much the broker may write to its disk on one day (UTC), for flash storage that wears out. Once it has written that much, it refuses new messages with `at capacity` until midnight, whatever `--disk-full-policy` says. Consumers go on, and nothing is deleted. At least `1048576` (1 MiB). A reload can change it. [EDGE_TUNING.md](EDGE_TUNING.md#a-budget-for-each-day-118) says how to calculate it. |
| `--max-retained-bytes <bytes>` | u64 | `0` = off (`DEFAULT_MAX_RETAINED_BYTES`) | bytes | Size-based retention: reap whole old fully-consumed sealed segments while the durable log exceeds this many record bytes. |
| `--max-age-ms <ms>` | u64 | `0` = off (`DEFAULT_MAX_AGE_MS`) | milliseconds | Age-based retention: reap a fully-consumed sealed segment whose newest record is older than this. The active segment is finished in time, so a message goes at most about an eighth of this time later than it could. |
| `--max-messages <n>` | u64 | `0` = off (`DEFAULT_MAX_MESSAGES`) | messages | Count-based retention: reap oldest fully-consumed sealed segments while the total durable record count exceeds this bound. |
| `--compact` | flag | off | | Only keep the last message of each key, and all messages without one ([COMPACTION.md](COMPACTION.md)). Refused together with `--encryption-key-file` and with `--cluster-id`. |
| `--max-groups <n>` | usize | `1024` (`DEFAULT_MAX_GROUPS`, aliased to `ironbus_server::engine::DEFAULT_MAX_GROUPS`); `0` = unlimited | count | Cap on live work-groups. A new NAMED group past the cap is rejected; the group without a name counts, but is never rejected. |
| `--group-expiry-ms <ms>` | u64 | `0` = never | ms | Removes a group that nobody has used for so long, with its position. Without this, the messages that such a group has not confirmed stay for good. At least `300000` (5 minutes). |
| `--group-idle-evict-ms <ms>` | u64 | `0` = never | ms | Takes a group out of memory that has confirmed everything and that nobody has used for so long. It keeps its position, and goes on there when somebody uses it. |
| `--max-streams <n>` | usize | `1024` (`DEFAULT_MAX_STREAMS`); `0` = unlimited | count | Cap on named streams. Each partition or priority lane counts as one. A new stream past the cap is rejected; the default stream is never counted. |
| `--max-open-streams <n>` | usize | `1024` (`DEFAULT_MAX_OPEN_STREAMS`); `0` = as many as there are files for | count | Cap on the streams without partitions that are open at the same time. The one that was not used for the longest time is closed, and opened again when it is used. The broker lowers this if it cannot open enough files ([CONFIG.md](CONFIG.md#open-files)). |
| `--ram-ceiling-bytes <n>` | u64 | `0` = unset (`DEFAULT_RAM_CEILING_BYTES`; the `edge-tiny` profile sets `67108864` = 64 MiB) | bytes | The refuse-to-boot RAM ceiling (#115, #19). `0` leaves the guard OFF and `ironbus_ram_headroom_bytes` reports the `-1` sentinel. When set, the broker REFUSES to start (usage error, exit 1, naming the overage) if the WORST-CASE bounded-buffer footprint the configured caps imply provably exceeds it, and the `ironbus_ram_headroom_bytes` gauge reports a real `ceiling - RSS` headroom. The worst case is provable from the CONFIG (`max_connections * consumer_credit_bytes` in-flight payloads, plus the per-group cursor/lease state and a fixed overhead), NOT a boot-time RSS reading (RSS at boot is near-zero and meaningless). With a ceiling below 512 MiB, the publishes that wait for the thread that writes the log take at most a 32nd of it together, instead of 16 MiB. See `docs/RAM_BUDGET.md` for the formula. |
| `--disk-full-policy <drop-new\|drop-oldest>` | enum | `drop-new` (`DEFAULT_DISK_FULL_POLICY`) | n/a | What happens to a produce for which its stream has no room, because it is at `--max-total-bytes` or the disk is full. `drop-new` sheds it (preserving older data); `drop-oldest` force-reaps the oldest sealed segments of the same log to make room, whether or not they have been read, then accepts it ([WAL.md](WAL.md#when-the-disk-itself-is-full) says when that does not help on a full disk). Any other value is a usage error. |
| `--durability-level <sync\|interval\|async\|none>` | enum | `sync` (`DEFAULT_DURABILITY_LEVEL`) | n/a | The DURABILITY LEVEL (#341, #379): how an ack relates to the covering `fdatasync`. `sync` (the default) acks ONLY after the covering `fdatasync` returns, so I2 holds and a power cut loses ZERO acknowledged records. The relaxed levels are STRICTLY OPT-IN, weaken I2, and only count for the default stream (all other streams always have `sync`): `interval` acks on the page-cache write and forces a sync on the flush window (bounded loss = the smaller of `--flush-interval-ms` and `--flush-max-bytes`); `async` acks on the page-cache write and syncs only opportunistically (a segment roll or clean shutdown), unbounded loss until then; `none` adds no periodic fsync at all (the largest loss window). `async` and `none` REFUSE to boot without `--async-loss-ack`. Any relaxed level logs a loud startup WARN that I2 is waived and the worst-case loss. Any other value is a usage error. |
| `--flush-interval-ms <n>` | u64 | `1000` (`DEFAULT_FLUSH_INTERVAL_MS`) | milliseconds | The `interval` level's TIME window: the most MONOTONIC-clock time an acked-but-unsynced record may sit before a forced `fdatasync`. `0` disables the time trigger (the byte budget alone forces the sync). Only consulted under `--durability-level interval`. |
| `--flush-max-bytes <n>` | u64 | `1048576` (1 MiB, `DEFAULT_FLUSH_MAX_BYTES`) | bytes | The `interval` level's BYTE budget: the most UNSYNCED record bytes that may accumulate before a forced `fdatasync`. `0` disables the byte trigger (the time window alone forces the sync). The EFFECTIVE worst-case loss bound is the smaller of the time and byte triggers. Only consulted under `--durability-level interval`. |
| `--async-loss-ack` | flag (no value) | off (false) | n/a | The explicit DATA-LOSS ACKNOWLEDGEMENT (#49, #379) that the unbounded-loss levels (`async`, `none`) require to boot: an `i-accept-acknowledged-data-loss`-style confirmation. Without it, `--durability-level async`/`none` is a fail-closed usage error (exit 1). `sync` and `interval` ignore it (`sync` is safe; `interval`'s loss is bounded by the operator-chosen window). |
| `--compression <none\|lz4>` | enum | `lz4` (`DEFAULT_COMPRESSION`) | n/a | How the broker compresses the payloads of new messages (#430), whatever stream they are for. A payload is stored as it is if it has less than 64 bytes or more than 8 MiB, if it would not get smaller, or if the producer has already compressed it. All limits in bytes count what is stored. A client that cannot read compressed messages gets them decompressed. |
| `--storage <disk\|memory>` | enum | `disk` (`DEFAULT_STORAGE`) | n/a | The storage BACKEND (#443). `disk` (the default) is the durable on-disk store rooted at `--data-dir`, byte-for-byte the historical broker. `memory` runs the SAME engine over an in-memory filesystem: NO files, NO fsync, and explicitly NO power-loss or restart durability (a clean stop or crash loses every acked message; a supervisor restart revives an EMPTY broker), for hot-path fan-out, spill-to-RAM buffering, and test rigs where flash wear or fsync latency is the binding constraint. `memory` REFUSES to boot without the dedicated `--ephemeral-loss-ack` consent flag (`--async-loss-ack` does NOT cover it: a relaxed fsync schedule on a durable store is a different loss contract), without an explicit `--max-total-bytes` above 0 (the RAM bound; the cap meters STORED, post-compression bytes), and with an explicit `--data-dir` (the broker keeps no on-disk state). The startup banner states the ephemeral contract and the materialized-config line says `storage=memory`. All streams share `--max-total-bytes`, and dead letters are not stored ([USAGE.md](USAGE.md#memory-mode---storage-memory)). Any other value is a usage error. |
| `--ephemeral-loss-ack` | flag (no value) | off (false) | n/a | The explicit EPHEMERAL-LOSS ACKNOWLEDGEMENT (#443) that `--storage memory` requires to boot: consent that a clean stop or crash loses EVERY acknowledged message. Distinct from `--async-loss-ack` (which consents to a relaxed fsync schedule on a DURABLE store); neither flag satisfies the other's gate. The env form is `IRONBUS_EPHEMERAL_LOSS_ACK` per the `IRONBUS_<FLAG>` grammar. Scripting note: detect an ephemeral broker by the `storage=memory` field on the materialized-config line, never by `data_dir=none` alone (a disk broker started with a literal relative directory named `none` emits the same `data_dir` token). |
| `--key-shared-group <name>` | string, REPEATABLE | none (empty) | n/a | Run the named competing group in `key_shared` ordering: a record's key routes to one live member, so same-key records keep order while the group drains in parallel across keys. Pass once per group; a group not named stays plain competing. |
| `--broadcast-group <name>` | string, REPEATABLE | none (empty) | n/a | Mark a NAMED group BROADCAST (#288): a group-of-one that sees every record in order, so it accepts the `cumulative-ack` verb. The group MUST be named: the DEFAULT/empty group (`--broadcast-group ""`) cannot be a broadcast group (its consumers never SUB a name, so the group-of-one subscriber cap could not bind it) and is rejected as a startup usage error. Mutually exclusive with `key_shared`. A broadcast group is enforced as a true group-of-one: it accepts AT MOST ONE active subscriber (a second concurrent SUB is rejected). Pass once per group; a group not named stays plain competing and rejects cumulative ack. An empty/bad name or the group cap is a startup usage error. |
| `--visibility-timeout-ms <n>` | u64 | `30000` (`DEFAULT_VISIBILITY_MS`) | milliseconds | How long a delivered message stays in flight before it may redeliver. Must be at least 1. The lease hard cap is the larger of 5 minutes (`DEFAULT_HARD_CAP_MS = 300000`) and this. |
| `--health-addr <host:port>` | string | off (not set) | host:port | If set, also serve `GET /healthz`, `/readyz`, and `/metrics` (and `/admin` with `--enable-admin`) on this HTTP port. Loopback by default; a non-loopback bind requires `--health-allow-public` (see below). |
| `--health-allow-public` | flag (no value) | off (false) | n/a | Acknowledge a NON-LOOPBACK `--health-addr` bind (#95). The health surface has no login and no encryption, also if clients need both, so by default a non-loopback bind refuses to start; this flag binds it anyway with a loud startup WARN. Loopback binds ignore this flag. Covers the health surface only; the wire `--addr` bind has no such override. |
| `--health-liveness-window-ms <n>` | u64 | `10000` (10 s, `DEFAULT_HEALTH_LIVENESS_WINDOW_MS`); `0` = disabled | milliseconds | The `/healthz` liveness HYSTERESIS WINDOW (#95): `/healthz` returns 503 only after the broker's accept loop has gone this long with no monotonic-clock progress tick, so a slow-but-progressing fsync never fails liveness and a healthy idle node stays 200. `0` disables the watchdog (static-200 `/healthz` while up). |
| `--actor-watchdog-bound-ms <ms>` | u64 | `30000` (30 s); `0` = off | ms | `/healthz` and `/readyz` fail if one step of the broker's work takes longer, for example because the disk hangs. |
| `--enable-admin` | flag (no value) | off (false) | n/a | Also answers `GET /admin` on the `--health-addr`, with the state of the streams and groups as JSON. `ironbus top` and `ironbus admin` need it. |
| `--enable-otlp-export` | flag (no value) | off (false) | n/a | Turn ON OTLP span export (#99, #352). Honored only when the broker is built with the non-default `otlp` Cargo feature; the DEFAULT shipped binary links no opentelemetry, so setting this on a default build logs a clear `WARN: ... built WITHOUT the otlp feature` line and export stays off. When built with `otlp` and set, a drain thread ships the bounded span queue to `--otlp-endpoint` over plaintext gRPC (no TLS), dropping-and-counting under backpressure so a slow collector never blocks a produce. |
| `--otlp-endpoint <url>` | string | `http://127.0.0.1:4317` (when export is on) | OTLP/gRPC URL | The OTLP collector endpoint the span exporter ships to (#352), e.g. `http://127.0.0.1:4317` (plaintext gRPC, the standard OTLP/gRPC port). Read only when `--enable-otlp-export` is set AND the `otlp` feature is built in. |
| `--otlp-sample-ratio <n>` | number | `1` (all) | 0 to 1 | For how many messages the broker sends spans, if they are not part of a trace yet. For those that are, their producer decides ([METRICS.md](METRICS.md#tracing-and-the-otlp-export-feature-gate-99-352)). |
| `--codel-target-ms <n>` | u64 | `0` (DISABLED, `DEFAULT_CODEL_TARGET_MS`) | milliseconds | The CoDel time-in-queue (sojourn) shedding TARGET (#68): the acceptable standing produce-admission latency before the load-shed begins. `0` (the default) DISABLES CoDel, so a zero-config broker is unchanged (byte-cap shed + consumer credit only). A non-zero value opts in (the RFC 8289 recommended value is 5 ms) and the engine CLAMPS it to `[1 ms, 1 s]`, never rejecting it. A sustained admission sojourn above it for one `--codel-interval-ms` window sheds NEW produces with `ERR_OVERLOADED` ("shed under load"); it NEVER drops an already-accepted record (I2 holds). |
| `--codel-interval-ms <n>` | u64 | `100` (`DEFAULT_CODEL_INTERVAL_MS`) | milliseconds | The CoDel INTERVAL (#68): the window the admission sojourn must stay above `--codel-target-ms` before shedding, and the base drop spacing. Clamped to `[20 ms, 10 s]`. Only consulted when `--codel-target-ms` is non-zero. |
| `--retry-budget-ratio-ppm <n>` | u64 | `0` (DISABLED) | parts per million | How many redeliveries there may be in relation to publishes before the broker defers them ([BACKPRESSURE.md](BACKPRESSURE.md#part-b-retry-budget-shedding-and-do-not-retry-signaling-69), #69). Ten a second are always allowed. All clients share one budget. `0` (the default) turns it off. The recommended value is 10% (`100000`). |
| `--retry-budget-window-ms <n>` | u64 | `60000` (60 s) | milliseconds | Over which time the publishes and redeliveries count for `--retry-budget-ratio-ppm`. It has no effect if that is `0`. |
| `--fire-and-forget-msg-rate <n>` | u64 | `0` (DISABLED) | messages/second | The fire-and-forget (un-credited) admission token bucket's MESSAGE rate (#69): caps the QoS-0-equivalent tier so it cannot bypass the consumer-credit brake or starve credited traffic. `0` (with the byte rate) DISABLES the bucket (the tier is ungoverned, as today). The doc default is `5000`. |
| `--fire-and-forget-byte-rate <n>` | u64 | `0` (DISABLED) | bytes/second | The fire-and-forget token bucket's BYTE rate (#69). `0` (with the message rate) disables the bucket. The doc default is `5242880` (5 MiB/s). |
| `--fire-and-forget-refill-ms <n>` | u64 | `100` | milliseconds | The fire-and-forget token bucket's refill granularity (#69): sizes the burst ceiling (`rate * refill_ms / 1000`). A message whose payload is longer than that is always dropped. |
| `--egress-limit <n>` | u32 | `0` = off (`DEFAULT_EGRESS_LIMIT`) | messages | Adapts how many messages one request gets to how fast consumers confirm them: between 4 and 128, beginning with this number (#69, #402). |
| `--wal-fsync-headroom-bytes <n>` | u64 | `0` (DISABLED, `DEFAULT_WAL_FSYNC_HEADROOM_BYTES`) | bytes | The fsync-HEADROOM admission credit (#378): the most un-fsynced (buffered-but-not-durable) record bytes the BUFFERED write frontier may run ahead of the DURABLE frontier. `0` (the default) DISABLES it (a zero-config broker is unchanged). When set, a new produce that would push the un-fsynced backlog past the headroom first forces a group-commit drain; under `--durability-level sync` the drain frees the headroom and the produce is admitted (THROTTLE, never loses), under a relaxed level the drain defers the fsync so the produce is SHED with `ERR_OVERLOADED` ("wal fsync headroom exhausted", bounding the loss window). It NEVER drops an already-accepted record (I2 holds) and never wedges on an oversized produce. Reuses the engine's `unsynced_bytes()` frontier (#341). It is only for the default stream: messages for named streams are always synced before they are confirmed, and `--sync-max-dirty-bytes` limits how many bytes of them wait for that. |
| `--drain-timeout-ms <n>` | u64 | `30000` (30 s, `DEFAULT_DRAIN_TIMEOUT_MS`); `0` = wait indefinitely | milliseconds | The graceful-shutdown DRAIN TIMEOUT (#637). On `SIGTERM`/`SIGINT` the broker FIRST flips `/readyz` to 503 (so an orchestrator stops routing new work to it), THEN drains in-flight work (flush the pending produce batch + checkpoint every group, the #195 path), and force-exits if the drain has not finished within this window — so a k8s-style `terminationGracePeriod` never hangs. A force-exit loses NO acked data (every ack was fsynced before its ack, I2); at most the final cursor checkpoint is skipped, so a restart may redeliver up to `--checkpoint-interval` of already-acked messages (the at-least-once contract). `0` waits indefinitely (the historical unbounded drain). |
| `--audit-log <stderr\|@path>` | string | off (no audit stream) | `stderr` or `@<path>` | The security AUDIT-EVENT stream sink (#635): where structured `authn_outcome` / `authz_denial` / `secret_permission_refusal` / `config_change` events are written. `stderr` writes to the broker's stderr log stream; `@<path>` appends to an owner-only (`0600`) audit file. Each event carries the identity NAME and the mechanism/scope/verb tags only — NEVER a credential (the emitter has no field for one). Off by default (a single relaxed counter bump, no formatting, no IO). A reference, never an inline secret. |
| `--links-file <file>` | path | none | a path | The streams that this broker copies from and to other brokers itself, in a file as for `ironbus link` ([LINKS.md](LINKS.md#a-broker-that-runs-its-links)). |
| `--log-level <level>` | enum | `info` | `off`, `error`, `warn`, `info`, `debug` or `trace` | The least severe events to log. The log goes to stderr, one JSON object per line ([METRICS.md](METRICS.md#logs)). The config-file key is `log_level` under `[observability]`, and SIGHUP applies a change to it. |
| `--damaged-segments <refuse\|accept>` | enum | `refuse` | `refuse` or `accept` | What to do at the start if messages in a finished segment are damaged (#1133). `refuse`: the broker does not start, says where the damage is, and changes no segment. If the damage is in a named stream, the broker starts without that stream. In a cluster, [another broker goes on](CLUSTER.md#damaged-files) first, whatever this says. `accept`: it gives the damaged messages up, reports them, copies their bytes to `quarantine/`, and keeps all others. The segment remembers that, so one start with `accept` is enough until more is damaged. What `accept` does not cover is in [RECOVERY.md section 3.6](RECOVERY.md#36-damage-in-a-finished-segment-when-the-broker-starts-1133). The config-file key is `damaged_segments` under `[storage]`. |
| `--check-only` | flag (no value) | off | n/a | VALIDATE the serve config (the same checks `serve` runs at startup: the storage/cluster interplay, the data-dir rule, the tuning ranges, and on Unix the fail-closed bind invariant + secret-file `StrictModes`) and exit WITHOUT binding, locking, or opening anything (#637). Exit 0 on valid (`ok: serve config is valid`), the frozen nonzero usage code on invalid. The in-process twin of `config validate`. |

#### Who can connect

| Flag | Default | Meaning |
|------|---------|---------|
| `--auth-config <file>` | none | The users, and what each of them may do ([AUTHENTICATION.md](AUTHENTICATION.md#the-identity-table)). `ironbus passwd` puts them there. Only its owner may be able to read the file. |
| `--tls-cert <file>` | none | The certificate of the broker (PEM). Clients then connect with TLS 1.3, and only so ([TRANSPORT.md](TRANSPORT.md#1-tls-13-transport)). Like the next two, only in builds with the `tls` feature, which the published binaries do not have. |
| `--tls-key <file>` | none | The private key for it (PEM). |
| `--tls-client-ca <file>` | none | Only lets in clients with a certificate from this authority. Needs `--tls-cert` and `--tls-key`. |
| `--insecure-plaintext-wire` | off | Allows clients to connect to an address that others can reach although nothing encrypts the messages and passwords ([TRANSPORT.md](TRANSPORT.md#2-the-bind-invariant)). |
| `--insecure-plaintext-peers` | off | The same for the connections between brokers. |
| `--max-preauth-connections <n>` | `128`; `0` = no limit | How many clients can be connected that have not logged in yet. This and the next two only count for an address that others can reach ([TRANSPORT.md](TRANSPORT.md#3-pre-authentication-dos-defenses)). |
| `--preauth-rate-per-ip <n>` | `10`; `0` = no limit | How many connections one computer can open in a second. It can open four times as many at once if it has not opened any for a while. |
| `--auth-failure-lockout <n>` | `5`; `0` = never | After so many failed logins within a minute, a computer is locked out for 5 minutes. |

#### What is written to the disk, and how

| Flag | Default | Meaning |
|------|---------|---------|
| `--storage-mode <per-stream\|shared-wal>` | `per-stream` | `shared-wal` keeps all named streams in one log, for very many small streams. They cannot have partitions, filters or streaming consumers then, and messages are deleted for all of them together. A data directory keeps its mode. |
| `--encryption-key-file <file>` | none | Encrypts the messages on the disk with the 32 bytes in this file ([AT_REST_ENCRYPTION.md](AT_REST_ENCRYPTION.md#switching-it-on)). Only in builds with the `encryption` feature. |
| `--encryption-key-id <n>` | none | Any number above 0 that stands for this key. Needed with `--encryption-key-file`. |
| `--io-mode <buffered\|direct\|auto>` | `buffered` | `direct` writes past the cache of the system, which can be faster on network disks; `auto` does so if it finds such a disk. Only on Linux, and not on Btrfs, ZFS or bcachefs. A confirmed message is just as safe. |
| `--sync-max-dirty-bytes <n>` | `16777216` (16 MiB); `0` = no limit | With `--durability-level sync`, publishers wait while so many bytes are on their way to the disk. The bytes for the default stream and those for all other streams are counted on their own. |
| `--tindex-stride-records <n>` | `1024` | The index for the search by time has one entry for so many messages. |
| `--no-zero-copy-sendfile` | off | Streaming consumers get what is on the disk without a copy in the memory of the broker. This turns that off. |
| `--min-splice-bytes <n>` | `65536` (64 KiB) | From how many bytes on they get it that way. |
| `--commit-gather-us <n>` | n/a | Has no effect any more. |
| `--append-shards <auto\|n>` | `1` | Has no effect yet. |

#### Messages that are late, repeated or in a transaction

| Flag | Default | Meaning |
|------|---------|---------|
| `--default-message-ttl-ms <ms>` | `0` = no limit | How long a message can wait for its consumers if it does not say so itself. |
| `--max-delay-ms <ms>` | `259200000` (3 days); `0` = no limit | How far in the future a message can be due. |
| `--dead-letter-exchange <name,...>` | `dlq` | Where dead letters go. Each of up to 16 places gets all of them. `dlq` is the usual one. |
| `--dead-letter-expired` | off | Messages whose time is over go there, too. Needs `--dead-letter-exchange`. |
| `--dedup-max-ids <n>` | `100000` | How many message ids of a producer the broker remembers. It does not store a message with one of them again. |
| `--dedup-window-ms <ms>` | `120000` (2 minutes) | For how long it remembers them. |
| `--dedup-max-producers <n>` | `4096` | How many producers it remembers for each stream, and four times as many for all streams together. |
| `--max-prepared <n>` | `65536` | How many transactions can be open. |
| `--max-prepared-bytes <n>` | `0` = no limit | How much memory their messages can take. |
| `--txn-timeout-ms <ms>` | `900000` (15 minutes); `0` = never | When a transaction is rolled back that nobody ends. |

#### Several brokers

These flags make a cluster of brokers that all have the same messages, see [CLUSTER.md](CLUSTER.md).

| Flag | Meaning |
|------|---------|
| `--cluster-id <n>` | The number of this broker in a cluster, from 1 on. |
| `--cluster-peer <n>=<host:port>` | A broker of the cluster and its address for the others. Once for each of them, this one included. |
| `--cluster-peer-client <n>=<host:port>` | The address of a broker for clients. Without it, that is the host in `--cluster-peer` with the port of the broker's own `--addr`. A client that has reached a broker that does not serve clients is told the right one. |
| `--cluster-listen <host:port>` | Where this broker listens for the others. Without it, that is its own address in `--cluster-peer`. It is needed if this is not an address of the computer itself, for example [in a container](CLUSTER.md#in-a-container). |
| `--cluster-secret-file <file>` | The secret that all of them have ([TRANSPORT.md](TRANSPORT.md#25-the-port-for-the-other-brokers-of-a-cluster)). |
| `--cluster-join` | For the first start of a broker in a cluster that is there already, with an empty data directory. It gets everything from the others. It is [one more](CLUSTER.md#adding-a-broker) of them, or has [lost its disk](CLUSTER.md#a-lost-disk). If all brokers are new, or if this one has its files, it changes nothing. |

### `serve` validation (each a usage error, exit 1)

- `--profile` must be `edge-tiny`, `balanced`, or `throughput`; any other value is a usage error
  naming the accepted profiles.
- `--max-connections` must be at least 1.
- `--max-deliver` must be at least 1 and below 4294967295 (both `0` and the u32 max mean
  unlimited; pass `--allow-unlimited-deliver` to enable it deliberately).
- `--max-in-flight` must be at least 1.
- `--consumer-credit` must be at least 1.
- `--max-segment-bytes` must be at least 4096.
- `--visibility-timeout-ms` must be at least 1.
- `--disk-full-policy` must be `drop-new` or `drop-oldest`.
- `--durability-level` must be `sync`, `interval`, `async`, or `none`. `async` and `none` REFUSE to
  boot without `--async-loss-ack` (the unbounded-loss safety gate, #49/#379): a fail-closed usage
  error naming the level, the waived I2 invariant, the worst-case loss, and the flag to set.
  `--durability-level interval` with BOTH `--flush-interval-ms` and `--flush-max-bytes` at `0` is a
  usage error (it would silently degrade to the unbounded `async` behavior without the
  acknowledgement); set at least one positive trigger.
- `--ram-ceiling-bytes`, when set (non-zero), must be at or above the WORST-CASE bounded-buffer
  footprint the configured caps imply, or the broker REFUSES to boot with a usage error that names
  the worst case, the ceiling, the overage, and the knobs to lower (`--max-connections`,
  `--consumer-credit-bytes`, `--consumer-credit`, `--max-groups`, `--max-in-flight`). `0` (the
  default for `balanced`/`throughput`) disables the guard; `edge-tiny`'s 64 MiB ceiling fits its
  caps (a blown-up override is what trips it). The check is provable from the config, never a live
  RSS reading. See `docs/RAM_BUDGET.md`.
- `--health-addr` that resolves to a NON-LOOPBACK address (including the wildcards `0.0.0.0` /
  `::`, or a hostname that resolves to a routable IP) is REFUSED unless `--health-allow-public` is
  also set: the health surface is unauthenticated and unencrypted, so a fail-closed startup error
  (naming the address) is the default rather than an accidental public metrics endpoint (#95). The
  classification is on the resolved address. A `--health-addr` that resolves to nothing is also a
  usage error.
- `--storage` must be `disk` or `memory`; an unknown value is a usage error naming its source (the
  flag, or the `IRONBUS_STORAGE` env var). `--storage memory` (#443) REFUSES to boot without the
  dedicated `--ephemeral-loss-ack` consent, with `--max-total-bytes` at `0` (unlimited), or with
  an explicit `--data-dir` (from the flag, the `IRONBUS_DATA_DIR` env var, or the
  `storage.data_dir` config-file key). All three refusals are fail-closed usage errors (exit 1)
  before any listener opens; the interplay of every other knob with memory mode is below.

### Memory mode (`--storage memory`): flag and config interplay (#443, #444)

The memory backend runs the SAME engine over an in-memory filesystem, so almost every knob keeps
its exact disk-mode meaning; the few that touch the filesystem boundary are decided explicitly
here. Each row below is a pinned decision, not an accident:

- `--data-dir` / `IRONBUS_DATA_DIR` / `storage.data_dir` (config file): REFUSED (usage error,
  exit 1). The broker keeps no on-disk state, so a given path would only LOOK durable. The
  config-file key flows through the same env mapping and is refused identically (pinned by a
  test). An empty `IRONBUS_DATA_DIR` counts as none, also if the config file names a directory:
  that is how to take back the one that the container image and the systemd unit set.
- `--max-total-bytes`: REQUIRED above `0`. On disk an unbounded log fills the SD card; in RAM it
  OOMs the device, so the cap (which meters STORED, post-compression bytes) is the RAM bound and
  `0` = unlimited is refused. On disk it is a limit for each stream. In memory it is one for all
  messages together, also those of open transactions.
- `--max-segment-bytes` (`storage.segment_size`): LEGAL, identical semantics. Segments roll in
  RAM exactly as they roll on disk; the active-segment working set it bounds is the same memory
  either way.
- `--max-retained-bytes` / `--max-age-ms` / `--max-messages` (retention): LEGAL, and MORE
  load-bearing, not less: a reaped segment frees RAM instead of disk, which is what keeps a
  long-running memory broker under its byte cap. They count per stream, as on disk. With
  `--max-retained-bytes`, messages that every group has confirmed also go when less than an eighth
  of the memory is free, and when `--max-open-streams` closes their stream.
- `--disk-full-policy`: LEGAL, similar semantics despite the name: at the byte cap `drop-new`
  sheds the produce, and `drop-oldest` deletes the oldest segment of the stream that has the most
  messages, which can be another stream, to admit it.
- `--min-free-bytes`: LEGAL, but without effect. It is about the free space of a disk.
- `--daily-write-budget-bytes`: LEGAL, but without effect, because nothing is written to a disk.
- `--checkpoint-interval` and `--group-idle-evict-ms`: LEGAL, but without effect. Group cursors,
  attempts counts, and redelivery semantics hold within the process lifetime. They are not written
  to the store as well, because no broker could ever read them there. For the same reason, there
  are no dead letters, no results of transactions and no subject bindings in the store.
- `--compact` (#337): LEGAL, allowed and documented rather than refused. Compaction rewrites
  sealed segments in RAM exactly as on disk; for a keyed changelog topic it genuinely RECLAIMS
  RAM under the byte cap, so refusing it would remove a real tool. For a non-keyed workload it
  is pointless (it only spends CPU), which is exactly as true on disk. While it writes a new
  segment, the store can take a quarter of `--max-total-bytes` more, but at most
  `--max-segment-bytes`, which counts for `--ram-ceiling-bytes`.
- `--durability-level` / `--flush-interval-ms` / `--flush-max-bytes` / `--async-loss-ack`: LEGAL
  but VACUOUS. There is no fsync on the in-memory filesystem, so every level yields the same
  RAM-only loss contract; the gates are still enforced uniformly (`async`/`none` still demand
  `--async-loss-ack`), because backend-conditional validation would let a script that flips
  `--storage` silently change what it is consenting to. Leave the default `sync`.
- `--ram-ceiling-bytes` (#115): COMPOSES. The refuse-to-boot guard also counts the store: that is
  `--max-total-bytes`, and a twentieth of it more (at least 128 KiB, at most 64 MiB) so that the
  broker can go on when the messages have taken all of theirs
  ([RAM_BUDGET.md](RAM_BUDGET.md#the-refuse-to-boot-ram-guard-the-worst-case-formula-it-enforces)).
- Everything else (`--addr`, connection/credit/group caps, delivery, dedup, backpressure,
  health/admin, `--compression`, `--profile`, `--config`): unchanged; none of it touches the
  filesystem boundary.

Memory mode skips the data-dir lifecycle below entirely: no directory is created, probed, or
locked. The single-broker exclusive lock exists to stop two brokers writing one directory; each
memory broker owns a private in-memory filesystem, so the only exclusivity that applies is the
`--addr` bind itself. After exit there is nothing to inspect offline (see "Memory-mode brokers
and the offline verbs" above).

### Environment-variable mapping and precedence (#89)

Most settings of `serve` can also come from an environment variable, so a systemd unit or a container
needs no file. Its name is `IRONBUS_` and the name of the flag in capitals, with `_` for each `-`:
`--max-total-bytes` is `IRONBUS_MAX_TOTAL_BYTES`.

- If a flag can be given several times, its variable has all values with commas between them:
  `IRONBUS_CLUSTER_PEER=1=10.0.0.1:7400,2=10.0.0.2:7400,3=10.0.0.3:7400`. With the flag, the variable does not
  count at all.
- The variable for `--config` is `IRONBUS_CONFIG_FILE`, because in `IRONBUS_CONFIG`, the other commands look for
  their [contexts](#context-any-platform).
- `--cluster-join` has no variable, because it is for one start only.

If a setting comes from several places, the first of these counts:

1. the flag
2. the environment variable
3. the [config file](CONFIG.md)
4. the `--profile`
5. the default

A flag that takes no value is on with `true` or `1`, and off with `false` or `0`. A value that is not
allowed is a usage error (exit 1) that names the flag, the variable, or the key in the file. A variable that
belongs to no setting is ignored, but a key in the file that does not is an error.

SIGHUP [reads the config file again](CONFIG.md#what-a-reload-does). The limits for retention, the policy for
a full disk and the log level change at once. Everything else needs a restart.

### `serve` data_dir lifecycle and the single-broker lock (#89)

On `serve`, before the broker opens:

- The `--data-dir` is **created (parents too, mode `0700`) if absent**, so a freshly
  flashed device provisions its queue with no manual `mkdir`.
- A path that **exists but is not a directory** (e.g. a regular file) is a usage error
  (exit 1) naming the path.
- The directory is **probe-write-and-fsync verified writable**; a read-only or unwritable
  mount is a fatal error (exit 70) naming the path, rather than a silent loss of durability.
  A full disk is none: the broker starts and serves its consumers
  ([WAL.md](WAL.md#when-the-disk-itself-is-full)).
- `serve` then takes an **exclusive advisory lock** (`flock(LOCK_EX|LOCK_NB)`) on a `LOCK`
  file in the data dir. A second `serve` on the SAME data dir **fails fast** (exit 70,
  "another ironbus broker is already running on `<dir>`") instead of opening a second writer
  to the one log, which would interleave appends and corrupt it. The lock is released by the
  OS when the process exits (clean shutdown or crash), so it never goes stale.

### `serve` output

On a successful bind it prints (to stdout):

```
ironbus listening on <addr>, data dir <dir>
```

or, under `--storage memory` (#443), the backend instead of a path that does not exist:

```
ironbus listening on <addr>, storage memory (ephemeral)
```

followed on EVERY memory-mode boot by the ephemeral-contract banner (its own line, mirroring
the loud I2-waived durability warning):

```
WARN: --storage memory: this broker is EPHEMERAL. Records live only in this process's RAM: NO files, NO fsync, NO power-loss or restart durability. ...
```

It also writes the MATERIALIZED-CONFIG line (#87) to stderr: one structured `key=value` line carrying
the active profile, the profile schema version, and every resolved tuning knob, so an
operator can see exactly what the broker is running (and a profile content change is
auditable across an upgrade):

```
materialized-config profile=<name> profile_schema_version=<n> addr=<addr> data_dir=<dir> max_connections=<n> max_segment_bytes=<n> ... enable_admin=<bool> ram_ceiling_bytes=<n>
```

The line has an ADDITIVE `storage=` field (#443), followed by later ones such as `log_level=`, `damaged_segments=`, `min_free_bytes=` (`auto` if it was not set) and, at the end, `version=` (what `ironbus version` says): `storage=disk` on the default
backend, `storage=memory` with `data_dir=none` in memory mode. A script detects an ephemeral
broker by `storage=memory`, never by `data_dir=none` alone (a disk broker started with a literal
relative directory named `none` emits the same `data_dir` token).

If `--health-addr` is set, it also prints:

```
ironbus health endpoints on <addr> (/healthz, /readyz, /metrics)
```

If unlimited delivery is enabled, it prints the startup warning:

```
WARN: --max-deliver is unlimited (--allow-unlimited-deliver): a poison message can redeliver forever and is never dead-lettered
```

If a NON-LOOPBACK health bind was acknowledged with `--health-allow-public`, it prints a loud
startup warning on every start (the surface is unauthenticated and unencrypted):

```
WARN: --health-allow-public: binding the UNAUTHENTICATED, UNENCRYPTED health surface to non-loopback <addr> ...
```

A non-loopback `--health-addr` WITHOUT `--health-allow-public` does not start: it prints a
fail-closed usage error naming the address and exits 1.

### `/healthz` liveness vs `/readyz` readiness (#95)

`/healthz` says whether the broker is alive. It answers 503 if

- the broker has not come to accepting connections for `--health-liveness-window-ms`,
- one step of its work takes longer than `--actor-watchdog-bound-ms`, for example because the disk hangs, or
- the thread that does this work has ended, although nobody stops the broker.

Times are measured on a clock that nobody can set. A broker that has nothing to do is alive, and so is one
that cannot write any more because the disk has reported an error.

`/readyz` says whether it can do its work. It answers 503 while the broker stops, if its work hangs or has
ended, as above, and once it cannot write any more; the text says why. Otherwise it is `ready`. The text goes
on with `, but ...` if a part of the broker does not work: streams that are not available because of damage,
or a disk that is full or almost full.

## `pub` (online; any platform)

Connects to the broker, publishes one message, and prints its offset. The broker only answers
when the message is on its disk, unless it has a relaxed `--durability-level`. The payload comes
from the single positional argument, or from stdin if the argument is omitted (an empty input
publishes an empty message, a valid record).

| Flag / argument | Value type | Default | Meaning |
|-----------------|-----------|---------|---------|
| `--addr <host:port>` | string | `127.0.0.1:7777` (`DEFAULT_ADDR`) | The broker address to connect to. |
| `--token-file`, `--user`, `--password-file` | string | none | See [Logging in](#logging-in). |
| `--stream <name>` | string | the default stream | Publish to this stream. The broker creates it if it is not there. |
| `--priority <n>` | 0 to 255 | `0` | The level of the message in a stream with priority levels. 0 is the lowest, and a number that is too high means the highest one. Other streams ignore it. Needs `--stream`. |
| `--subject <subject>` | string | none | The subject of the message. Without `--stream`, the message goes to the stream that the subject belongs to (`ironbus stream bind`, or `bind_subject` in a client). If there is no such stream, the exit code is 2. With `--stream`, the message goes to that stream, wherever the subject belongs. |
| `--key <key>` | string | empty | The record key (its bytes). |
| `--delay-ms <ms>` | u64 | `0` | No consumer group gets the message before this time is over. Those after it in the stream wait, too. The broker refuses more than its `--max-delay-ms`. |
| `--ttl-ms <ms>` | u64 | `0` = no limit | No consumer group gets the message any more after this time. If the broker has a shorter `--default-message-ttl-ms`, that counts. |
| `--` | separator | n/a | End of options: the remaining token is the payload, so a payload beginning with `--` can still be published. |
| `<payload>` | positional (at most one) | from stdin if omitted | The message payload. A second positional argument is a usage error. |

Output: the assigned durable offset, one line, base-10:

```
0
```

## `sub` (online; any platform)

Connects to the broker, joins a work-group, fetches up to `--max` messages, prints one line per
message, and applies at most one disposition to the batch. `sub` takes no positional arguments.

Without `--group`, it depends on the stream. The default stream has a group without a name, and that
is used. Other streams have none. There, the command reads with a group of its own, which starts with
the first message (or the next new one with `--only-new`) and is gone when the command ends. So this
only looks at the stream, and the dispositions make no sense then: with one of them, the command
needs `--group`. It also needs it for a stream with partitions or priority levels, because the broker
has no such temporary groups there.

For the cursor-advancing dispositions (`--ack`, `--term`) `sub` re-fetches across batches
until `--max` is reached or a batch is empty, so a `--max` larger than the per-connection
credit drains as slots free. For peek (no disposition) and `--nack`, it takes a single
window-bounded batch and stops (re-fetching would only re-serve the same records).

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--addr <host:port>` | string | `127.0.0.1:7777` (`DEFAULT_ADDR`) | host:port | The broker address. |
| `--token-file`, `--user`, `--password-file` | string | none | n/a | See [Logging in](#logging-in). |
| `--stream <name>` | string | the default stream | n/a | Read this stream. If there is none, the exit code is 2. |
| `--partition <n>` | u32 | none | n/a | Which partition to read, if the stream has some. The first one is 0. Needs `--stream`. |
| `--subject <pattern>` | string | none | n/a | Only the messages with such a subject, for example `orders.eu`, `orders.*` or `orders.>`, from the stream that they belong to. The pattern counts for the whole group: with `--group`, the group skips all other messages for good. Not with `--stream`. |
| `--group <name>` | string | see above | n/a | Consume as this named work-group. |
| `--only-new` | flag (no value) | off | n/a | If the group is not there yet, it starts with the messages that are published from now on, instead of the first one. |
| `--max <n>` | u64 | `10`, or no limit with `--follow` | messages | The total number of messages to fetch. |
| `--follow` | flag (no value) | off | n/a | Wait for new messages, and print them, too, until the command is stopped or has printed `--max`. A group that stays needs `--ack` or `--term` for that: otherwise, it would get the same messages again and again. |
| `--json` | flag (no value) | off | n/a | Print a JSON object on each line, see [below](#sub-output). |
| `--ack` | flag (no value) | (peek) | n/a | Disposition: commit each message; it never redelivers. |
| `--nack` | flag (no value) | (peek) | n/a | Disposition: requeue each message for redelivery (after `--delay-ms`, else the broker's backoff schedule). |
| `--term` | flag (no value) | (peek) | n/a | Disposition: drop each message without dead-lettering. |
| `--delay-ms <n>` | u64 | none (broker schedule) | milliseconds | Defer a `--nack` redelivery by this many milliseconds. Only valid with `--nack`; otherwise a usage error. |

At most one of `--ack` / `--nack` / `--term` may be given (a second is a usage error); if
none is given the disposition is peek (print only, the messages stay leased and redeliver
after the visibility timeout).

### `sub` output

One line per message, then a per-message disposition line (except for peek), then a final
count:

```
#<offset> gen=<generation> key=<key>[ subject=<subject>] payload=<payload>
```

where `gen` is the lease fencing token (carried back on the acknowledgement), and `subject` is
only there if the message was published with one. The disposition line is one of:

| Disposition | Line on success | Line when fenced (stale token) |
|-------------|-----------------|-------------------------------|
| `--ack` | `  ack committed` | `  ack fenced` |
| `--nack` | `  nack requeued` | `  nack fenced` |
| `--term` | `  term dropped` | `  term fenced` |

In-band advisories may also appear within a batch:

- Dead-letter: `dead-letter offset=<n> reason=max-deliver` (reason is `max-deliver` for
  reason code 0, otherwise `reserved`), for an offset the broker parked as poison.
- Truncation: `truncated: resumed at offset <n>, skipped <k> record(s)`, when the
  drop-oldest policy reaped a stuck consumer's records and its cursor was reset.

The final line is always:

```
fetched <n> message(s)
```

With `--json`, each of these lines is a JSON object, also with `--follow`:

```
{"offset":42,"gen":0,"ts_ms":1733512345678,"key":"k7","subject":"orders.eu","payload":"hello"}
{"settled":{"offset":42,"gen":0,"disposition":"ack","ack_status":"committed"}}
{"fetched":1}
```

A message has its fields. What it does not have is left out: `key`, `subject`, `headers`, and the times `due_at_ms` and
`expires_at_ms`. If a key, the headers or a payload are not text (UTF-8), the field is called `key_base64`, `headers_base64` or
`payload_base64`, and has them in base64. All other lines have one field that says what they are: `settled`, `fetched`,
`dead_letter` (with `offset` and `reason`), `truncated` (with `resumed_at` and `skipped`), and `unreadable`, for a message that
the command cannot decompress (with the fields of the message and a `reason`). So this prints only the payloads:

```sh
ironbus sub --stream orders --follow --json | jq -r '.payload // empty'
```

## `cumulative-ack` (online; any platform)

Sends a BROADCAST cumulative ack (ack-all-up-to-offset, #288), committing a broadcast
group's single cursor up to the EXCLUSIVE `--up-to` offset in one move. This is the safe
broadcast half of the `JetStream` `AckAll` verb: a broadcast group is a group-of-one that
sees every record in order, so committing past `--up-to` drops nothing. The server
HARD-REJECTS the verb for a competing or `key_shared` work-group (the cumulative-ack safety
trap), and rejects an `--up-to` past the durable head or below the earliest-retained offset;
a re-ack at or below the current commit is an idempotent no-op success.

A group is marked broadcast server-side with `serve --broadcast-group <name>`. The group must
be NAMED: the default/empty group cannot be a broadcast group (`--broadcast-group ""` is a
startup usage error), because its consumers never SUB a name and so the group-of-one
subscriber cap could never bind them.

| Flag | Type | Default | Notes |
|------|------|---------|-------|
| `--addr <host:port>` | string | `127.0.0.1:7777` | The broker to connect to. |
| `--token-file`, `--user`, `--password-file` | string | none | See [Logging in](#logging-in). |
| `--group <name>` | string | empty (default group) | The broadcast group to cumulative-ack. |
| `--up-to <offset>` | u64 | required | The EXCLUSIVE offset to commit the cursor up to (every offset strictly below it is acked). |

On success it prints one line:

```
cumulative ack committed group `<name>` up to offset <up_to>
```

(or `default group` for an empty `--group`). A server rejection (the group is not broadcast,
or `--up-to` is outside the retained window) is mapped to an internal error (exit 70) with
the broker's typed reason; an unreachable broker is exit 5; a missing `--up-to` is a usage
error (exit 1).

## `link` (online; any platform)

`ironbus link --file <file>` copies streams from one broker to another, and goes on with each new message until it is
stopped. The file says which streams, between which brokers, and how to log in there. [LINKS.md](LINKS.md) has everything
about it. A broker can do the same itself, with `serve --links-file <file>`.

| Flag | Meaning |
|------|---------|
| `--file <file>` | Required. The [file](LINKS.md#the-file) with the links. |
| `--once` | End as soon as nothing is left to copy. It also ends at the first error of each stream, instead of trying again. |
| `--check-only` | Copy nothing. Only read the file, and the secrets and certificates that it names. |

It prints a line for everything that happens, with the name of the link and the stream in front:

```
site-7, `orders`: copying from message 0 on
site-7, `orders`: the copy is complete (1200 messages copied)
site-7, `orders`: connecting to broker at hub.example.org:7777: io error: Connection refused (os error 111); trying again in 1 s
```

With `--once`, the exit code is that of the first error: `2` if the source has no such stream, `5` if a broker cannot be reached.
Without it, the command only ends by itself if there is something wrong with the file (`1`).

## `cluster remove` (online; any platform)

`ironbus cluster remove <number>` takes the broker with this `--cluster-id` out of its cluster for good, see
[Removing a broker](CLUSTER.md#removing-a-broker). It asks the broker that serves the clients, and finds that one by
itself if `--addr` has the addresses of several.

| Flag | Meaning |
|------|---------|
| `--addr <host:port>` | The address of a broker of the cluster, or several of them, separated by commas. The default is `127.0.0.1:7777`. |
| `--token-file`, `--user`, `--password-file` | See [Logging in](#logging-in). It has to be a user with the scope `admin` and without a tenant. |

It waits for the other brokers, but at most for about 10 seconds. When it ends with 0, nobody needs the broker or its files any
more. If the broker cannot be removed, or not yet, it says why and ends with 1. Until then, the broker is still needed, and the
command can be repeated. It ends with 5 if no broker serves clients.

## `context` (any platform)

Saves how to reach a broker under a name. Commands take from the current context what they are not told: the
address of a broker, a login, or a data directory. Flags count before it. A command that changes the files of
a broker never does so with the directory of a context; it needs `--data-dir`.

| Command | What it does |
|---------|--------------|
| `context create <name> [flags]` | Saves a context, in place of one with the same name. The first one becomes the current one, and so does any other with `--use`. |
| `context use <name>` | Makes it the current one. |
| `context list` / `context show [<name>]` / `context current` | Lists all / shows one (the current one without a name) / prints the name of the current one. No secret is ever printed. |
| `context rm <name>` | Removes it. |

| Flag of `create` | Meaning |
|------------------|---------|
| `--addr <host:port>` | The address of the broker, for `pub`, `sub`, `cumulative-ack`, `stream create` and `cluster remove`. |
| `--health-addr <host:port>` | The `--health-addr` of the broker, for `top`, `report`, `server` and `admin`. |
| `--token-file <path>`, or `--user <name>` with `--password-file <path>` | The login. The secret is read once and saved in the context. The path `-` is stdin. |
| `--token <t>` | The token itself. Prints a warning, because other users of the computer can see it. |
| `--tls-ca <path>` | Connect with TLS, and trust the certificates in this file. Needs a build with the `tls` feature. |
| `--tls-server-name <name>` | The name that the certificate of the broker must have, if it is not the host in the address. |
| `--tls-client-cert <path>` and `--tls-client-key <path>` | A client certificate. It is also the login if there is no other. |
| `--data-dir <dir>` | A data directory, for the commands that only look at one: `peek`, `dump`, `scrub`, `verify`, `group ls` and `group info`, `stream ls` and `stream info`, `dlq ls` and `dlq peek`, and `top` if the context has no `--health-addr`. |
| `--use` | Make it the current context. |

The contexts are in the file `$IRONBUS_CONFIG`, else `$XDG_CONFIG_HOME/ironbus/contexts.toml`, else
`$HOME/.config/ironbus/contexts.toml`. On Unix, only its owner can read it. Paths are saved in full, so a
context works in every folder.

## `peek` (offline; Unix only in v1)

Shows some messages of a stream from a stopped broker's data directory, with no
server running. `--data-dir` is REQUIRED. Takes no positional arguments.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--data-dir <dir>` | path | required | path | The data directory to read. |
| `--stream <name>` | string | the default stream | name | Which stream. If it has partitions or priority levels, their messages come one partition or level after the other. |
| `--partition <n>` | u32 | all of them | number | Only this partition or priority level. |
| `--from-offset <n>` (alias `--offset <n>`) | u64 | `0` | offset | Start showing records at this offset; earlier records are skipped. Each partition or level has offsets of its own. |
| `--limit <n>` | u64 | `10` (`DEFAULT_PEEK_LIMIT`) | records | The maximum number of records to show. |
| `--encryption-key-file <file>` | path | none | path | The key of the broker, if it encrypts the messages on the disk ([more](#the-key-for-encrypted-messages-780)). |
| `--json` | flag (no value) | off (human text) | n/a | Emit one JSON object per record (NDJSON) instead of the human line. |

## `dump` (offline; Unix only in v1)

Shows all messages of a stream from a data directory, one per line, with no server running.
With `--dlq` it instead streams the dead letters of a stream, which is the same as [`dlq peek`](#dlq-offline-unix-only-in-v1).
`--data-dir` is REQUIRED. Takes no positional arguments.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--data-dir <dir>` | path | required | path | The data directory to read. |
| `--stream <name>`, `--partition <n>`, `--from-offset <n>` (alias `--offset <n>`) | as for `peek` | the default stream, from the start | n/a | Which messages are meant. `--from-offset` is not valid with `--dlq`. |
| `--limit <n>` | u64 | none (all records) | records | The maximum number of records to show. Omitted, every record is streamed. |
| `--json` | flag (no value) | off (human text) | n/a | Emit NDJSON instead of the human line. |
| `--digests` | flag (no value) | off | n/a | Add lowercase `key_sha256` and `payload_sha256` for original key and decoded logical payload bytes. Requires `--json`; rejects `--raw` and `--dlq`. Decode failure or reported loss exits 3; discard partial output. |
| `--dlq` | flag (no value) | off | n/a | Show the dead letters of the stream instead of its messages. Without any, nothing is shown. |
| `--exchange <name>` | as for `dlq peek` | none | n/a | Which dead letters are meant. Only valid with `--dlq`. |
| `--raw` | flag (no value) | off | n/a | Show the on-disk frame rather than the decoded logical message: for a compressed record (#430), `bytes` is the STORED (descriptor + stream) length and no decode is attempted; for a raw-stored record it renders the same field set as the decoded form. Rejected with `--dlq`. |
| `--require-dict` | flag (no value) | off | n/a | Fail strictly (exit 3) on a record whose compression dictionary is missing, instead of degrading to `decoded:false`. The `lz4` path never references a dictionary (its `dict_id` is always 0), so this only trips on a `zstd`-build dictionary record whose sidecar is absent. Rejected with `--dlq`. |
| `--encryption-key-file <file>` | path | none | path | The key of the broker, if it encrypts the messages on the disk ([more](#the-key-for-encrypted-messages-780)). |

Damaged records are left out of the output, and all others are
shown. A note at the end says which ones, or a `{"loss":...}` object in `--json` mode, as it
does for a torn or corrupt tail. `dump` and `peek` then exit with `3`, also after the records
were given up (by a start of the broker or `repair`). Only a torn tail, which is what a
power loss leaves behind, is exit `0`.

`--raw` and `--require-dict` are the committed #136 surface, LIVE since the write path was
wired (#430). A compressed record decodes by default (`codec` names the real stored codec,
`bytes` is the original payload length, `decoded:true`); one that cannot be decoded degrades
structurally (`decoded:false` plus a `reason`, `missing-dict:<id>` for an unresolved
dictionary) unless `--require-dict` makes the missing dictionary strict (exit 3). `--raw`
shows the stored frame instead and never decodes. A raw-stored record (sub-threshold,
incompressible, or a `--compression none` broker) renders the historical field set
unchanged unless `--digests` explicitly adds the two digest fields.

Use `ironbus dump --data-dir /private/stopped-store --json --digests` for content
reconciliation without exporting message bodies. SHA-256 covers key and logical
payload bytes separately, including empty or binary values. It does not cover
headers, subjects, consumer positions or application effects. Inspect each
stream separately, with `--stream`. A successful
limited dump covers only its selected prefix. Existing segment buffering limits
remain unchanged. Keep forensic artifacts private and validate the exit status
before accepting any output. No broker or worker starts and no files are written.

## `scrub` (offline; Unix only in v1)

Strictly READ-ONLY full integrity scan of the data directory with no server running, sharing
the recovery decode path (the storage crate's `OfflineReader`). It reports every corruption,
torn-tail, or checksum issue it finds (the plan), marking, never hiding, what recovery would
quarantine, and NEVER writes. `--data-dir` is REQUIRED. Takes no positional arguments.

It reads every log in the data directory: that of the default stream and, in the
subdirectories, those of named streams, dead letters, transactions and so on.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--data-dir <dir>` | path | required | path | The data directory to scan. |
| `--json` | flag (no value) | off (human text) | n/a | Emit the versioned `ironbus.cli.scrub.v1` result object instead of the human report. |

Exit codes (the exit-code-3 gate, see [`CLI_CONTRACT.md`](CLI_CONTRACT.md)):

- `0`: the directory is clean, OR its only skip is an expected torn-tail brownout truncation
  (a reported skip that is NOT data loss, per `ReasonCode::is_data_loss`).
- `3`: the scan FINISHED and found one or more real data-loss spans (a corruption skip,
  reason other than `torn_tail`). The plan is on stdout; the code is the degraded finding.
- `2`: the data directory does not exist.
- `4`: a log is structurally corrupt and could not be read (a broken segment chain or
  an undecodable header). This is the BLOCKED case, distinct from `3` (FINISHED-and-reported).
  The report still covers all other logs.

Damaged records count as data loss here until they are given up. Afterwards they are only
a note, and the exit code is `0`. In the newest segment of a log, the broker gives them up at
the next start. In a finished one, they keep it from starting until it is told to give them up
(`serve --damaged-segments`), or make the named stream unavailable that the log belongs to. A
damaged footer of a segment whose records are all
intact is only a note too: the next start writes it again.

### `scrub` output shapes

Human form, a clean directory:

```
scrub: <dir> is clean (<n> segment(s) scanned, no corruption or torn tail)
```

Human form, a damaged directory (one indented line per skip span):

```
scrub: <n> segment(s) scanned, <k> skip span(s): <d> byte(s) of data loss, <t> torn-tail byte(s) (not data loss)
  segment <id> bytes [<start>, <end>) reason=<reason> data-loss
  segment <id> bytes [<start>, <end>) reason=<reason> data-loss offsets <first> to <last>
  segment <id> bytes [<start>, <end>) reason=<reason> data-loss offsets <first> to <last> (in a finished segment)
  stream "<name>" in streams/<hex>: segment <id> bytes [<start>, <end>) reason=<reason> data-loss
  log in <directory>: segment <id> bytes [<start>, <end>) reason=torn_tail torn-tail (no data loss)
  cannot be read: <why>
```

A line without a stream or a directory is about the log of the default stream. The lines with
offsets are damaged records. The others are the end of a log, which the next start cuts off.

`--json` form (the single versioned result object, `ironbus.cli.scrub.v1`):

```json
{"schema":"ironbus.cli.scrub.v1","data_dir":"<dir>","segments":<n>,"skipped_spans":<k>,"data_loss_spans":<d>,"data_loss_bytes":<db>,"torn_tail_bytes":<tb>,"events":[{"log":"<directory>","stream":"<name>","segment":<id>,"start":<s>,"end":<e>,"reason":"<reason>","data_loss":<bool>,"first_offset":<first>,"last_offset":<last>}],"unreadable":[{"log":"<directory>","stream":"<name>","error":"<why>"}],"given_up_records":<n>,"damaged_headers":<n>,"damaged_footers":<n>,"start_refused":<bool>,"unavailable_streams":["<name>"],"ok":<bool>,"exit_code":<code>}
```

`log` is missing for the log of the default stream, and `stream` if the log is not that of a
named stream. Only damaged records have `first_offset` and `last_offset`, and the end of a log
that the next start cuts off does not.
`damaged_headers` and `damaged_footers` count segments of which only that part is damaged. This
costs no record, and the next start repairs it.
`start_refused` says whether there are damaged records in a finished segment, so that the broker
does not start with its default settings. `unavailable_streams` has the names of the streams that
it starts without, because their files are damaged.

The result object is emitted on EVERY exit path (a clean `exit_code:0` AND the `exit_code:3`
data-loss path), carrying `ok` (true only on a clean run) and the `exit_code` it returns. The
`events[]` field names (`segment`/`start`/`end`/`reason`) match the `ironbus.loss-report.v1`
events, so the CLI plan and the broker's recovery loss report agree on every span.

## `verify` (offline; Unix only in v1)

Checks everything that a broker has stored, while it is not running, and changes nothing (#601). `scrub`
only looks at the logs. This also looks at what belongs to them:

- all messages in all logs, as `scrub` does,
- the positions of the groups: whether they can be read, and whether they are in the log,
- the bindings of subjects,
- how many dead letters there are, and how many bytes are in `quarantine/`,
- the version of the layout of the directory.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--data-dir <dir>` | path | required | path | The data directory to check. |
| `--encryption-key-file <file>` | path | `IRONBUS_ENCRYPTION_KEY_FILE` | path | [The key](#the-key-for-encrypted-messages-780) of the broker. It is only needed if the streams share one log. |
| `--json` | flag (no value) | off (human text) | n/a | Print one `ironbus.cli.verify.v1` object. |

Exit codes: `0` if all is well (the unfinished end that a power failure leaves behind is no loss), `3` if
messages, positions or bindings are lost, `2` if there is no such directory, and `4` if a log cannot be read,
or if a newer version has written the directory.

```
verify: <dir> is clean (<n> segment(s) CRC-valid, <n> cursor(s) in range, <n> DLQ record(s), layout v1)
```

## `repair` (offline; Unix only in v1)

Defaults to the SAME read-only plan as `scrub` (print what it WOULD do, change nothing).
`--apply` performs the repair, which is recovery made explicit and offline. `--data-dir` is
REQUIRED. Takes no positional arguments.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--data-dir <dir>` | path | required | path | The data directory to repair. |
| `--apply` | flag (no value) | off (read-only plan) | n/a | Perform the repair: take the exclusive lock, quarantine the corrupt span(s), truncate a torn or corrupt end, give up the damaged records. Omitted, nothing is written. |
| `--encryption-key-file <file>` | path | none | path | The key of the broker, if it encrypts the messages on the disk ([more](#the-key-for-encrypted-messages-780)). Only needed with `--apply`. |
| `--json` | flag (no value) | off (human text) | n/a | Emit the versioned `ironbus.cli.repair.v1` result object instead of the human report. |

Without `--apply`, `repair` is `scrub` re-labeled: it opens the directory read-only, computes
the same plan, prints what `--apply` WOULD do, and changes nothing.

With `--apply`, `repair`:

1. Takes the EXCLUSIVE data-dir lock (`flock(LOCK_EX|LOCK_NB)` on the `LOCK` file, the same
   lock `serve` holds) FIRST. If a broker holds it, `repair --apply` FAILS FAST with exit `5`
   and changes nothing, so it can never race a live writer and corrupt the data.
2. Runs recovery (`Log::open`) on every log that needs it: it QUARANTINES (copies to
   `quarantine/`, never deletes) any corrupt span BEFORE it changes a segment, truncates a torn
   or corrupt end of the newest one, and uses the atomic write-then-fsync-then-rename +
   directory-fsync discipline for any file it rewrites. It NEVER makes the data less
   recoverable than recovery already would (it IS recovery). The data directory's
   uid/gid/mode are preserved because recovery only truncates existing files in place; it
   never recreates the directory. A log whose only segment is the first one and holds nothing
   but zeros begins anew ([RECOVERY.md section 3.4](RECOVERY.md#34-a-damaged-segment-header)).
3. Gives up the damaged records, those in finished segments like a start with
   `serve --damaged-segments accept`, and says which ones. They stay where they are, and only
   the footer of their segment is written, with the number of damaged records. Then the
   broker starts with its default settings, and consumers get all other records. Restoring the
   segment from a backup is better, if there is one. The shared WAL (`shared-wal/`) needs every
   record. If one is damaged in a finished segment there, it changes nothing in that log and
   exits with `4`. The newest segment of that log is truncated at its first damaged record.

Exit codes match `scrub` (`0` clean / torn-tail-only, `3` handled data loss, `2` not found,
`4` structurally corrupt/blocked), plus: `--apply` against a broker that holds the lock is
exit `5`, and an IO fault during apply is exit `70`.

### `repair` output shapes

Human form mirrors `scrub`, with a trailing line stating whether `--apply` acted:

```
  read-only plan: --apply would quarantine the corrupt span(s) to quarantine/, truncate a torn or corrupt end and give up the damaged records (nothing changed)
```

or, with `--apply`:

```
  applied: quarantined the corrupt span(s) to quarantine/ and truncated a torn or corrupt end
  gave up the damaged records: the broker starts without them
```

If a log cannot be read (exit code `4`), for example because one of its files is missing
([RECOVERY.md section 8.7](RECOVERY.md#87-the-runbook-a-file-of-a-running-broker-is-gone)), `repair` leaves it as it is,
and says so:

```
  not repaired: `repair` cannot help with what cannot be read, and has not changed it
```

`--json` form (the single versioned result object, `ironbus.cli.repair.v1`) is the `scrub`
object plus an `applied` boolean:

```json
{"schema":"ironbus.cli.repair.v1","data_dir":"<dir>","segments":<n>,"skipped_spans":<k>,"data_loss_spans":<d>,"data_loss_bytes":<db>,"torn_tail_bytes":<tb>,"applied":<bool>,"events":[...],"ok":<bool>,"exit_code":<code>}
```

## `backup` / `restore` (offline; Unix only in v1)

A **point-consistent** snapshot of a stopped broker's data directory — the log + the consumer
cursors + the DLQ together — and a fail-closed restore. Both are OFFLINE store tools; a RESTORED
dir passes `verify` (the consistency oracle). See `docs/RECOVERY.md` §8.5 for the full model.

### `backup`

Captures `--data-dir` into a backup directory tree at `--out`.

| Flag | Type | Default | Notes |
|------|------|---------|-------|
| `--data-dir <dir>` | path | required | The (stopped) broker data directory to snapshot. |
| `--out <backup-dir>` | path | required | The backup directory tree to write (created at `0700` if absent). |
| `--json` | flag | off | Emit the versioned `ironbus.cli.backup.v1` object instead of the human line. |

`backup` takes the **EXCLUSIVE data-dir lock** on the source FIRST — if a broker is running it
FAILS FAST with exit `5` (a running broker's data dir is not a consistent point), touching nothing.
With the broker stopped and the lock held, the on-disk checkpoints are settled, so it captures the
log + cursors + DLQ (and every other durable artifact) under one quiescent image. The backup is a
**directory tree** (no tar dependency): a `MANIFEST` at the backup root (format version + a
CRC32C/length of every captured file + the captured durable offsets / cursor / DLQ counts, a
consistency self-check) and a `data/` subtree that is a faithful, recursively-enumerated copy of the
data dir. The CLI `LOCK` file is excluded. The manifest is written LAST, so a crash mid-backup leaves
a backup a restore rejects (no manifest), never one promising files not on disk.

To back up a broker without stopping it, take a snapshot of its disk, and make the backup from that
([RECOVERY.md](RECOVERY.md) section 8.5).

The backup of a broker of a [cluster](CLUSTER.md#the-data-directory) has everything from its `files/`, and also
the last changes, which can be only in its log (`raft/`). They take memory, about as much as they have on the
disk. `backup` prints the number and the term of the last one, so that you can see
[which broker has the newest](CLUSTER.md#beginning-with-a-backup). If the broker was still getting all files
of another one when it ended, they do not fit together, and `backup` exits with `4`, as it does if `raft/` is gone
or damaged. If the broker has nothing yet, it exits with `2`.

If one of the logs has damaged records that keep the broker from starting, or cannot be read,
`backup` exits with `4` and writes nothing, so that a damaged backup does not take the place of
an intact one. After `repair --apply --force` it goes through.

`--out` must not have a backup in it yet, not even a part of one, and it must not be in the data
directory. Otherwise, `backup` exits with `1` and writes nothing. It only needs a few megabytes of
memory, however large the data directory is. The space that a log reserves for its next messages
is left out, so the backup can be smaller than the data directory.

The human line reports the captured file/byte counts, the durable range, and the cursor/DLQ counts.
The `--json` form:

```json
{"schema":"ironbus.cli.backup.v1","data_dir":"<dir>","out":"<backup-dir>","files":<n>,"bytes":<b>,"durable_head":<h>,"earliest_retained":<e>,"cursors":<c>,"dlq_records":<d>,"ok":true,"exit_code":0}
```

For a broker of a cluster, there are also `"term":<t>,"change":<n>` after `dlq_records`.

### `restore`

Validates a `--from` backup and materializes a `--data-dir` from it, fail-closed.

| Flag | Type | Default | Notes |
|------|------|---------|-------|
| `--from <backup-dir>` | path | required | The backup directory tree to restore from (a missing path is not-found, exit 2). |
| `--data-dir <dir>` | path | required | The target data directory to materialize (created at `0700` if absent). |
| `--cluster-id <n>` | number | off | A new [cluster begins](CLUSTER.md#beginning-with-a-backup) with this backup, and `--data-dir` is for its broker with this number. |
| `--force` (alias `--yes`) | flag | off | Overwrite a NON-EMPTY target (cleared first, so the restored tree is exactly the backup's). Without it, a non-empty target is REFUSED (exit 1). |
| `--json` | flag | off | Emit the versioned `ironbus.cli.restore.v1` object instead of the human line. |

`restore` validates the backup WHOLE before writing a byte: the `MANIFEST` must be a well-formed
IronBus backup manifest of a SUPPORTED format version (a future version is refused, exit 1), and EVERY
listed file must be present with bytes whose CRC32C + length match the manifest. A corrupt, truncated,
incomplete, or wrong-version backup is REJECTED with **NOTHING written to the target** — never a
partial restore. It REFUSES to clobber a NON-EMPTY `--data-dir` without `--force`, and takes the
exclusive lock on the target (exit 5 if a broker holds it). After a restore the target is a
byte-faithful copy of the captured dir, so it **passes `verify`** (every cursor ≤ the log head, every
DLQ entry resolvable) and a broker resumes from the restored cursors.

If `restore` is interrupted while it writes, for example because the disk is full, the target stays
marked as unfinished. No broker starts with it then, and `verify` and `backup` exit with `4`, because
some of the messages can be missing. Run `restore` again, with `--force`.

The backup and the data directory must not be in each other. With `--force`, the restore would delete
the backup together with the old data, so it exits with `1` then and changes nothing. It reads the
whole backup twice, first to check it and then to copy it, and only needs a few megabytes of memory.

The `--json` form:

```json
{"schema":"ironbus.cli.restore.v1","from":"<backup-dir>","data_dir":"<dir>","files":<n>,"bytes":<b>,"durable_head":<h>,"earliest_retained":<e>,"cursors":<c>,"dlq_records":<d>,"ok":true,"exit_code":0}
```

With `--cluster-id`, it also has `"cluster_id":<n>`.

## `admin consumer-reset` / `admin dlq-redrive` (offline MUTATING; Unix only in v1)

The OFFLINE, AUTH-FREE subset of the mutating admin surface (#299). Both operate on a STOPPED
broker's `--data-dir`: they take the SAME exclusive data-dir lock `serve` holds, so a running
broker blocks them with exit `5` ("stop the broker first") and they can never race a live writer.
This is the broker-stopped contract: the safety boundary is "the broker is stopped and the operator
owns the bytes on disk", which needs no authentication because there is no network surface. The
MUTATING WIRE forms (the same actions on a LIVE broker) and `admin force-reap` (reaping stuck leases
on a running broker, which has no offline meaning) need connection-scoped auth and are DEFERRED to
the authed admin surface ([#380](https://github.com/ELares/IronBus/issues/380) /
[#106](https://github.com/ELares/IronBus/issues/106)); `admin force-reap` is a clean usage error
here, naming the deferral. The mutation reuses the broker's EXACT on-disk codecs (the dual-slot CRC
checkpoint and the `AckCursor` snapshot for the cursor; the segmented log's append+fsync for the
redrive), so a crash mid-operation leaves a recoverable data directory, never a corrupt log.

### `admin consumer-reset`

Another name for [`group reset`](#group-offline-unix-only-in-v1). The group is not a positional argument here,
but follows `--group`, which is required. The default group is `--group ""`, so a reset never moves the wrong
group because its name was forgotten.

### `admin dlq-redrive`

Another name for [`dlq redrive`](#dlq-offline-unix-only-in-v1), with the same flags. Only the first
word of what it prints is different.

## `group` (offline; Unix only in v1)

The work-groups in the data directory of a STOPPED broker (#586). A group has a position in each stream that it
reads. In a stream with partitions or priority levels, it has one in each of them.

- `group ls` lists the groups of all streams, or of one: how far they have confirmed, how many messages are left
  (the lag), and whether that offset is still in the stream.
- `group info <name>` does the same for one group in one stream.
- `group reset <name> --to <target>` moves a group, so that it gets messages again or leaves some out.
  `admin consumer-reset --group <name>` does the same.
- `group purge <name>` and `group rm <name>` delete the position of a group and its delivery counts. Retention
  no longer keeps messages for it, and if somebody uses it again, it starts with the oldest message.

`ls` and `info` only read, and take no lock. The others take the exclusive lock on the data directory, so a
running broker blocks them (exit `5`).

| Flag | Type | Default | For | Meaning |
|------|------|---------|-----|---------|
| `--data-dir <dir>` | path | required | all | The data directory. |
| `--stream <name>` | string | `ls`: all streams. Otherwise `""`, the default stream | all | The stream that the group reads. |
| `--partition <n>` | u32 | all of them | all | Only the position in one partition, or in one level of a priority stream. `ls` needs `--stream` with it. |
| `--to <target>` | string | required | `reset` | A `u64` offset, `earliest` (the oldest message that is left), or `latest` (the end, so that only new messages come). |
| `--force`, `--yes` | flag | off | `purge`, `rm` | Really delete it. |
| `--encryption-key-file <file>` | path | none | `ls`, `info`, `reset` | The key of the broker, if it encrypts the messages on the disk ([more](#the-key-for-encrypted-messages-780)). Only needed with `--storage-mode shared-wal`. |
| `--json` | flag | off (human text) | all | One JSON object instead of text. |

What to know before a **reset**:

- An offset outside the stream is refused (exit `1`) instead of taking the nearest one, so whoever mistypes it
  sees the mistake. If the stream has several partitions or levels, one has to be picked for an offset, because
  each has its own. `earliest` and `latest` work for all of them at once. If one of them cannot be read, none
  is changed.
- The group does not need to exist. It then has a position from now on, and retention keeps messages for it.
- The position is written as the broker does it, so a crash in between leaves the old one or the new one. It goes
  to `cursor.ckpt` for the default group and to `cursor-<hex(name)>.ckpt` for any other, in the directory of the
  stream. The delivery counts of the group are removed, so a message that it gets again counts as new and does
  not become a dead letter early.

Exit codes: `0` success; `1` usage, and `purge` or `rm` without `--force`; `2` no such data directory, stream,
partition or group; `3` `ls` or `info` has found a saved position that is damaged, so the group will get all
messages again unless `reset` sets one; `4` the messages of a stream are too damaged to be read, so nobody knows
how far behind its groups are, and `reset` changes nothing; `5` a broker holds the lock; `70` IO fault. If `ls`
or `info` ends with `3` or `4`, it has still told about all the others.

Human form. A line that names no stream is about the default stream:

```
group "workers" committed=12 lag=3 (in-range)
stream="orders" group "workers" committed=7 lag=0 (in-range)
stream="jobs" partition=1 group "workers" committed=2 lag=5 (in-range)

group reset: stream="orders" group "workers" cursor 7 -> 4 (durable range [0, 7])

group rm: removed the position of group "workers" in the stream "orders"
```

`--json` forms. `partition` is `null` for a stream without partitions or levels, and in the last one also if all
of them were meant. The object of `group info` has the same members as that of `group ls`, and that of `group
purge` the same as that of `group rm`:

```json
{"schema":"ironbus.cli.group-ls.v2","groups":[{"stream":"<name>","partition":<p|null>,"group":"<name>","committed":<n>,"lag":<n>,"in_range":<bool>}],"unreadable":[{"stream":"<name>","partition":<p|null>,"group":"<name>","damaged":<bool>}],"unreadable_logs":[{"stream":"<name>","partition":<p|null>,"unreadable":"<why>"}],"ok":<bool>,"exit_code":<code>}
{"schema":"ironbus.cli.admin-consumer-reset.v2","data_dir":"<dir>","group":"<name>","logs":[{"stream":"<name>","partition":<p|null>,"committed":<n>,"previous_committed":<n|null>,"earliest_retained":<e>,"head":<h>}],"ok":true,"exit_code":0}
{"schema":"ironbus.cli.group-rm.v1","stream":"<name>","partition":<p|null>,"group":"<name>","removed":true,"ok":true,"exit_code":0}
```

## `stream` (offline; Unix only in v1)

The streams in the data directory of a STOPPED broker (#586). Only `stream create` can also ask a running one.

- `stream ls` lists all streams, and `stream info <name>` shows one: the offsets of its messages, how many there
  are, and whether some were lost. A stream with partitions or priority levels has a line for each of them. The
  default stream is `(default)`, and its name is `""`. After that come the subjects that are bound to the streams.
- `stream create <name>` creates a stream: with `--partitions <n>` one with
  [partitions](CLIENT_SDKS.md#streams-with-partitions-or-priority-levels), with `--priority-levels <n>` one with
  priority levels, and otherwise one without either. That never changes. If there is a stream with that name already,
  nothing happens, but the exit code is `1` if it is not as the flags say. Without `--data-dir`, the command asks a
  running broker, also one of a cluster. If that has logins, this takes one with the scope `admin`.
- `stream bind <subject> <stream>` binds a subject, or a pattern such as `order.>`, to a stream. If there is no such
  stream, it is created. While the broker runs, a client with the scope `admin` can do the same (`BindSubject`).
- `stream unbind <subject> <stream>` takes that back. The stream stays, with its messages. The pattern has to be the
  one that was bound: `order.new` is not bound if `order.>` is.
- `stream purge <name>` deletes the messages of a stream. The next message gets the offset that it would have got
  anyway, so the positions of its groups stay right. Dead letters stay, too.
- `stream rm <name>` removes a stream with its messages, its dead letters, and the positions of its groups. That
  also works if the stream is so damaged that the broker cannot open it. Subjects stay bound to it, so a message
  with such a subject creates the stream again, unless `stream unbind` takes it from the stream.

`ls` and `info` only read, and take no lock. The others take the exclusive lock on the data directory, so a
running broker blocks them (exit `5`).

| Flag | Type | Default | For | Meaning |
|------|------|---------|-----|---------|
| `--data-dir <dir>` | path | required, except for `create` | all | The data directory. |
| `--partitions <n>` | u32 (1 to 4096) | `1` | `create` | How many partitions the stream gets. Each of them counts for [`--max-streams`](CONFIG.md). |
| `--priority-levels <n>` | u32 (2 to 256) | none | `create` | How many priority levels the stream gets. They count in the same way. |
| `--addr <host:port>` | addr | that of the context, else `127.0.0.1:7777` | `create` | The running broker. Not with `--data-dir`. |
| `--token-file`, `--user`, `--password-file` | | | `create` | See [Logging in](#logging-in). Not with `--data-dir`. |
| `--partition <n>` | u32 | all of them | `info`, `purge` | Only one partition, or one level of a priority stream. |
| `--force`, `--yes` | flag | off | `purge`, `rm` | Really delete it. Without the flag, the command says how many messages that would be, and exits `1`. |
| `--encryption-key-file <file>` | path | none | `ls`, `info`, `create`, `bind` | The key of the broker, if it encrypts the messages on the disk ([more](#the-key-for-encrypted-messages-780)). `ls` and `info` only need it with `--storage-mode shared-wal`. |
| `--json` | flag | off (human text) | all | One JSON object instead of text. |

With `serve --storage-mode shared-wal`, all named streams share one log. `ls` and `info` read all of it to find
the messages of each stream. `purge` and `rm` are refused there (exit `1`), as they are for the default stream, and so is
`create` with partitions or priority levels.

Exit codes: `0` success; `1` usage, `create` for a stream that exists with other partitions or priority levels,
`purge` or `rm` without `--force`, and `bind` if there are too many bindings; `2` no such data directory, stream or
partition, or a subject that `unbind` does not find; `3` the file with the bindings is damaged, so they are all lost
(`ls` and `info` list the messages nevertheless, and `bind` still binds the subject); `4` the messages of a stream are
too damaged to be read (`ls` and `info` still list the others, and `purge` stops there, so what comes before is
deleted); `5` a broker holds the lock, or `create` cannot reach the running one; `70` IO fault, or the running broker
refuses `create` for another reason, such as `--max-streams`. Damaged messages between others are no error: the line
then ends with `LOSS`, and `scrub` tells more.

Human form:

```
stream (default) records=15 range=[0, 15)
stream "orders" records=3 range=[4, 7)
stream "jobs" level=0 records=1 range=[0, 1)
stream "jobs" level=1 records=7 range=[0, 7) LOSS
subject "order.>" stream="orders"

stream purge: dropped 7 record(s) from the stream "jobs", partition 1 (1 segment file(s) removed)

stream rm: removed the stream "jobs" with 1 record(s) (2 segment file(s) removed)
```

`--json` forms. `partition` is `null` for a stream without partitions or levels, and for `stream purge` also if
all of them were meant. `kind` is `stream`, `partition` or `level`. `bindings` is `null` if the bindings cannot be read.
If the stream has partitions or priority levels, the object of `stream create` also says how many: `"partitions":<n>` or
`"priority_levels":<n>`. The object of `stream info` has the same members as that of `stream ls`, and that of
`stream purge` the same as that of `stream rm`:

```json
{"schema":"ironbus.cli.stream-ls.v2","logs":[{"stream":"<name>","partition":<p|null>,"kind":"<kind>","earliest_retained":<e>,"durable_head":<h>,"records":<n>,"has_loss":<bool>}],"bindings":[{"subject":"<subject>","stream":"<name>"}],"ok":<bool>,"exit_code":<code>}
{"schema":"ironbus.cli.stream-create.v1","stream":"<name>","created":<bool>,"ok":true,"exit_code":0}
{"schema":"ironbus.cli.stream-bind.v1","subject":"<subject>","stream":"<name>","target_declared":<bool>,"newly_bound":<bool>,"route_persisted":true,"ok":<bool>,"exit_code":<code>}
{"schema":"ironbus.cli.stream-unbind.v1","subject":"<subject>","stream":"<name>","ok":true,"exit_code":0}
{"schema":"ironbus.cli.stream-rm.v1","stream":"<name>","partition":null,"records_dropped":<n>,"segments_removed":<s>,"ok":true,"exit_code":0}
```

If the messages of a log cannot be read, its entry in `logs` is
`{"stream":"<name>","partition":<p|null>,"kind":"<kind>","unreadable":"<why>"}`. If `stream rm` has removed
such a stream, its object also has `unreadable`, and `records_dropped` is `0`.

## `dlq` (offline; Unix only in v1)

The dead letters in the data directory of a STOPPED broker (#595). These are messages that a
work-group has given up, usually because they were delivered to it `--max-deliver` times and never
confirmed. Each stream has its own, and so do each partition and each level of a priority stream.
With `serve --dead-letter-exchange` there are some for each of its targets.

- `dlq ls` counts the dead letters of all streams, by group, and says how many of them were not put
  back yet.
- `dlq peek` shows them, one per line. `dump --dlq` does the same.
- `dlq redrive` puts them back into the stream that they come from. `admin dlq-redrive` does the same.
- `dlq purge` deletes them. Without `--force` (or `--yes`) it only says how many there are, and exits `1`.

`ls` and `peek` only read, and take no lock. `redrive` and `purge` take the exclusive lock on the data
directory, so a running broker blocks them (exit `5`).

| Flag | Type | Default | For | Meaning |
|------|------|---------|-----|---------|
| `--data-dir <dir>` | path | required | all | The data directory. |
| `--stream <name>` | string | `""`, the default stream | `peek`, `redrive`, `purge` | The stream that the dead letters come from. |
| `--partition <n>` | u32 | all of them | `peek`, `redrive`, `purge` | Only those of one partition, or of one level of a priority stream. |
| `--exchange <name>` | string | none | `peek`, `redrive`, `purge` | Those in this target of `serve --dead-letter-exchange`. Without the flag, those that a broker without an exchange keeps, or one with the target `dlq`. |
| `--limit <n>` | u64 | none (all) | `peek` | The maximum number to show. |
| `--keep-timestamps` | flag | off | `redrive` | Each message keeps the time at which it was first published. |
| `--force`, `--yes` | flag | off | `purge` | Really delete them. |
| `--encryption-key-file <file>` | path | none | all | The key of the broker, if it encrypts the messages on the disk ([more](#the-key-for-encrypted-messages-780)). `purge` also works without it. |
| `--json` | flag | off (human text) | all | JSON instead of text: one object, or one per line for `peek`. |

What to know before a **redrive**:

- The messages go to the end of their stream, so ALL groups that read it get them, not only the one
  that had given them up. One that several groups have given up is put back once.
- They have the key, the headers, the payload and the subject that they had, and the current time. With
  their old time, a message TTL or `--max-age-ms` would take many of them away again at once.
  `--keep-timestamps` leaves it to them. (Dead letters that an older version has written have no
  subject.) With `serve --compact`, a message that is put back counts as the newest one with its key.
- The dead letters stay where they are, but what was put back is remembered, so another `redrive` only
  takes those that have come since. If a crash or an error interrupts it, the next one puts back the
  rest. After a crash, some messages can come twice, but none is left out.
- Damaged dead letters cannot be put back. If a broker would refuse to open them, the command exits with
  `4` and changes nothing. Otherwise it skips them, and `damaged_records` says how many there are.

Nothing but **`dlq purge`** ever deletes dead letters, except `stream rm`, which removes all of a stream.
It also works if they are too damaged to be read, and if a stream was not available because of that, it
is again afterwards. Don't delete their directory by hand: it stays remembered how many of them were put
back, and that many new ones would count as put back, too.

Exit codes: `0` success, also if there are no dead letters; `1` usage, and `purge` without `--force`; `2` no
such data directory, stream or partition (with `serve --storage-mode shared-wal`, a stream without dead
letters cannot be told from one that does not exist, so that is exit `0`); `3` `ls` or `peek` has left out
damaged dead letters, as `dump` does with damaged messages; `4` the files with the dead letters or, for
`redrive`, those of the stream are too damaged to be read; `5` a broker holds the lock; `70` IO fault.

Human form:

```
dlq: 5 dead-letter record(s)
  default stream: 1 record(s), 1 not redriven
    group "workers": 1 record(s)
  stream "jobs", level 1: 4 record(s), 0 not redriven
    group "workers": 4 record(s)

dlq redrive: stream "jobs": re-injected 1 of 5 dead-letter record(s) as 1 message(s) (4 already redriven)

dlq purge: stream "jobs": dropped 5 dead-letter record(s), 0 of them not redriven (2 segment file(s) removed)
```

`--json` forms. `partition` is `null` for a stream without partitions or levels, and in the last two also
if all of them were meant:

```json
{"schema":"ironbus.cli.dlq-ls.v2","records":<n>,"damaged_records":<d>,"logs":[{"stream":"<name>","partition":<p|null>,"exchange":"dlq","records":<n>,"not_redriven":<n>,"by_group":[{"group":"<name>","records":<n>}],"damaged_records":<d>}],"ok":true,"exit_code":0}
{"schema":"ironbus.cli.admin-dlq-redrive.v1","data_dir":"<dir>","stream":"<name>","partition":<p|null>,"exchange":"dlq","redriven":<n>,"messages":<m>,"dlq_records":<total>,"already_redriven":<n>,"damaged_records":<d>,"ok":true,"exit_code":0}
{"schema":"ironbus.cli.dlq-purge.v1","stream":"<name>","partition":<p|null>,"exchange":"dlq","records_dropped":<n>,"not_redriven":<n>,"segments_removed":<s>,"ok":true,"exit_code":0}
```

If some dead letters cannot be read, `dlq ls` still lists the others, and the entry in `logs` for them is
`{"stream":"<name>","partition":<p|null>,"exchange":"dlq","unreadable":"<why>"}`. For `dlq peek`, see
[Dead-letter output shapes](#dead-letter-output-shapes-dlq-peek-dump---dlq).

## `top` (LIVE: any platform; OFFLINE: Unix only in v1)

A strictly READ-ONLY status view with two explicit modes and graceful text degradation (#93).
It pulls NO new dependency: the rendering is hand-rolled, the live half reuses the same
dependency-free `/admin` client and JSON extractors as `admin`, and the in-place TTY redraw is
a couple of bare ANSI escapes gated behind a TTY-and-`NO_COLOR` check (`std::io::IsTerminal`).

- **LIVE mode** (`--addr` or `--health-addr <host:port>`) polls the broker's read-only `/admin` v2
  JSON every `--interval` seconds and renders the #16 counters: the cumulative throughput counters
  of all streams (produced, delivered, redelivered, acks), how much the messages of all streams take
  and how much space is free on the disk (`-1` if nobody knows), the segments, durable head and committed
  cursor of the default stream, the lag and in-flight depth of every group of every stream, the DLQ
  depth and last dead-lettered offset, and the
  resilience counters (frozen, last-skip-offset, records/bytes skipped). Each panel names its `/admin`
  source. The broker must have been started with `--health-addr` AND `--enable-admin`. A down
  broker exits 5.
- **OFFLINE mode** (`--data-dir <dir>`) renders ONLY the file-derived panels the offline reader can
  compute with NO broker: how much all logs of the directory take (those of the streams, their dead
  letters, and the transactions), the segment count and durable head of the default stream, and the loss
  report (events, bytes, records estimate) and the quarantine span (blob count and bytes) of all logs.
  It is shown behind a MANDATORY
  banner that names it the offline file-derived view, and it explicitly states the volatile live
  panels (throughput, fsync latency, in-flight) are NOT available offline, so a missing panel is
  never misread as a real zero. For each log that cannot be read, there is a line `unreadable: …` that says
  why; with `--once`, the command ends with 4 then.

Exactly one mode is required; both or neither is a usage error (exit 1). `top` NEVER mutates
anything: live mode only issues `GET /admin`, offline mode only reads the data directory (the same
read-only `OfflineReader` that backs `peek`/`dump`) and lists the `quarantine/` folders. Any operator action is
PRINTED as the exact subcommand to run, never executed.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--addr <host:port>` / `--health-addr <host:port>` | string | none | host:port | LIVE mode: the broker's `/admin` HTTP endpoint (its `--health-addr`). Both spellings are accepted. |
| `--data-dir <dir>` | path | none | path | OFFLINE mode: the stopped broker's data directory. |
| `--interval <secs>` | u64 | `1` (`DEFAULT_TOP_INTERVAL_SECS`) | seconds | The refresh interval. Minimum 1; `0` would busy-spin and is a usage error. The poll SLEEPS this long between snapshots, so a slow-poll on a constrained link costs no CPU. With `--data-dir`, each view reads all logs, so it waits for nine times as long as that has taken if this is more. |
| `--once` | flag | off | n/a | Emit ONE snapshot and exit (for tests and scripting). Always plain text. |
| `--json` | flag | off | n/a | Emit a single versioned `ironbus.cli.top.v1` object instead of the human view. The `mode` field is tagged `live` or `offline`. |
| `--no-color` | flag | off | n/a | Suppress color even on a TTY. `NO_COLOR` (any non-empty value) does the same. |

### `top` degradation

When stdout is a TTY AND `NO_COLOR` is unset AND `--no-color` is absent AND this is a refreshing
(not `--once`) run, `top` does an in-place redraw: it clears the screen and homes the cursor with
two simple ANSI escapes and colors the mode banner. In every other case (a piped or non-TTY
stdout, `NO_COLOR`, `--no-color`, or `--once`) it prints a PLAIN snapshot with NO escape sequences,
so `ironbus top --once | cat` and a CI run produce clean text, not escape-sequence garbage. The
mode banner is ALWAYS present (only its styling degrades), so the live-vs-offline distinction is
never lost.

### `top` output shapes

LIVE human form (each panel names its `/admin` source):

```
ironbus top -- LIVE (broker /admin v2 at 127.0.0.1:PORT)
throughput: produced=8 produced_bytes=16 delivered=1 redelivered=0 acks=1 [source: /admin broker counters #16]
storage: segments=2 bytes=368 disk_free_bytes=52428800000 [source: /admin storage]
default stream: segments=1 records=3 bytes=138 durable_head=3 committed=0 retained_from=0 [source: /admin segments, broker]
dlq: records=0 last_dead_lettered_offset=-1 dead_lettered=0 [source: /admin dlq, broker]
resilience: frozen=false last_skip_offset=0 records_skipped=0 bytes_skipped=0 [source: /admin resilience]
consumers (per-group lag + in-flight) [source: /admin consumers]:
  workers: committed=1 lag=2 in_flight=0
  workers (stream orders): committed=0 lag=5 in_flight=0
note: top is read-only. ...
```

OFFLINE human form (the mandatory banner, the file-derived panels only):

```
ironbus top -- OFFLINE file-derived view of <dir> (NO broker)
note: OFFLINE. These panels are derived from files on disk with no running broker; the live
      volatile panels (throughput, fsync latency, in-flight depth) are NOT available offline.
storage: logs=2 segments=2 bytes=368 [source: offline reader, all logs of the directory]
default stream: segments=1 durable_head=3 [source: offline reader]
loss: events=0 bytes=0 records_estimate=0 [source: offline loss report, all logs]
quarantine: blobs=0 bytes=0 [source: quarantine/ subdirectories]
note: top is read-only. ...
```

`--json` form (the single versioned object, `ironbus.cli.top.v1`); `mode` tells the two apart. `storage` is about all streams
(offline: all logs), while `segment_count`, `durable_head`, `committed`, `earliest_retained`, `durable_record_count` and
`durable_record_bytes` beside it are about the default stream:

```json
{"schema":"ironbus.cli.top.v1","mode":"live","source":"<addr>","frozen":<bool>,"durable_head":<n>,"committed":<n>,"earliest_retained":<n>,"segment_count":<n>,"durable_record_count":<n>,"durable_record_bytes":<n>,"storage":{"segment_count":<n>,"durable_record_bytes":<n>,"disk_free_bytes":<i>},"produced":<n>,"produced_bytes":<n>,"delivered":<n>,"redelivered":<n>,"acks":<n>,"dead_lettered":<n>,"dlq_records":<n>,"dlq_last_dead_lettered_offset":<i>,"last_skip_offset":<n>,"records_skipped":<n>,"bytes_skipped":<n>,"consumers":[{"stream":"<s>","name":"<g>","committed_offset":<n>,"consumer_lag":<n>,"in_flight":<n>}]}
```

```json
{"schema":"ironbus.cli.top.v1","mode":"offline","source":"<dir>","segment_count":<n>,"durable_head":<n>,"storage":{"logs":<n>,"segment_count":<n>,"durable_record_bytes":<n>},"loss_events":<n>,"loss_bytes":<n>,"loss_records_estimate":<n>,"quarantine_blobs":<n>,"quarantine_bytes":<n>,"unreadable":["<why>"]}
```

## `report` (online; any platform)

Prints one part of the metrics of a running broker as a table (#589):
`ironbus report (groups | streams | storage | recovery | connections)`.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--health-addr <host:port>` | string | that of the [current context](#context-any-platform) | host:port | The address for metrics that the broker was started with (`serve --health-addr`). `--addr` is another name for it. |
| `--filter <name>` | string | none | n/a | One group or stream only. Without it, you can choose one in a terminal. |

`groups` has a line for each consumer group of each stream, with the numbers that are
[in the metrics](METRICS.md#how-far-the-consumer-groups-are). `(default)` is the default stream, or its group without a
name. Two streams can have groups with the same name, and `--filter` shows both.

It ends with `5` if the broker cannot be reached. In a cluster, that is also the code for a broker that does
not serve the clients.

## `server` (online; any platform)

Asks a running broker how it is (#592): `ironbus server (info | healthz | ready | check)`. The only flag is
`--health-addr <host:port>`, as for [`report`](#report-online-any-platform).

| Verb | What it prints |
|------|----------------|
| `info` | The version of the broker, and how long it has been running. |
| `healthz`, `ready` | What `/healthz` and `/readyz` [answer](#healthz-liveness-vs-readyz-readiness-95). |
| `check` | One line for monitoring like Nagios: `OK` (exit 0), `CRITICAL` (exit 3: the broker is not ready, or some streams are not available), `UNREACHABLE` (exit 5) or `UNKNOWN` (exit 70). |

## `bench` (online; Unix only in v1)

Measures how many messages go through a broker in a second, and how long they take (#94). It starts a broker of
its own in a new folder, and deletes that at the end. With `--addr`, it uses a running one, and publishes to its
default stream. That needs `--i-understand-this-is-live`, too.

It needs `--count` or `--duration`. `publish` only publishes, `subscribe` publishes everything first and then
measures the reading, and `round-trip` does both at the same time.

| Flag | Value type | Default | Unit | Meaning |
|------|-----------|---------|------|---------|
| `--count <n>` | integer | none | messages | How many messages. |
| `--duration <secs>` | integer | none | seconds | How long, instead of how many. |
| `--mode <mode>` | `round-trip`, `publish` or `subscribe` | `round-trip` | n/a | What it measures. |
| `--payload-bytes <n>` | integer | `256` | bytes | How large a message is. |
| `--payload-shape <shape>` | `realistic` or `random` | `realistic` | n/a | Whether the messages can be compressed. |
| `--rate <n>` | integer | as many as possible | messages a second | Publishes so many. |
| `--pubwindow <n>` | integer | `1` | messages | `publish`: how many messages it publishes before it waits for their confirmations. They can have one sync together. |
| `--stream` | flag | off | n/a | `publish`: goes on publishing while it waits for them. |
| `--autopipe` | flag | off | n/a | `publish`: leaves that to the client (`pipelined_producer`). Not with `--stream`. The window is 64 unless `--pubwindow` says something else. |
| `--fire-and-forget` | flag | off | n/a | `publish`: messages without a confirmation. |
| `--producers <n>` | integer | `1` | connections | `publish`: publishes with so many connections at the same time. |
| `--subjects <n>`, `--filter <pattern>` | integer, string | none | n/a | Publishes to the subjects `bench.s0`, `bench.s1` and so on, and only reads those that match the pattern. |
| `--fetch-batch <n>` | integer | `2048` | messages | How many messages it asks for at once. |
| `--per-message-ack` | flag | off | n/a | `subscribe`: confirms one message after the other. Without this, it confirms all messages of a fetch together, as an application should. |
| `--consume-tier <tier>` | `work` or `streaming` | `work` | n/a | `subscribe`: reads in a group, or as a streaming consumer. |
| `--group <name>` | string | a new one | n/a | The group that it reads with. |
| `--storage <kind>` | `disk` or `memory` | `disk` | n/a | Where the broker that it starts stores the messages. |
| `--io-mode <mode>` | `buffered`, `direct` or `auto` | `buffered` | n/a | How that one writes. |
| `--no-fsync` | flag | off | n/a | Gives it `--durability-level interval`. |
| `--addr <host:port>` | string | none | host:port | Uses a running broker instead, with the flags for [logging in](#logging-in). |
| `--i-understand-this-is-live` | flag | off | n/a | Says that you know that the messages stay in the stream of that broker. A `--group` that does not begin with `ironbus-bench-` needs it, too, because it could be the group of an application. |
| `--json` | flag | off (human text) | n/a | Prints one object with all figures. It has a `schema_version`. |

## Offline output shapes (`peek` and `dump`)

A normal record. The parts in brackets are only there for a stream other than the default one, a partition or level, a
compressed message, and one with headers or with a subject. Human form:

```
[stream="<name>" [partition=<n> ]]offset=<n> ts_ms=<ms> bytes=<payload-len> key_bytes=<key-len> crc=ok codec=<codec>[ decoded=<true|false>][ header_bytes=<headers-len>][ subject="<subject>"]
```

The same record, `--json` form (NDJSON, one object per line):

```json
{["stream":"<name>",["partition":<n>,]]"offset":<n>,"ts_ms":<ms>,"bytes":<payload-len>,"key_bytes":<key-len>,"crc":"ok","codec":"<codec>"[,"decoded":<true|false>][,"header_bytes":<headers-len>][,"subject":"<subject>"]}
```

`crc` is always `ok` (the offline reader only yields records that passed their CRC) and
`codec` names the real stored codec (`none` for a raw-stored record, `lz4` for a compressed
one, #430). Besides the subject, only sizes are printed, never
the raw key, header or payload bytes, so a binary payload never corrupts the stream.

A torn or corrupt tail is MARKED, never hidden, after the records. Human form:

```
note: <bytes> byte(s) past the durable head are torn or corrupt and were not shown (<m> event(s))
  segment <id> bytes [<start>, <end>) reason=<reason>
```

`--json` form (a single trailing object; nothing is written for a clean directory):

```json
{"loss":{"bytes":<bytes>,"events":[{"segment":<id>,"start":<s>,"end":<e>,"reason":"<reason>"}]}}
```

With `--stream`, both forms begin with the same names as the lines above. If all named streams share one log
(`serve --storage-mode shared-wal`), the segment is one of that log.

### Dead-letter output shapes (`dlq peek`, `dump --dlq`)

One line per dead letter. `reason` says why the group gave the message up: `max-deliver-exceeded`
(also for one from a version that did not write it down), `ttl-expired`, or `rejected`. The parts in
brackets are only there for a stream other than the default one, a partition or level, and a message
with a subject. Human form:

```
[stream="<name>" [partition=<n> ]]dlq_offset=<n> source_offset=<n> group="<name>" attempt=<a> ts_ms=<ms> bytes=<payload-len> key_bytes=<key-len> reason=<reason>[ subject="<subject>"] redriven=<true|false>
```

`--json` form (one object per line, names JSON-escaped):

```json
{["stream":"<name>",["partition":<n>,]]"dlq_offset":<n>,"source_offset":<n>,"group":"<name>","attempt":<a>,"ts_ms":<ms>,"bytes":<payload-len>,"key_bytes":<key-len>,"reason":"<reason>"[,"subject":"<subject>"],"redriven":<true|false>}
```

A note on damaged or missing records (`{"loss":...}`) also has `stream` and `partition` then.

## Exit codes

One fixed scheme across every verb, so a script can branch on the code without parsing
output. The values come from the `EXIT_*` constants in `main.rs`, and `main` maps each
`CliError` variant to one of them.

| Code | Constant / source | Meaning |
|------|-------------------|---------|
| `0` | `ExitCode::SUCCESS` | Clean: the command completed (a `peek`/`dump`/`scrub`/`repair` that marked a torn tail still exits 0; the loss is reported, not an error). |
| `1` | `EXIT_USAGE` (`CliError::Usage`) | Usage or argument error: an unknown subcommand or flag, a missing required value, a bad numeric value, a missing `--data-dir`, an out-of-range `serve` knob, a second disposition or payload. A second line on stderr names the help for the command. |
| `2` | `EXIT_NOT_FOUND` (`CliError::NotFound`) | Operational not-found: an offline verb's `--data-dir` does not exist (`peek` / `dump`, including `dump --dlq`; `scrub` / `repair`), or the broker has no stream with the name or for the subject that `pub`, `sub` or `link` was told. |
| `3` | `EXIT_HANDLED_CORRUPTION` (`CliError::HandledCorruption`) | Handled corruption / structured-but-degraded: an inspection verb (`scrub`, `verify`, `peek`, `dump`, `dlq ls`, or `repair` reporting its plan or what it applied) RAN TO COMPLETION and reported one or more real data-loss spans (a corruption skip, reason other than `torn_tail`). The command succeeded at its job; the code is the degraded finding, not a failure. A clean run, AND a run whose only skip is an expected `torn_tail` brownout truncation, stays `0` (the loss-report data-loss boundary, `ReasonCode::is_data_loss`). Also: `verify`, `group ls` or `group info` found a damaged consumer position, or `verify` one outside its log. |
| `4` | `EXIT_CORRUPT` (`CliError::Corrupt`) | Corrupt data, BLOCKED: an offline verb found the data directory structurally corrupt (a broken segment chain, an undecodable header, a footer/segment-id mismatch), or damaged in a way that nobody has accepted yet (`backup`, `admin dlq-redrive`), and could not finish, distinct from a clean torn TAIL it can read past (exit 0) and from a handled corruption skip it finished reporting (exit 3). The load-bearing distinction: `4` is "I gave up", `3` is "I finished and here is the damage". |
| `5` | `EXIT_UNREACHABLE` (`CliError::Unreachable`) | Broker unreachable: an online verb could not reach the broker, or the broker dropped the connection mid-request (a connection-level IO error or a closed socket). In a cluster: no broker serves clients at the moment, or, for `report`, `top` and `admin`, another one does than the one at this address. Also `repair --apply` when a broker holds the exclusive data-dir lock (it refuses to touch a live broker's data dir). |
| `70` | `EXIT_INTERNAL` (`CliError::Internal`) | Internal or runtime failure: an IO error, a broker that answered with a wrong-shape or error frame, or an unsupported platform (`serve`/`peek`/`dump`/`scrub`/`repair` on non-Unix). |
| `141` | `EXIT_OUTPUT_CLOSED` (`CliError::OutputClosed`) | Nobody reads the output any more, for example because it goes to `head`. The command ends at that point and says nothing about it. A shell reports the same code for other programs. `serve`, `dev` and `link` do more than to print something, so they say it and end with `70`. |

All codes above are mapped in `main.rs`. Other codes the issue #136 design reserves
are NOT emitted by the current binary.

## Notes and cross-references

- The default address is `127.0.0.1:7777`, loopback only, so a zero-config broker is
  never exposed off the host without an explicit `--addr`.
- For the durability model, restart-and-resume semantics, consumer-group behavior, the
  health/metrics endpoints, and worked examples, see [`USAGE.md`](USAGE.md). It only has the
  most important flags of `serve`. This file has all of them.
- The on-disk and wire byte layouts referenced by the offline output shapes are specified
  in [`CONTRACTS.md`](CONTRACTS.md).
