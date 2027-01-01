// SPDX-License-Identifier: MIT OR Apache-2.0
//! What `ironbus help` prints: a list of all commands, and a page for each of them, which `ironbus <command> --help`
//! prints, too.
//!
//! `dev` has its page in its own module, because that names the streams and ports of the demo.

use crate::completion::COMMAND_TREE;
use std::fmt::Write as _;

/// The page of one command, or of some that belong together.
struct Page {
    commands: &'static [&'static str],
    /// How to call it, and what the flags mean. Each part begins with a line break.
    parts: &'static [&'static str],
}

const LOGIN: &str = "
    <login> is --token-file <file>, or --user <name> --password-file <file>. The file - is stdin.
    Without these flags, the login comes from the variable IRONBUS_TOKEN_FILE, or from IRONBUS_USER
    and IRONBUS_PASSWORD_FILE, else from the current context (`ironbus help context`), if --addr is
    the address of that context.";

const NO_ADDR: &str = "
    Without --addr, the address of the current context is used, else 127.0.0.1:7777.";

const STOPPED: &str = "
    It works on the files of a broker that is not running, and refuses if one is (exit 5).";

const KEY: &str = "
    --encryption-key-file <file>  (default: IRONBUS_ENCRYPTION_KEY_FILE)
        The key of the broker, if it encrypts the messages on the disk.";

const KEY_OF_A_SHARED_LOG: &str = "
    --encryption-key-file <file>  (default: IRONBUS_ENCRYPTION_KEY_FILE)
        The key of the broker, if it encrypts the messages on the disk. It is only needed here if
        the streams share one log (--storage-mode shared-wal).";

const STREAM_AND_PARTITION: &str = "
    Without --stream, it is about the default stream. In a stream with partitions or priority
    levels, --partition <n> picks one of them.";

const PAGES: &[Page] = &[
    Page {
        commands: &["serve"],
        parts: &[
            "
    ironbus serve (--data-dir <dir> | --storage memory) [<setting>]...",
            "
    Runs the broker until it gets SIGTERM or SIGINT.",
            "
    Most settings can also come from an environment variable (IRONBUS_ and the name in capitals, so
    that --max-total-bytes is IRONBUS_MAX_TOTAL_BYTES; if a flag can be given several times, the
    variable has all values with commas between them), or from the file that --config or
    IRONBUS_CONFIG_FILE names. A flag wins over the variable, the variable over the file, and the
    file over the default. docs/CLI.md says more about the settings, and docs/CONFIG.md has their
    names in the file.",
            "
  Where the messages are:
    --data-dir <dir>
        The folder of the broker. It is created if it does not exist. Only one broker can use it at
        a time.
    --storage <disk|memory>  (default: disk)
        memory writes nothing to the disk. That is fast, but every message is gone when the broker
        stops. It needs --ephemeral-loss-ack and --max-total-bytes, and no --data-dir.
    --ephemeral-loss-ack
        Says that you know that --storage memory loses all messages at a stop.
    --storage-mode <per-stream|shared-wal>  (default: per-stream)
        shared-wal keeps all named streams in one log, for very many small streams. They cannot have
        partitions, filters or streaming consumers then, and old messages are deleted for all of
        them together. A data directory keeps its mode.
    --max-segment-bytes <n>  (default: 64 MiB)
        How large each file of a log becomes. Old messages are deleted a file at a time.
    --compression <lz4|none>  (default: lz4)
        Whether the payloads of messages are compressed, if they have at least 64 bytes and get
        smaller.
    --damaged-segments <refuse|accept>  (default: refuse)
        What a start does if messages are damaged that were safe on the disk. refuse: the broker
        does not start, or starts without the stream if it is a named one. accept: it goes on
        without these messages. See docs/RECOVERY.md.
    --encryption-key-file <file>
    --encryption-key-id <n>
        Encrypts what is on the disk with the 32 bytes in the file. The id is any number above 0
        that stands for this key. Only in builds with the `encryption` feature. See
        docs/AT_REST_ENCRYPTION.md.
    --daily-write-budget-bytes <n>  (default: 0 = no limit)
        How much the broker may write to its disk on one day (UTC), for flash storage that wears
        out. Once it has written that much, it refuses new messages until midnight. Consumers go
        on, and nothing is deleted. At least 1048576 (1 MiB). See docs/EDGE_TUNING.md.
    --tindex-stride-records <n>  (default: 1024)
        The index for the search by time has one entry for so many messages.",
            "
  When a message is confirmed:
    --durability-level <sync|interval|async|none>  (default: sync)
        sync confirms a message when it is on the disk. With the others, a power failure can take
        confirmed messages of the default stream: interval as many as fit into --flush-interval-ms
        and --flush-max-bytes, async and none up to a whole segment. All other streams always have
        sync. See docs/DURABILITY.md.
    --async-loss-ack
        Says that you know what async and none can lose. They need it.
    --flush-interval-ms <ms>  (default: 1000)
    --flush-max-bytes <n>  (default: 1 MiB)
        When interval syncs: after this time or this many bytes, whatever is first. 0 turns one of
        them off.
    --io-mode <buffered|direct|auto>  (default: buffered)
        direct writes past the cache of the system, which can be faster on network disks, and auto
        does so if it finds such a disk. Only on Linux, and not on Btrfs, ZFS or bcachefs. A
        confirmed message is just as safe.
    --sync-max-dirty-bytes <n>  (default: 16 MiB, 0 = no limit)
        With sync, publishers wait while so many bytes are on their way to the disk.
    --wal-fsync-headroom-bytes <n>  (default: 0 = no limit)
        Refuses messages while so many bytes are not on the disk yet.
    --commit-gather-us <n>
        Has no effect any more.",
            "
  How much is kept (without any of these settings, nothing is ever deleted):
    --max-total-bytes <n>  (default: 0 = no limit)
        How large a log can become. Each stream has a log of its own, or one for each partition or
        priority level. With --storage memory, the limit is for all of them together.
    --min-free-bytes <n>  (default: a twentieth of the disk, at most 64 MiB)
        How much of the disk stays free. If no more than that is left, the disk counts as full for
        new messages. Consumers go on.
    --disk-full-policy <drop-new|drop-oldest>  (default: drop-new)
        What happens to a message if its log is at its limit, or the disk is full. drop-new refuses
        it. drop-oldest deletes the oldest messages of the same stream, whether or not they were
        read.
    --max-retained-bytes <n>  (default: 0 = off)
    --max-age-ms <ms>  (default: 0 = off)
    --max-messages <n>  (default: 0 = off)
        Delete the oldest messages of a log if it is larger, if they are older, or if there are
        more. Those that a group has still to confirm stay.
    --compact
        Only keeps the last message of each key, and all messages without a key. Not in a cluster,
        and not with encryption. See docs/COMPACTION.md.",
            "
  Streams, groups and consumers:
    --max-streams <n>  (default: 1024, 0 = no limit)
        How many named streams there can be. Each partition or priority level counts as one.
    --max-open-streams <n>  (default: 1024, 0 = as many as the system allows)
        How many of them have their files open. The one that was not used for longest is closed, and
        opened again when it is needed.
    --max-groups <n>  (default: 1024, 0 = no limit)
        How many groups a stream can have. The group without a name counts, but is never refused.
    --group-expiry-ms <ms>  (default: 0 = never)
        Removes a group that nobody has used for so long, with its position. Without this, the
        messages that such a group has not confirmed stay for good. At least 300000 (5 minutes).
    --group-idle-evict-ms <ms>  (default: 0 = never)
        Takes a group out of memory that has confirmed everything and that nobody has used for so
        long. It keeps its position, and goes on there when somebody uses it.
    --visibility-timeout-ms <ms>  (default: 30000)
        How long a consumer has for a message. If it has not confirmed it by then, the message is
        delivered again.
    --max-deliver <n>  (default: 5)
    --allow-unlimited-deliver
        How often a message is delivered before it becomes a dead letter. 0 means again and again,
        for good, and needs the second flag.
    --backoff-ms <ms,ms,...>  (default: 100,500,2000,10000,30000)
        How long a message waits after a consumer has given it back for the first time, the second
        time, and so on. A single 0 means not at all.
    --dead-letter-exchange <name,...>  (default: dlq)
        Where dead letters go. Each of these places gets all of them.
    --dead-letter-expired
        Messages whose time is over go there, too. Only with --dead-letter-exchange.
    --default-message-ttl-ms <ms>  (default: 0 = no limit)
        How long a message can wait for its consumers if it does not say so itself.
    --max-delay-ms <ms>  (default: 259200000 = 3 days, 0 = no limit)
        How far in the future a message can be due.
    --max-in-flight <n>  (default: 1024)
        How many messages the consumers of a group can have at the same time without a confirmation.
    --consumer-credit <n>  (default: 2048)
    --consumer-credit-bytes <n>  (default: 8 MiB, 0 = no limit)
        The same for one connection, as a number of messages and of bytes. It begins with 64
        messages, and gets more as long as the consumer keeps up.
    --consume-longpoll-ms <ms>  (default: 0 = not at all)
        How long a request for messages waits for one if there is none, unless it says itself how
        long it waits. Clients have time limits of their own (the Rust client gives up after 30 s),
        so stay below them.
    --checkpoint-interval <n>  (default: 1024)
        The position of a group is saved each time that so many messages were confirmed. After a
        crash, these can come once more.
    --key-shared-group <name>
        In this group, one consumer gets all messages with the same key, in their order. Can be
        given several times.
    --broadcast-group <name>
        This group of the default stream has a single consumer, which can confirm everything up to a
        message at once (`ironbus cumulative-ack`). Can be given several times.
    --egress-limit <n>  (default: 0 = off)
        Adapts how many messages one request gets to how fast they are confirmed: 4 to 128,
        beginning with n.
    --no-zero-copy-sendfile
    --min-splice-bytes <n>  (default: 64 KiB)
        Streaming consumers get what is on the disk without a copy in the memory of the broker. The
        first setting turns that off, the second one says from how many bytes on.",
            "
  Publishers:
    --dedup-max-ids <n>  (default: 100000)
    --dedup-window-ms <ms>  (default: 120000)
        How many message ids of a producer the broker remembers, and for how long. It does not store
        a message with such an id again.
    --dedup-max-producers <n>  (default: 4096)
        How many producers it remembers for each stream, and four times as many for all streams
        together.
    --max-prepared <n>  (default: 65536)
    --max-prepared-bytes <n>  (default: 0 = no limit)
        How many transactions can be open, and how much memory their messages can take.
    --txn-timeout-ms <ms>  (default: 900000 = 15 minutes, 0 = never)
        When a transaction is rolled back that nobody ends.
    --fire-and-forget-msg-rate <n>  (default: 0 = no limit)
    --fire-and-forget-byte-rate <n>  (default: 0 = no limit)
    --fire-and-forget-refill-ms <ms>  (default: 100)
        How many messages without a confirmation the broker takes in a second, and how many bytes.
        It drops what is beyond that. At once, it takes as much as belongs to the time in the third
        setting.
    --codel-target-ms <ms>  (default: 0 = off)
    --codel-interval-ms <ms>  (default: 100)
        Refuses some messages if, for as long as the interval, all of them have waited longer than
        the target.
    --retry-budget-ratio-ppm <n>  (default: 0 = off)
    --retry-budget-window-ms <ms>  (default: 60000)
        How many messages can be delivered again in this time, compared to all requests, in
        millionths (100000 is a tenth). The others wait longer. This only counts while more than
        half of the requests are such deliveries, or were refused.",
            "
  Who can connect:
    --addr <host:port>  (default: 127.0.0.1:7777)
        Where clients connect. If other computers can reach this address, the broker wants a login
        (--auth-config or --tls-client-ca), and encryption or --insecure-plaintext-wire.
    --auth-config <file>
        The users and what each of them may do. `ironbus passwd` creates it. See
        docs/AUTHENTICATION.md.
    --tls-cert <file>
    --tls-key <file>
        Encrypt the connections of clients (TLS 1.3). Like the next setting, only in builds with the
        `tls` feature.
    --tls-client-ca <file>
        Only lets in clients that have a certificate from this authority.
    --insecure-plaintext-wire
        Says that you know that nothing encrypts the connections of clients, neither messages nor
        passwords.
    --insecure-plaintext-peers
        The same for the connections between brokers.
    --max-connections <n>  (default: 256)
        How many clients can be connected.
    --max-preauth-connections <n>  (default: 128)
    --preauth-rate-per-ip <n>  (default: 10)
    --auth-failure-lockout <n>  (default: 5)
        On an address that others can reach: how many clients can be connected without having logged
        in, how many connections one computer can open in a second, and after how many failed logins
        within a minute it is locked out for 5 minutes. 0 turns one of them off.",
            "
  How it runs, and how you see that:
    --config <file>
    --allow-unknown-config
        A TOML file with settings. An unknown name in it is an error, or only a warning with the
        second flag.
    --profile <edge-tiny|balanced|throughput>  (default: balanced)
        Other defaults for many settings. edge-tiny is for devices with little memory, throughput
        for servers. throughput has --disk-full-policy drop-oldest.
    --check-only
        Checks the settings, and does not start.
    --health-addr <host:port>
    --health-allow-public
        Answers /healthz, /readyz and /metrics over HTTP there. This port has no login, so other
        computers must not reach it, unless the second flag allows that. Without the first one,
        there is no such port.
    --enable-admin
        Adds /admin to this port: the state of the broker as JSON. It cannot change anything.
    --health-liveness-window-ms <ms>  (default: 10000, 0 = off)
        /healthz fails if the broker has not come to accepting connections for so long.
    --actor-watchdog-bound-ms <ms>  (default: 30000, 0 = off)
        /healthz and /readyz fail if one step of its work takes longer, for example because the disk
        hangs.
    --log-level <off|error|warn|info|debug|trace>  (default: info)
        What the broker writes to stderr, one JSON object on each line.
    --audit-log <stderr|@file>  (default: off)
        Where it writes who logged in, and who was refused what.
    --enable-otlp-export
    --otlp-endpoint <url>  (default: http://127.0.0.1:4317)
        Send traces to an OpenTelemetry collector. Only in builds with the `otlp` feature.
    --otlp-sample-ratio <0..1>  (default: 1)
        Of how many messages, if they are not part of a trace yet. For the others, their producer decides.
    --drain-timeout-ms <ms>  (default: 30000, 0 = no limit)
        How long a stop can take before the broker ends all the same.
    --ram-ceiling-bytes <n>  (default: 0 = off)
        Refuses to start if these settings can need more memory than that, and says how much.
    --append-shards <auto|n>  (default: 1)
        Has no effect yet.",
            "
  Several brokers:
    --links-file <file>
        The streams that this broker copies from and to other brokers itself, in a file as for
        `ironbus link`. See docs/LINKS.md.
    --cluster-id <n>
        The number of this broker in a cluster, from 1 on. All brokers of a cluster have the same
        messages, and one of them serves the clients. If it is gone, another one goes on. See
        docs/CLUSTER.md.
    --cluster-peer <n>=<host:port>
        A broker of the cluster, and its address for the others. Once for each of them, this one
        included. An odd number of brokers is best: 3 go on without one of them, 5 without two.
        More of them can join later, with --cluster-join.
    --cluster-peer-client <n>=<host:port>
        The address of a broker for clients, if it is not the host above with the port of its own
        --addr.
    --cluster-listen <host:port>
        Where this broker listens for the others, if that is not its address above. In a container,
        that is 0.0.0.0 and the port.
    --cluster-secret-file <file>
        At least 32 random bytes, the same file for all brokers. They only take from each other what
        is signed with it. It does not encrypt anything.
    --cluster-join
        For the first start of a broker in a cluster that is there already, with an empty data
        directory. It gets everything from the others. It is one more of them, or comes back after
        it has lost its disk.",
        ],
    },
    Page {
        commands: &["config"],
        parts: &[
            "
    ironbus config validate [--config <file>] [--data-dir <dir>] [<setting>]...",
            "
    Checks the settings of a broker without starting it, like `ironbus serve --check-only`. It takes
    all settings of `ironbus serve`, also from the environment.",
        ],
    },
    Page {
        commands: &["passwd"],
        parts: &[
            "
    ironbus passwd --auth-config <file> --user <name> [--scopes <publish,subscribe,admin>]
                   [--tenant <name> | --no-tenant] [--password-file <file>]
    ironbus passwd --auth-config <file> --user <name> --remove",
            "
    Creates a user with a password, changes it, or removes it. The file is created if there is none.
    The password comes from --password-file or stdin, and only a hash of it is stored. Without
    --scopes and --tenant, a user that exists keeps what it has. A running broker reads the file at
    its next start.",
        ],
    },
    Page {
        commands: &["pub"],
        parts: &[
            "
    ironbus pub [--addr <host:port>] [<login>]
                [--stream <name> [--priority <n>]] [--subject <subject>]
                [--key <key>] [--delay-ms <ms>] [--ttl-ms <ms>] [<payload>]",
            "
    Publishes one message, and prints its offset. Without <payload>, it reads stdin to the end. A
    payload that begins with -- needs another -- before it: ironbus pub -- --text",
            "
    --stream <name>  (default: the default stream)
        The broker creates the stream if it is not there.
    --priority <n>
        The level of the message, if the stream has such levels. 0 is the lowest and the default.
    --subject <subject>
        Without --stream, this publishes to the stream that the subject belongs to. `ironbus stream
        bind` or a client says which one that is. With --stream, the message goes to that stream,
        wherever the subject belongs.
    --delay-ms <ms>
        No consumer group gets the message before this time is over. Those after it wait, too. The
        --max-delay-ms of the broker is the longest time.
    --ttl-ms <ms>
        No consumer group gets the message any more after this time (default: 0, no limit). The
        broker can have a shorter limit for all messages, --default-message-ttl-ms.",
            LOGIN,
            NO_ADDR,
        ],
    },
    Page {
        commands: &["sub"],
        parts: &[
            "
    ironbus sub [--addr <host:port>] [<login>]
                [--stream <name> [--partition <n>] | --subject <pattern>]
                [--group <name>] [--only-new] [--max <n>] [--follow] [--json]
                [--ack | --nack [--delay-ms <ms>] | --term]",
            "
    Prints the next messages of a stream for a group, one on each line, and ends. Those are at most
    --max (default: 10), or fewer if there are no more.",
            "
    --stream <name>  (default: the default stream)
        One with partitions needs --partition, where the first one is 0, and --group. One with
        priority levels needs --group.
    --subject <pattern>
        Only the messages with such a subject, for example orders.eu, orders.* or orders.>, from the
        stream that they belong to. The group with this --group skips all others for good.
    --group <name>
        Without it, the messages of the default stream go to its group without a name. Other streams
        have none. So the command reads them with a group of its own then. It starts with the first
        message each time, and is gone when the command ends.
    --only-new
        If the group is not there yet, it starts with the messages that are published from now on.
    --follow
        Waits for new messages and prints them, too, until it is stopped or has printed --max. With
        --group, and for the default stream, this needs --ack or --term.
    --json
        Prints a JSON object on each line instead. What is not text is in base64.
    --ack
        Confirms them. Without one of these flags, they are delivered again later.
    --nack [--delay-ms <ms>]
        Gives them back, so that they are delivered again after this time, or after the one in the
        --backoff-ms of the broker.
    --term
        Gives them up. The group does not get them again. They only become dead letters if the
        broker has --dead-letter-exchange.",
            LOGIN,
            NO_ADDR,
        ],
    },
    Page {
        commands: &["cumulative-ack"],
        parts: &[
            "
    ironbus cumulative-ack [--addr <host:port>] [<login>] [--group <name>] --up-to <offset>",
            "
    Confirms all messages before this offset for a broadcast group (`ironbus serve --broadcast-group
    <name>`). Other groups cannot do that, because their consumers share the messages.",
            LOGIN,
            NO_ADDR,
        ],
    },
    Page {
        commands: &["link"],
        parts: &[
            "
    ironbus link --file <file> [--once | --check-only]",
            "
    Copies streams from one broker to another, for example from the edge to a data center, and goes on
    with each new message until it is stopped. If one of the brokers is not there, it tries again and
    again. The copy has the same messages in the same order, and none of them twice.",
            "
    The file says what to copy. A stream can have another name at the other broker. This is one link,
    and there can be more in the file:

        [[link]]
        name = \"site-7\"
        streams = [\"orders\", { from = \"alarms\", to = \"site-7.alarms\" }]

        [link.from]
        addr = \"site-7.example.org:7777\"
        token_file = \"/etc/ironbus/site-7-token\"

        [link.to]
        addr = \"127.0.0.1:7777\"

    See docs/LINKS.md for everything that can be in there, and for what a copy is like.",
            "
    --file <file>
        The file with the links.
    --once
        Ends as soon as nothing is left to copy. It also ends at the first error of each stream,
        instead of trying again.
    --check-only
        Copies nothing. It only reads the file, and the secrets and certificates that it names.",
        ],
    },
    Page {
        commands: &["cluster"],
        parts: &[
            "
    ironbus cluster remove <number> [--addr <host:port>,<host:port>] [<login>]",
            "
    Takes the broker with this number (its --cluster-id) out of the cluster for good, whether it still
    runs or not. The others go on without it, so most of them have to be there with all messages.
    It cannot be the one that serves clients at the moment: start that one again first, so that
    another one does it.

    Do not delete its files before this has ended without an error, because the others can still need
    them. If it takes longer than 10 seconds, it ends with 1 and says what it waits for. Then repeat
    it. After that, stop the broker if it is still running. To take it back, start it with an empty
    data directory and --cluster-join (`ironbus help serve`).

    The addresses are those for clients. One of them is enough, but several help if a broker is not
    there. With a login, this needs a user with the scope admin who does not belong to a tenant.",
            LOGIN,
            NO_ADDR,
        ],
    },
    Page {
        commands: &["top"],
        parts: &[
            "
    ironbus top [--health-addr <host:port> | --data-dir <dir>] [--interval <secs>] [--once]
                [--json] [--no-color]",
            "
    Shows the state of a running broker again and again, every second or every --interval. --once
    shows it once.",
            "
    --health-addr <host:port>  (default: the one of the current context)
        The broker has to be started with the same flag, and with --enable-admin. --addr is another
        name for it.
    --data-dir <dir>
        Shows what the files of a broker say that is not running.",
        ],
    },
    Page {
        commands: &["report"],
        parts: &[
            "
    ironbus report (groups | streams | storage | recovery | connections)
                   [--health-addr <host:port>] [--filter <name>]",
            "
    Prints one part of the metrics of a running broker as a table.",
            "
    --health-addr <host:port>  (default: the one of the current context)
        The broker has to be started with the same flag. --addr is another name for it.
    --filter <name>
        One group or stream only. Without it, you can choose one in a terminal.",
        ],
    },
    Page {
        commands: &["server"],
        parts: &[
            "
    ironbus server (info | healthz | ready | check) [--health-addr <host:port>]",
            "
    Asks a running broker how it is.",
            "
    --health-addr <host:port>  (default: the one of the current context)
        The broker has to be started with the same flag. --addr is another name for it.",
            "
    info
        Its version, and how long it has been running.
    healthz | ready
        What /healthz and /readyz answer.
    check
        One line for monitoring like Nagios: OK (exit 0), CRITICAL (exit 3, if it is not ready, or
        some streams are not available), UNREACHABLE (exit 5) or UNKNOWN (exit 70).",
        ],
    },
    Page {
        commands: &["admin"],
        parts: &[
            "
    ironbus admin [--health-addr <host:port>]
    ironbus admin consumer-reset --data-dir <dir> --group <name> --to <offset|earliest|latest>
                  [--stream <name>] [--partition <n>] [--json]
    ironbus admin dlq-redrive --data-dir <dir> [--stream <name>] [--partition <n>]
                  [--exchange <name>] [--keep-timestamps] [--json]",
            "
    The first form prints the segments of the default stream of a running broker, and where each
    group of every stream is. The other two are other names for `ironbus group reset` and
    `ironbus dlq redrive`.",
            "
    --health-addr <host:port>  (default: the one of the current context)
        The broker has to be started with the same flag, and with --enable-admin. --addr is another
        name for it.",
            KEY,
        ],
    },
    Page {
        commands: &["group"],
        parts: &[
            "
    ironbus group (ls | info <name>) --data-dir <dir> [--stream <name>] [--partition <n>] [--json]
    ironbus group reset <name> --data-dir <dir> --to <offset|earliest|latest>
                  [--stream <name>] [--partition <n>] [--json]
    ironbus group (purge | rm) <name> --data-dir <dir> --force [--stream <name>] [--partition <n>]
                  [--json]",
            "
    The groups of a broker that is not running.",
            "
    ls | info
        Where they are, and how much they have still to read. ls lists those of all streams.
    reset
        Moves a group to an offset, to the first message that is there, or to the end.
    purge | rm
        Forgets a group. If it is used again, it begins with the first message. --yes is another
        name for --force.",
            STREAM_AND_PARTITION,
            KEY_OF_A_SHARED_LOG,
        ],
    },
    Page {
        commands: &["stream"],
        parts: &[
            "
    ironbus stream ls --data-dir <dir> [--json]
    ironbus stream info <name> --data-dir <dir> [--partition <n>] [--json]
    ironbus stream create <name> --data-dir <dir> [<parts>] [--json]
    ironbus stream create <name> [--addr <host:port>] [<login>] [<parts>] [--json]
    ironbus stream (bind | unbind) <subject> <stream> --data-dir <dir> [--json]
    ironbus stream purge <name> --data-dir <dir> --force [--partition <n>] [--json]
    ironbus stream rm <name> --data-dir <dir> --force [--json]",
            "
    The streams of a broker that is not running. Without --data-dir, create asks a running one.",
            "
    ls | info
        Which messages they have, whether some are damaged, and which subjects are bound to them.
    create
        Creates a named stream. A client does that by publishing to it, but without <parts>.
    bind | unbind
        Binds a subject to a stream, so that messages with this subject go there, or takes that
        back.
    purge
        Deletes the messages of a named stream. The next one gets the offset that it would have got
        anyway.
    rm
        Deletes a named stream with its groups and dead letters. Subjects stay bound to it.",
            "
    <parts> is --partitions <n> (1 to 4096) or --priority-levels <n> (2 to 256). Without it, the
    stream has neither. This never changes.",
            "
    --encryption-key-file <file>  (default: IRONBUS_ENCRYPTION_KEY_FILE)
        The key of the broker, if it encrypts the messages on the disk. create and bind need it, ls
        and info only if the streams share one log (--storage-mode shared-wal).",
            "
    purge and rm do not work with --storage-mode shared-wal, nor does create with <parts>. --yes is
    another name for --force.",
            LOGIN,
            NO_ADDR,
        ],
    },
    Page {
        commands: &["dlq"],
        parts: &[
            "
    ironbus dlq ls --data-dir <dir> [--json]
    ironbus dlq peek --data-dir <dir> [--limit <n>] [<which>] [--json]
    ironbus dlq redrive --data-dir <dir> [--keep-timestamps] [<which>] [--json]
    ironbus dlq purge --data-dir <dir> --force [<which>] [--json]",
            "
    The dead letters of a broker that is not running: messages that were delivered too often, and
    with --dead-letter-exchange also those that a consumer has given up.",
            "
    ls
        How many there are of each stream and group, and how many of them were not put back yet.
    peek
        Prints them, with the reason.
    redrive
        Puts them back into their stream, so that all its groups get them again. Those that were put
        back before are left out. They get the time of now, unless --keep-timestamps leaves them the
        old one.
    purge
        Deletes them. --yes is another name for --force.",
            "
    <which> is --stream <name> (else the default stream), --partition <n> of it (else all), and
    --exchange <name> if the broker has --dead-letter-exchange.",
            "
    --encryption-key-file <file>  (default: IRONBUS_ENCRYPTION_KEY_FILE)
        The key of the broker, if it encrypts the messages on the disk. purge also works without
        it.",
        ],
    },
    Page {
        commands: &["peek"],
        parts: &[
            "
    ironbus peek --data-dir <dir> [--stream <name>] [--partition <n>] [--from-offset <n>]
                 [--limit <n>] [--json]",
            "
    Shows some messages (default: the first 10) from the files of a broker that is not running, and
    confirms nothing. It prints their sizes, not what is in them.",
            "
    --stream <name>
        Which stream (default: the default stream). If it has partitions or priority levels, they
        come one after the other, and --partition <n> means only that one.
    --from-offset <n>
        Leaves out the messages before this offset. --offset <n> is the same.",
            KEY,
        ],
    },
    Page {
        commands: &["dump"],
        parts: &[
            "
    ironbus dump --data-dir <dir> [--stream <name>] [--partition <n>] [--from-offset <n>]
                 [--limit <n>] [--json [--digests]] [--raw] [--require-dict]
    ironbus dump --data-dir <dir> --dlq [--stream <name>] [--partition <n>] [--exchange <name>]
                 [--limit <n>] [--json]",
            "
    Shows all messages of a stream from the files of a broker that is not running, one on each line,
    and says where messages are damaged. It prints their sizes, not what is in them.",
            "
    --stream <name>
        Which stream (default: the default stream). If it has partitions or priority levels, they
        come one after the other, and --partition <n> means only that one.
    --from-offset <n>
        Leaves out the messages before this offset. --offset <n> is the same.
    --digests
        Adds the SHA-256 of keys and payloads, to compare them without printing them. It fails if
        any message is damaged.
    --raw
        Shows how the messages are stored, so without decompressing them.
    --require-dict
        Fails (exit 3) if a message was compressed with a dictionary that is not there.
    --dlq
        Prints dead letters, like `ironbus dlq peek`.",
            KEY,
        ],
    },
    Page {
        commands: &["verify"],
        parts: &[
            "
    ironbus verify --data-dir <dir> [--json]",
            "
    Checks everything that a broker has stored while it is not running: messages, positions of
    groups, bindings of subjects, dead letters, and the version of the format. It changes nothing.
    It says what is damaged, where, and how much is lost. Exit 0 if all is well, 3 if messages,
    positions or bindings are lost, 4 if a log cannot be read or a newer version has written it. The
    unfinished end that a power failure leaves behind is not a loss.",
            KEY_OF_A_SHARED_LOG,
        ],
    },
    Page {
        commands: &["scrub"],
        parts: &[
            "
    ironbus scrub --data-dir <dir> [--json]",
            "
    Checks the messages of all streams of a broker that is not running, and changes nothing.
    `ironbus verify` does that, too, and checks the rest as well.",
        ],
    },
    Page {
        commands: &["repair"],
        parts: &[
            "
    ironbus repair --data-dir <dir> [--apply --force] [--json]",
            "
    Says what a start of the broker would have to repair. With --apply --force, it does so now: it
    copies damaged parts to the folder quarantine/, gives up the messages that cannot be read, and
    keeps all others.",
            KEY,
            STOPPED,
        ],
    },
    Page {
        commands: &["backup"],
        parts: &[
            "
    ironbus backup --data-dir <dir> --out <backup-dir> [--json]",
            "
    Copies the whole data directory into a new folder, with a list of all files and their checksums.
    It needs no right to write to the data directory, so that can also be in a snapshot of the disk
    of a running broker.",
            STOPPED,
        ],
    },
    Page {
        commands: &["restore"],
        parts: &[
            "
    ironbus restore --from <backup-dir> --data-dir <dir> [--cluster-id <n>] [--force] [--json]",
            "
    Checks a whole backup, and then creates a data directory from it. If there is something in that
    directory already, it needs --force, which deletes it. If it is interrupted, no broker starts
    there until it was run again.",
            "
    With --cluster-id, a new cluster begins with the backup. Then this is the data directory of the
    broker with that number. Start all brokers of the cluster afterwards, the others with empty
    data directories. They get everything from this one.",
        ],
    },
    Page {
        commands: &["bench"],
        parts: &[
            "
    ironbus bench (--count <n> | --duration <secs>) [--mode <round-trip|publish|subscribe>]
                  [<option>]... [--json]
    ironbus bench ... --addr <host:port> [<login>] --i-understand-this-is-live",
            "
    Measures how many messages go through a broker in a second, and how long they take. It starts a
    broker of its own in a new folder, and deletes that at the end. With --addr, it uses a running
    one, and publishes to its default stream.",
            "
    --mode <round-trip|publish|subscribe>  (default: round-trip)
        Publish and read at the same time, only publish, or publish everything first and then
        measure the reading.
    --payload-bytes <n>  (default: 256)
    --payload-shape <realistic|random>  (default: realistic)
        How large messages are, and whether they can be compressed.
    --rate <n>
        Publishes so many messages in a second. Without it, as many as possible.
    --pubwindow <n>  (default: 1)
    --stream
    --autopipe
    --fire-and-forget
        How many messages it publishes before it waits for their confirmations, which can have one
        sync together. With --stream, it goes on publishing meanwhile. --autopipe leaves all that to
        the client. With --fire-and-forget, there are no confirmations. All of this is for --mode
        publish.
    --producers <n>  (default: 1)
        Publishes with so many connections at the same time. For --mode publish.
    --subjects <n>
    --filter <pattern>
        Publishes to the subjects bench.s0, bench.s1 and so on, and only reads those that match the
        pattern.
    --fetch-batch <n>  (default: 2048)
    --per-message-ack
    --consume-tier <work|streaming>  (default: work)
        How many messages it asks for at once. With --mode subscribe, it confirms all of them
        together, unless the second flag says one after the other, and streaming reads them as a
        streaming consumer.
    --storage <disk|memory>  (default: disk)
    --io-mode <buffered|direct|auto>  (default: buffered)
    --no-fsync
        How the broker that it starts stores messages. --no-fsync gives it --durability-level
        interval.
    --group <name>
        The group that it reads with. Without this, it is a new one.",
            LOGIN,
        ],
    },
    Page {
        commands: &["context"],
        parts: &[
            "
    ironbus context create <name> [--addr <host:port>] [<login> | --token <token>] [--tls-ca <file>]
                    [--tls-server-name <name>] [--tls-client-cert <file> --tls-client-key <file>]
                    [--health-addr <host:port>] [--data-dir <dir>] [--use]
    ironbus context (use <name> | list | show [<name>] | rm <name> | current)",
            "
    Remembers how to reach a broker, so that you do not have to repeat it with each command. Flags
    win over the current context.",
            "
    --addr <host:port>, the login, and the TLS settings
        For `ironbus pub`, `sub`, `cumulative-ack` and `cluster remove`.
    --health-addr <host:port>
        For `ironbus top`, `report`, `server` and `admin`.
    --data-dir <dir>
        For the commands that only look at the files of a broker: `ironbus peek`, `dump`, `scrub`,
        `verify`, `group ls`, `stream ls`, `dlq ls` and the like.",
            "
    <login> is --token-file <file>, or --user <name> --password-file <file>. The file - is stdin.",
            "
    Contexts are in $IRONBUS_CONFIG, else in ironbus/contexts.toml in $XDG_CONFIG_HOME or ~/.config.
    Only you can read this file, because it has the tokens and passwords. `ironbus context show`
    does not print them. Other users of the computer can see a --token while the command runs, so
    --token-file is better.",
        ],
    },
    Page {
        commands: &["upgrade", "rollback", "record-start"],
        parts: &[
            "
    ironbus upgrade --new-binary <file> --dest <file> [--max-failed-starts <n>]
    ironbus rollback --dest <file>
    ironbus record-start --dest <file> (--failed | --ok | --check) [--max-failed-starts <n>]",
            "
    upgrade puts a new version of the program in the place of --dest, in one step, and keeps the old
    one next to it as <file>.prev. It runs `<file> version` first, and changes nothing if that does
    not work. It does not check where the new one comes from: scripts/install.sh does that. rollback
    takes the old one back.",
            "
    record-start counts failed starts for the systemd unit, which takes the old version back after
    --max-failed-starts of them (default: 3), but only if the new one has never come up well:
    --failed counts one, --ok says that it has, and --check only looks. In the unit, --ok fails if
    the broker has ended, and --failed counts nothing if somebody has stopped it. See
    docs/DISTRIBUTION.md.",
        ],
    },
    Page {
        commands: &["migrate"],
        parts: &[
            "
    ironbus migrate --data-dir <dir> [--allow <version>]",
            "
    Says whether this version of IronBus can read a data directory, before you update a broker. It
    looks at the header of every segment of every stream, and changes nothing. If it cannot, the
    exit code is not 0. All versions so far have the same format. If that changes, --allow agrees to
    the new one.",
        ],
    },
    Page {
        commands: &["dict"],
        parts: &[
            "
    ironbus dict train --type <name> --samples <dir> [--out <dir>] [--target-dict-bytes <n>]
                 [--min-samples <n>] [--json]
    ironbus dict install --data-dir <dir> --dict <file> [--json]
    ironbus dict ls --data-dir <dir> [--json]",
            "
    Dictionaries with which zstd compresses many small messages of the same kind better. Only in
    builds with the `zstd` feature. No broker compresses with zstd yet, so they are only good for
    trying out how much they would save. See docs/DICTIONARY_LIFECYCLE.md.",
        ],
    },
    Page {
        commands: &["completion"],
        parts: &[
            "
    ironbus completion <bash|zsh|fish>",
            "
    Prints a script that completes commands and flags in this shell. `ironbus cheat` says where to
    put it.",
        ],
    },
    Page {
        commands: &["cheat"],
        parts: &[
            "
    ironbus cheat",
            "
    Prints examples of the most common commands.",
        ],
    },
    Page {
        commands: &["help"],
        parts: &[
            "
    ironbus help [<command>]",
            "
    Lists all commands, or says how to use one of them.",
        ],
    },
    Page {
        commands: &["version"],
        parts: &[
            "
    ironbus version",
            "
    Prints the version of this program.",
        ],
    },
];

/// Whether the arguments of a command ask for its page. After `--`, they are a payload. After another flag, `-h` can be its
/// value, such as the key of a message, and nobody should believe that a page was a publish that worked.
pub(crate) fn is_wanted(args: &[String]) -> bool {
    let mut before = "";
    for arg in args.iter().take_while(|arg| *arg != "--") {
        if arg == "--help" || (arg == "-h" && !before.starts_with("--")) {
            return true;
        }
        before = arg;
    }
    false
}

/// The page of a command, if there is one.
pub(crate) fn page(command: &str) -> Option<String> {
    if command == "dev" {
        return Some(crate::dev::help());
    }
    let page = PAGES.iter().find(|p| p.commands.contains(&command))?;
    Some(format!("USAGE:{}\n", page.parts.join("\n")))
}

/// The pages of all commands.
pub(crate) fn pages() -> String {
    COMMAND_TREE.iter().filter_map(|c| page(c.name)).collect()
}

/// What these pages have between `<` and `>` after this flag, for example `dir` after `--data-dir`. `None` if it takes no value.
pub(crate) fn value_of<'a>(flag: &str, pages: &'a str) -> Option<&'a str> {
    pages.match_indices(flag).find_map(|(at, _)| {
        let after = &pages[at + flag.len()..];
        let value = after.trim_start().strip_prefix('<')?;
        let (value, _) = value.split_once('>')?;
        // `--to` is also the beginning of other flags.
        after.starts_with(char::is_whitespace).then_some(value)
    })
}

/// All commands, with a line for each.
pub(crate) fn overview() -> String {
    let mut text = "ironbus: a durable edge message queue.\n\n\
                    USAGE:\n    ironbus <command> [<flag>]...\n\nCOMMANDS:\n"
        .to_string();
    for command in COMMAND_TREE {
        let _ = writeln!(text, "    {:<16}{}", command.name, command.about);
    }
    text.push_str(
        "\n`ironbus help <command>` or `ironbus <command> --help` says how to use one of them.\n\
         `ironbus cheat` has examples.\n\n\
         `ironbus --json <command> ...` prints one JSON object instead of text (docs/CLI_CONTRACT.md).\n\
         Exit codes: 0 all is well, 1 wrong usage or refused, 2 not found, 3 there was damage,\n\
         4 the data cannot be read, 5 the broker cannot be reached or uses the data, 70 internal error,\n\
         141 nobody reads the output any more.\n",
    );
    text
}

/// What to say after an error in the arguments.
pub(crate) fn hint(args: &[String]) -> String {
    match args.first() {
        Some(command) if command != "help" && page(command).is_some() => {
            format!("See `ironbus {command} --help`.")
        }
        _ => "See `ironbus help`.".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::completion::Cmd;
    use std::collections::BTreeSet;

    /// The strings that the arms of the first `match` in a function compare with.
    fn arms(function: &str) -> BTreeSet<&'static str> {
        let source = include_str!("main.rs");
        let start = source.find(&format!("\nfn {function}(")).unwrap();
        let lines = source[start + 1..].lines().take_while(|line| *line != "}");
        let mut arms = BTreeSet::new();
        for line in lines.map(str::trim).filter(|line| line.starts_with('"')) {
            if let Some((names, _)) = line.split_once(" => ") {
                arms.extend(names.split(" | ").map(|name| name.trim_matches('"')));
            }
        }
        arms
    }

    #[test]
    fn the_reference_has_every_command() {
        let reference = include_str!("../../../docs/CLI.md");
        let has_row = |command: &&str| {
            let mut rows = reference.lines().filter(|line| line.starts_with("| `"));
            rows.any(|row| {
                let mut names = row.split(" | ").next().unwrap_or(row).split('`');
                names.any(|name| name.split(' ').next() == Some(*command))
            })
        };
        let commands = COMMAND_TREE.iter().map(|command| command.name);
        let missing: Vec<_> = commands.filter(|command| !has_row(command)).collect();
        assert!(missing.is_empty(), "docs/CLI.md has no row for {missing:?}");
    }

    /// Somebody who looks a setting up there should not believe that it does not exist.
    #[test]
    fn the_reference_has_every_setting_of_serve() {
        let reference = include_str!("../../../docs/CLI.md");
        let (_, serve) = reference.split_once("\n## `serve`").unwrap();
        let (serve, _) = serve.split_once("\n## ").unwrap();
        let has_row = |setting: &&str| {
            let mut rows = serve.lines().filter_map(|line| line.strip_prefix("| `"));
            rows.any(|row| {
                row.strip_prefix(setting)
                    .is_some_and(|rest| rest.starts_with([' ', '`']))
            })
        };
        let settings = arms("collect_serve_flags");
        let missing: Vec<_> = settings
            .into_iter()
            .filter(|setting| !has_row(setting))
            .collect();
        assert!(missing.is_empty(), "docs/CLI.md has no row for {missing:?}");
    }

    /// The flags at the beginning of the lines of a page.
    fn explained(page: &str) -> BTreeSet<&str> {
        let lines = page.lines().filter_map(|line| line.strip_prefix("    "));
        lines
            .filter(|line| line.starts_with("--"))
            .map(|line| line.split(' ').next().unwrap())
            .collect()
    }

    #[test]
    fn the_page_of_serve_has_every_setting() {
        let mut settings = arms("collect_serve_flags");
        assert!(settings.len() > 80, "{settings:?}");
        // This one is taken out before the others are read.
        settings.insert("--check-only");
        assert_eq!(explained(&page("serve").unwrap()), settings);
    }

    /// Whoever wants to set it in the file has to know that this does not work.
    #[test]
    fn a_setting_without_a_key_is_in_the_document() {
        let document = include_str!("../../../docs/CONFIG.md").replace("\r\n", "\n");
        let (_, without) = document
            .split_once("\n#### Settings without a key\n")
            .unwrap();
        let (without, _) = without.split_once("\n#").unwrap();
        let words = without.split('`').filter(|word| word.starts_with("--"));
        let without: BTreeSet<_> = words.collect();
        let keys = ironbus_core::config::KEY_TABLE.iter().map(|spec| spec.flag);
        let settings = arms("collect_serve_flags")
            .into_iter()
            .filter(|flag| !keys.clone().any(|key| key == *flag));
        assert_eq!(settings.collect::<BTreeSet<_>>(), without);
    }

    #[test]
    fn every_command_has_a_page() {
        let dispatched: BTreeSet<&str> = arms("run")
            .into_iter()
            .filter(|name| !name.starts_with('-'))
            .collect();
        assert_eq!(dispatched, COMMAND_TREE.iter().map(|c| c.name).collect());
        for command in dispatched {
            let page = page(command).unwrap();
            let usage = format!("USAGE:\n    ironbus {command}");
            assert!(page.contains(&format!("    ironbus {command}")), "{page}");
            assert!(page.starts_with(&usage) || command == "rollback" || command == "record-start");
            for arguments in [
                &["help", command][..],
                &[command, "--help"],
                &[command, "ls", "-h"],
            ] {
                let arguments: Vec<String> = arguments.iter().map(ToString::to_string).collect();
                let mut out = Vec::new();
                crate::run(&arguments, &mut out).unwrap();
                assert_eq!(String::from_utf8(out).unwrap(), page, "{arguments:?}");
            }
        }
    }

    #[test]
    fn the_pages_have_the_flags_that_the_shell_completes() {
        fn flags(command: &Cmd) -> Vec<&'static str> {
            let of_subcommands = command.subs.iter().flat_map(flags);
            command
                .flags
                .iter()
                .copied()
                .chain(of_subcommands)
                .collect()
        }
        let mut missing = Vec::new();
        for command in COMMAND_TREE {
            let page = page(command.name).unwrap();
            let is_part = |c: char| c.is_ascii_alphanumeric() || c == '-';
            let words: BTreeSet<&str> = page.split(|c| !is_part(c)).collect();
            let expected = flags(command).into_iter();
            for word in expected.chain(command.subs.iter().map(|sub| sub.name)) {
                if !words.contains(word) {
                    missing.push((command.name, word));
                }
            }
        }
        assert!(missing.is_empty(), "{missing:?}");
    }

    #[test]
    fn an_overview_lists_all_commands() {
        let mut out = Vec::new();
        crate::run(&["help".to_string()], &mut out).unwrap();
        let overview = String::from_utf8(out).unwrap();
        for command in COMMAND_TREE {
            assert!(overview.contains(&format!("\n    {} ", command.name)));
        }
        assert!(overview.lines().all(|line| line.len() <= 100), "{overview}");
        assert!(overview.lines().count() < 60, "{overview}");
    }

    #[test]
    fn only_flags_of_the_command_itself_ask_for_a_page() {
        let is_wanted = |arguments: &str| {
            let arguments: Vec<String> = arguments.split(' ').map(String::from).collect();
            is_wanted(&arguments)
        };
        assert!(is_wanted("--group workers --help"));
        assert!(is_wanted("-h"));
        assert!(!is_wanted("help"));
        assert!(!is_wanted("--key a -- --help"));
        assert!(!is_wanted("--key -h payload"));
        assert!(is_wanted("--json --help"));
        let hint = |arguments: &[&str]| {
            let arguments: Vec<String> = arguments.iter().map(ToString::to_string).collect();
            hint(&arguments)
        };
        assert_eq!(hint(&["pub", "--nonsense"]), "See `ironbus pub --help`.");
        assert_eq!(hint(&["nonsense"]), "See `ironbus help`.");
        assert_eq!(hint(&[]), "See `ironbus help`.");
    }
}
