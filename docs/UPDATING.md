# What an update from version 0.1.0 changes

Version 0.1.0 is from July 2026. The [changelog](../CHANGELOG.md) has everything that has changed since then, which is far too
much to read before an update. This is the short list: what can keep a broker from starting, what programs and scripts may
trip over, and what the broker does differently without being asked. If you have a [rolling release](DISTRIBUTION.md), a
part of this is not new to you. But some things that came after 0.1.0 have changed once more, and only the changelog says so.

The data needs nothing. A new broker goes on with the directory of an old one, but an old one does not understand
everything that a new one writes ([COMPATIBILITY.md](COMPATIBILITY.md#updating-and-going-back)).

## Before the update

1. **Make a backup** with `ironbus backup`, while the broker is stopped. It is the only safe way back to version 0.1.0.
2. **Let the new program look at your settings and at your data.** Neither command changes anything, and the old broker can
   go on running:

   ```sh
   ./ironbus-new serve --check-only --data-dir /var/lib/ironbus   # and all flags and variables of your broker
   ./ironbus-new migrate --data-dir /var/lib/ironbus
   ```

3. **Update the broker before the clients.** Clients of version 0.1.0 work with a new broker, with
   [two exceptions](#clients-of-version-010). Some functions of the new clients need a new broker.
4. If you use the dashboard or the alerts in [`packaging/grafana`](../packaging/grafana), import them again.

[OPERATIONS.md](OPERATIONS.md) has the steps of the update itself.

## A broker that does not start any more

| Reason | What to do |
|---|---|
| The file for `--auth-config` has a key that the broker does not know, or a value of the wrong type, or two users share a name or a token. | Correct it. The broker ignored such mistakes, and nobody was told. |
| `[auth]`, `[observability]` or `[compression]` in the config file have a key that the broker does not know. | Correct it. With `--allow-unknown-config`, it is only a warning. |
| The broker has a certificate and an address that other hosts can reach, but no login (builds with the feature `tls`). | Add `--auth-config` or `--tls-client-ca` ([AUTHENTICATION.md](AUTHENTICATION.md)). |
| The settings need more memory than `--ram-ceiling-bytes` allows. The estimate left out much of what a broker can need for messages in delivery, for producers that number their messages, for transactions, and for a compaction. | The error says how much is needed. Raise the ceiling, or lower `--max-in-flight`, `--max-groups`, `--dedup-max-producers` or `--max-prepared` ([RAM_BUDGET.md](RAM_BUDGET.md)). |
| One of the flags for links between clusters is there: `--mirror`, `--source`, `--cluster-domain`, `--cluster-link`, `--leaf-hub`, `--leaf-mirror`, `--leaf-forward`, `--leaf-hub-serve`, `--gateway-domain`, `--gateway`, `--federate`. | They are gone, because no client could read what they had copied. [`ironbus link`](LINKS.md) copies streams from one broker to another. |
| It belongs to a cluster. | The [cluster mode](CLUSTER.md) is a new one, and it cannot go on with the files of the old one. Set the cluster up anew. It can begin with the backup of a single broker. |

If a file with messages is damaged, the error now says which one, and what to do ([RECOVERY.md](RECOVERY.md)). If it belongs to a
named stream, the broker starts, and only this stream is missing.

## What the broker does differently

- **`--disk-full-policy drop-oldest` deletes messages in every kind of stream, and also when the disk is full.** So does
  `--profile throughput`, which sets this policy: once the disk is full, the oldest messages go, read or not. If that must
  not happen, add `--disk-full-policy drop-new`.
- **It keeps a part of the disk free**: 5 %, but at most 64 MiB (`--min-free-bytes`). It refuses new messages before that is
  used up, so that consumers can still save what they have done.
- **Retention by age works without new messages.** `--max-age-ms` also deletes what is in the newest file of a stream, and
  in streams that nobody publishes to any more. As before, it deletes nothing that a consumer group still waits for.
- **A consumer group counts from its first subscription on**, for `--max-groups` and for what retention keeps, and no longer
  from its first request for messages on. Once it has asked for messages, it also counts after a restart, even if it has not
  confirmed any.
- **Transactions that nobody ends are rolled back after 15 minutes** (`--txn-timeout-ms`).
- **`msg_id` and the numbers of a producer count in every stream**, and not only in the default one. A repeated message is
  stored once.
- **`--storage memory`: `--max-total-bytes` is one limit for all streams together.** A broker with many streams may need a
  higher one.
- **`--compact` goes through the whole log again and again**, and not only through its oldest files.
- **All messages are compressed**, and not only those of the default stream (`--compression none` turns it off).
- **It looks for damage on its disk once a day**, and [says what is damaged](RECOVERY.md#the-broker-looks-for-damage-itself-1451).
- **A stream takes no more messages if somebody removes, replaces or empties the file that they go to**, for example with
  `logrotate`. [This file can still be saved](RECOVERY.md#87-the-runbook-a-file-of-a-running-broker-is-gone) then. In 0.1.0,
  nobody noticed it, and the next start did not find the messages.
- **It has a [log](METRICS.md#logs)**, one line for each event, on standard error. `--log-level` makes it say less.

## Programs that use a client

### Requests that are refused now

Before, most of these were accepted and then went wrong without a word.

| Request | Error |
|---|---|
| A message with more than 16,842,722 bytes, with its key and headers. No consumer could have got it. | `message too large` |
| A name of a stream with more than 127 bytes, or of a group with more than 120. No file could have such a name. | `ERR_INVALID_STREAM_NAME`, `ERR_INVALID_GROUP_NAME` |
| A numbered message in a named stream after a gap, or with an old epoch. A producer has to count separately for each stream. | `ERR_OUT_OF_ORDER_SEQUENCE`, `ERR_PRODUCER_FENCED` |
| A message whose idempotency block has neither a `msg_id` nor a number, or whose producer id begins with a zero byte and `ironbus-`. | a text that says so |
| A second prepare with the id of an open transaction and another message, or a rollback after the message was delivered. | `ERR_TXN` |
| A subscription that cannot work, for example to a named stream without the name of a group. Its fetches failed before. | `ERR_UNSUPPORTED_SUBSCRIPTION`, `ERR_INVALID_GROUP_NAME` |
| A streaming fetch from after the end of the stream. | `ERR_OFFSET_OUT_OF_RANGE` |

### Other differences

- A fetch with a time limit (`expires`) waits for a message, for 30 seconds at most. Before, it returned at once.
- A producer that waits for a consumer (level 2) hears what became of its message. Before, it also heard `Consumed` if the
  message had expired or was rejected, as soon as a later one was confirmed.
- A message with `timestamp_ms: 0` gets the time of the broker, and not January 1970.
- A client can take as long as it likes between two requests. Before, it lost its connection after 30 seconds.
- The broker asks all producers that listen for a group what became of its transactions. So each of them has to know all
  transactions of the group.

### The Rust libraries

The version is still `0.1.0` in the repository, but the functions are others in some places, so a program may not compile
at first:

- `ClientConfig`, `StreamConsumerConfig`, `Message` and `Fetch` have new fields. Write `..Default::default()` at the end.
  `ClientConfig::default_ack_level` is gone, because it had no effect.
- `streaming_consumer(stream, group)` takes the name of the stream first, subscribes by itself, returns a `Result`, and goes
  on where the group has got to. `StreamConsumerConfig::start` replaces `start_offset`.
- `stream_info` returns a struct. `Client::produce_to_leader` is gone, because the clients find the leader when they connect.
- The switches in `ClientConfig` such as `understands_streams` are on by default, so a program gets batches and can use named
  streams without them.
- The async client keeps to its time limits (`connect_timeout`, `read_timeout`, `write_timeout`), so its runtime needs tokio's
  timer (`enable_all`). `fetch_batch` takes a `Duration`.

Old Go programs compile with the new Go client, unless they use `ErrCodeMirrorReadOnly` or `ErrCodeNotEnoughISR`, which are gone.
It can only read named streams from a new broker.

### Clients of version 0.1.0

They work with a new broker, except for this:

- A Rust client that repeats a message to a named stream or by subject reports an error, because it does not know the answer
  "I have it already". The message is stored.
- A consumer that asks the broker to wait for longer than it waits itself loses its connection if there is no message.

## Scripts that read what `ironbus` prints

- `dlq ls`, `group ls`, `group info`, `group reset`, `stream ls`, `stream info` and `admin consumer-reset` have a new form of
  their JSON output (`v2` in the field `schema`), because they show all streams now.
- The lines of `sub`, `peek` and `dump` say the subject of a message if it has one, those of `sub` in front of the payload.
- `top` has a line for the messages of all streams, and `report groups` has a column for the stream.
- `report` and `server` need `--health-addr`, or a context that has one. They asked the wrong port before.
- `verify` and the other offline commands look at all streams, so they may find damage that nobody knew of.
- `backup` refuses a directory that already has a backup, and data with damage that nobody has accepted.
- `admin dlq-redrive` gives the messages the current time, so that a time to live does not delete them at once.
  `--keep-timestamps` keeps the old one.
- After a mistake in a command, there is only the message, and no longer the help for all commands.

## Metrics

- Most of them count all streams now, and not only the default one: messages and bytes that were published, syncs, messages in
  delivery, and what a start has lost. So they go up after an update, and an alert may fire for a named stream.
- `ironbus_group_*` have a line for each group of each stream, with a label `stream` for named ones. `ironbus_consumer_lag` is only
  about the group without a name, and 0 if nobody uses that.
- `ironbus_physical_bytes_written` is everything that the broker writes, in blocks of the disk. So it is much higher than before.
- Gone: `ironbus_fsync_seconds` and `ironbus_append_duration_seconds` (use `ironbus_fsync_duration_seconds`),
  `ironbus_consumer_lag_records` (use `ironbus_group_consumer_lag`), and those of the old cluster mode.
