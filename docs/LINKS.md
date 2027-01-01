# Links: copies of streams at another broker

A link copies streams from one broker to another, and goes on with each new message. For example:

- Many sites send their messages to a data center, or get some from there.
- A second data center has everything, too, in case the first one is lost.

`ironbus link` runs links. It is an ordinary client of both brokers, so it can run on any computer that reaches the two, and the
brokers need no settings for it. If it runs at a site, nobody has to reach that site from outside. A broker can also
[run links itself](#a-broker-that-runs-its-links).

- [Starting one](#starting-one)
- [A broker that runs its links](#a-broker-that-runs-its-links)
- [What a copy is like](#what-a-copy-is-like)
- [Subjects](#subjects)
- [When something breaks](#when-something-breaks)
- [What the source keeps for a link](#what-the-source-keeps-for-a-link)
- [Several links](#several-links)
- [The file](#the-file)
- [The users](#the-users)
- [What there is not](#what-there-is-not)

## Starting one

A file says what to copy. This one is for a site that sends two streams to a data center:

```toml
[[link]]
name = "site-7"
streams = ["orders", { from = "alarms", to = "site-7.alarms" }]

[link.from]
addr = "127.0.0.1:7777"

[link.to]
addr = "hub.example.org:7777"
token_file = "/etc/ironbus/hub-token"
```

The broker in `link.from` is the **source**, and the one in `link.to` is the **destination**.

```sh
ironbus link --file links.toml
```

This runs until it is stopped, and prints what happens:

```
site-7, `orders`: copying from message 0 on
site-7, `orders`: the copy is complete (1200 messages copied)
```

"Complete" means that the destination has everything that the source has at this moment. From then on, the link waits for new
messages, and copies each of them at once. It only says this again after it had to connect again.

- With `--once`, it ends when nothing is left to copy. It also ends at the first error of each stream, with one of the
  [exit codes](CLI.md#exit-codes) for that.
- With `--check-only`, it copies nothing. It only reads the file, and the secrets and certificates that the file names.

**The link has nothing to remember,** because the destination knows which message was the last one. So it writes nothing to the disk.
It can be stopped at any time, and go on later, on another computer, too. It can even run twice, for example on two computers, so that
one of them goes on if the other one fails.

## A broker that runs its links

A broker can run links itself, so that there is no other program to look after:

```sh
ironbus serve --data-dir /var/lib/ironbus --links-file /etc/ironbus/links.toml
```

The file is the same. It also has to say how to reach the broker that runs the links, for example at `127.0.0.1:7777`, and which user to
take if that one wants a login. All paths in it should be complete.

- The broker does not depend on its links. If one does not work, the broker serves its clients all the same, and `/readyz` does not
  change. The link tries again and again.
- What happens is in the [log](METRICS.md#logs) of the broker. The [metrics](METRICS.md#links) say whether each stream is being copied,
  and how many messages the destination does not have yet. There are [alerts](MONITORING.md#alerts) for that.
- The broker reads the file when it starts, and does not start if something is wrong with it. `ironbus config validate` and
  `serve --check-only` say that before. After a change of the file, start the broker again.
- All brokers of a [cluster](CLUSTER.md) need the same links, but only the one that serves the clients runs them. If another one takes
  its place, that one goes on with them. They can have the same file, with an address that is right on each of them, such as
  `127.0.0.1:7777`.
- Each stream takes up to about 6 MiB of memory, or more if there are messages of more than 1 MiB. With `--ram-ceiling-bytes`, a link
  has less on its way at a time, and [counts](RAM_BUDGET.md#10-links-opt-in-1075) for that limit. The profile `edge-tiny` has room for
  five streams. If there can only be one open transaction (`--max-prepared 1`), these are 42.

## What a copy is like

- It has **the same messages in the same order, and none of them twice**, whatever has failed in between. The few exceptions are
  [below](#when-something-breaks).
- Each message has the same key, headers, subject, content and time. If consumers get it only after some time, or only for some time, this is
  the same, too.
- Consumers read it like any other stream, with groups of their own. The positions of the groups at the source are not copied. The
  messages can have other offsets than at the source.
- It is a moment late. When the source has confirmed a message, the destination does not need to have it yet. So if the source is lost
  for good, the last messages can be missing in the copy. If that must not happen, use a [cluster](CLUSTER.md).
- The destination makes the stream if it is not there. It does not keep others from publishing into it.

## Subjects

A message that was published with a [subject](CLIENT_SDKS.md#subjects-nats-style-routing--rust--go) has the same one in the copy.

A consumer that only wants some subjects does not name a stream, so the destination has to know in which one they are. The link does not
tell it, because the subjects can be bound to another stream there. Say it once with a client that has the scope `admin`:

```rust
client.bind_subject("orders", "orders.>")?;
```

Or, while the destination is stopped, with `ironbus stream bind 'orders.>' orders --data-dir /var/lib/ironbus`. From then on, what others
publish there with these subjects goes to this stream, too.

If the user of the link belongs to a [tenant](AUTHENTICATION.md#tenants) at one of the brokers, the link calls the streams and the subjects
there what this tenant calls them, like any other client. If the stream belongs to another tenant, the user needs its subjects as well as
the stream. The copy lacks the subjects that the user cannot see at the source. At the destination, the link does not get past a message
whose subject the user must not use, and says so.

## When something breaks

After an error, the link tries again, first after a second, and then after twice the time before, up to 30 seconds. It prints what is
wrong each time.

| What happens | What the link does |
| --- | --- |
| The link, a broker, or the network between them fails | It goes on where it was. Nothing is missing, and nothing is there twice. |
| The power of the destination fails while its disk writes | It goes on with the first message that the destination can have lost. Nothing is missing. If the disk had already written some after that one, these are there twice, so that the last ones are in the right order. |
| The destination has lost its disk, or is a new broker | It copies everything again that the source still has. |
| The destination was restored from a backup | It copies everything again that is not in the backup. |
| The source was restored from a backup, or its disk has lost the last messages | It goes on with what the source has now. What the source has lost stays in the copy, and a few messages can be there twice. |
| The stream was removed at the source and made again | It adds all messages of the new one to the copy. |
| Messages were deleted at the source before they were copied, or are damaged there | It leaves them out, and says which ones they are. |
| A message is too large | Only the very largest ones are (about 16 MiB), because a copy needs a few bytes more. It leaves it out, and says which one it is. |
| The destination cannot have the subject of a message | It leaves the message out, and says which one it is. This only happens to subjects that have all 32 possible parts already, if the user of the link belongs to a tenant at the destination: its name is one more part. |
| The destination has no room | It waits, and tries again. |

## What the source keeps for a link

The link reads a stream with a group, which is called `link-` and the name of the link. The source treats it like any other group:
when it [deletes old messages](USAGE.md#bounding-disk-use), it keeps those that the link has not copied yet. So if the link is not
there for a long time, the source needs room for everything that comes in the meantime. With `--disk-full-policy drop-oldest`, it
deletes the oldest messages when it is full, copied or not.

**If you give up a link, or change its name, remove its group.** Otherwise the source keeps messages for it for good. While the source
is stopped:

```sh
ironbus group rm link-site-7 --stream orders --data-dir /var/lib/ironbus --force
```

Or start it with `--group-expiry-ms`, which removes each group that nobody has used for some time.

## Several links

- A file can have many links. Each of them begins with `[[link]]`, and has a name of its own.
- **From many sites into one stream:** each site has a link to the same stream, for example with
  `{ from = "orders", to = "all.orders" }`. The messages of each site stay in their order.
- **From one stream to many places:** each place has a link of its own.
- **In both directions:** each site needs a stream of its own at the other one, as with `site-7.alarms` above. If a copy came back to
  the stream that it is from, it would be copied again and again. A file in which this happens is refused. But the link does not notice
  it if it takes several files, or if the file has two addresses for the same broker.

Each stream needs a connection to both brokers, which counts for their `--max-connections`. At most 1 MiB or 2,048 messages of it are
on their way at a time. So if an answer takes 100 ms, about 10 MB in a second are the most. (It is less if the link runs in a broker with
a `--ram-ceiling-bytes`.)

## The file

| Key | Meaning |
| --- | --- |
| `name` | Required. The name of the link: 1 to 64 letters, digits, `-`, `_` and `.`. |
| `streams` | Required. The streams to copy: a name, or `{ from = "...", to = "..." }` if the copy has another one. The default stream is `""`. |
| `link.from`, `link.to` | Required. The source and the destination, with the keys below. |

| Key of `link.from` and `link.to` | Meaning |
| --- | --- |
| `addr` | Required. The address of the broker for clients. For a cluster, it can be a list with commas in between, and the link finds the broker that serves clients. |
| `token_file`, or `user` and `password_file` | The login. Only the user who runs the link may have access to the files (`chmod 600`). |
| `tls_ca` | Connects with TLS, and trusts the certificates in this file. Needs a build with the `tls` feature, which the released binaries are not. |
| `tls_server_name` | The name that the certificate of the broker must have, if it is not the host in `addr`. |
| `tls_client_cert` and `tls_client_key` | A client certificate. It is also the login if there is no other. |

The link reads the file once, when it starts. It reads the secrets and certificates again each time it connects, so they can be changed
while it runs. The current [context](CLI.md#context-any-platform) does not count here. A path that does not begin with `/` starts at the
directory in which `ironbus` was started.

Without TLS, whoever is between the link and a broker can read the login and all messages. Then use a VPN, or a network that nobody
else is in.

## The users

If a broker wants a login, the user of the link needs one [scope](AUTHENTICATION.md#the-three-authorization-scopes): `subscribe` at the
source, and `publish` at the destination.

## What there is not

**A stream with partitions or priority levels cannot be copied yet** ([#1426](https://github.com/ELares/IronBus/issues/1426)), and neither
can a named stream of a source with `--storage-mode shared-wal`.

The destination can have all of this. But then a few messages can be there twice after a restart of the destination. The same goes for a
destination with more numbered producers than its `--dedup-max-producers`. And with `--storage-mode shared-wal`, only its default stream
can have messages with subjects: the link does not get past the first one for another stream.

Some more details:

- If the source has a relaxed `--durability-level`, its default stream counts as another one after each start. So a few messages can
  be there twice then.
- If the source has `--compact`, the link copies what that has left. If the link is not there for more than a day, it can miss that a key
  was deleted ([COMPACTION.md](COMPACTION.md)).
- A message keeps its time. So if the destination has `--max-age-ms`, it can delete an old one at once.
- For a message with a delay, the clock of the link's computer counts. If the rest of the delay is longer than the `--max-delay-ms`
  of the destination, the link only goes on when it is short enough, or when that setting is raised.
- Dead letters are not copied, and transactions only once they are committed.
- If the source compresses with `zstd`, the destination and the Rust clients that read the copy have to be built with that feature, too.
- Both brokers have to be newer than version 0.1.0.
