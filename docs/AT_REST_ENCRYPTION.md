# Encryption at rest

A broker can encrypt the messages that it writes to its disk (#108, #780). Whoever gets the disk or a copy of it, but not
the key, cannot read them. It is off by default, and without a key nothing about the files changes.

Only a build with the feature `encryption` can do it. The released programs do not have this feature. It adds no C code to
the program.

## Switching it on

```sh
cargo build --release -p ironbus-cli --features encryption
(umask 077; head -c 32 /dev/urandom > at-rest.key)
ironbus serve --data-dir ./data --encryption-key-file at-rest.key --encryption-key-id 1
```

| Flag | Variable | In `[encryption]` of the config file | Meaning |
|---|---|---|---|
| `--encryption-key-file <file>` | `IRONBUS_ENCRYPTION_KEY_FILE` | `key_file` | The key: a file of exactly 32 bytes that only its owner has access to (`chmod 600`). The broker reads it when it starts, and never again. |
| `--encryption-key-id <n>` | `IRONBUS_ENCRYPTION_KEY_ID` | `key_id` | Any number above 0 that stands for this key. It is written to the disk, the key is not. |

- **Start with an empty data directory.** With a key, the broker refuses to start if there are messages that are not
  encrypted. Nothing encrypts them later (#1173).
- **Keep a copy of the key in another place.** Without the key, nobody can read the messages any more.
- **A data directory keeps its key.** It cannot be changed yet (#1173).
- Both settings belong together. The broker refuses to start with only one of them, and a build without the feature refuses
  both. So a broker that is told to encrypt never runs without it.
- `ironbus config validate` and `ironbus serve --check-only` check the key file, too.

When the broker has started, it says `encryption: the messages on the disk are encrypted with the key 1`.

## What is encrypted

| On the disk | Encrypted |
|---|---|
| Messages: their payload, headers, key and subject, wherever they are: in all kinds of streams, among the dead letters, and in transactions | yes |
| Why a message became a dead letter, and for which group; the ids of transactions; which stream a message in a shared log belongs to | yes |
| Size, time and offset of each message | no |
| Names of streams and groups, patterns of subjects, and how far each group is | no |
| The ids of producers that number their messages, and their last numbers | no |
| Dictionaries for the compression (`dicts/`), which have pieces of the messages that they were made from | no |

So somebody who gets the disk still learns how many messages there are, how long each of them is, and when it came.
Messages are compressed before they are encrypted, and the length of a compressed message says a little about its content.

## Commands for a stopped broker

Some commands need the key, too. They take it with the same flag, or from the same variable:

```sh
ironbus dlq peek --data-dir ./data --encryption-key-file at-rest.key
```

These are the commands that read messages (`ironbus peek`, `dump`, `dlq ls`, `dlq peek`, `dlq redrive`, `repair --apply`),
those that make a stream (`stream create`, `stream bind`), and with `--storage-mode shared-wal` also `verify`, `stream ls`,
`stream info`, `group ls`, `group info` and `group reset`. The number of the key is in the data directory, so they do not ask
for it.

The other commands need no key, for example `scrub`, `backup`, `dlq purge` and `stream purge`. A backup is encrypted like the
data directory, and takes the same key.

## What does not work with it yet

**`--compact`, clusters, and links to other clusters** (#1173). They would store messages without encryption, so the broker
does not start with them and a key.

Streaming consumers work. But the broker has to decrypt what it sends, so it cannot use `sendfile`.

## What it does not protect against

- **A key next to the disk.** Whoever steals a computer with the key on it can read everything. Keep the key on another
  medium, or let a system for secrets put the file in place for the start.
- **Somebody who controls the running broker** or can read its memory. The key and the messages are there.
- **Somebody who can write to the disk.** Changed and invented messages are found out. But it is not always found out if
  messages or whole streams are deleted, exchanged for others of the same broker, or put back from an older copy, nor if the
  files are changed that are not encrypted.
- **The network.** That takes TLS ([TRANSPORT.md](TRANSPORT.md)).

## When the broker refuses to start, or a message

| Text | Reason |
|---|---|
| `segment N is encrypted, but there is no key for encryption at rest` | The two settings are missing. |
| `cannot decrypt segment N: it needs the key with the id X, which is not there` | `--encryption-key-id` is another one. |
| `cannot decrypt segment N: the key with the id X is not the one that it was encrypted with` | The file has another key. |
| `segment N is not encrypted, …` | There are messages from a time without a key. |
| `cannot decrypt segment N: somebody without the key has changed the record or put it in the place of another one` | The checksums are right, and the key is, too. So this is no damage of the disk. Consumers get this error instead of the message, and do not get past it. `ironbus group reset` moves a group to a later one. |

The first four end the start before anything in the stream is changed. Damage of the disk is found without the key, and treated
as without encryption ([RECOVERY.md](RECOVERY.md)), with one exception: the header of an encrypted segment cannot be restored
if it is damaged, because nothing else says which key the segment needs.

## The format

An encrypted segment has version 3 and the flag `SEGMENT_FLAG_ENCRYPTED` in its header, so older versions of the broker refuse
it. The header also has the cipher (`aead_suite`), the number of the key (`key_id`), and four bytes that tell this key from
another one with the same number (`key_check`). All records of such a segment are encrypted
([CONTRACTS.md](CONTRACTS.md#segmentheader-on-disk-64-bytes)).

An encrypted record looks like an ordinary one with the flag `ENCRYPTED`, with the sequence and the time of the message, without
a key and headers, and with this payload:

```
nonce (24 bytes) | the encrypted record | tag (16 bytes)
```

The encrypted record is the complete record that would be in the segment without encryption, with its own header, key, headers,
payload and checksums. So a message takes 84 bytes more on the disk (92 from about 64 KiB on): 40 for the nonce and the tag,
and 44 (52) for the frame around them.

The checksums of the frame are about the encrypted bytes, so nothing that looks for damage needs the key.

**The cipher** is XChaCha20-Poly1305 (`chacha20poly1305`, in Rust). It is the only one. It needs no special instructions of the
processor to be fast and to take the same time for every key.

**The nonce** is a random number for each record. No two records may have the same one with the same key: together, they would
give away much of their content, and let somebody forge others. With 24 bytes this does not happen: after 2^64 messages, the
chance that any two of them have got the same one is below 2^-64. A counter or the position would be shorter, but these repeat
as soon as two logs share a key, a record that was refused or not finished makes place for another one, or a copy of the data
directory goes on by itself. The numbers come from the operating system, 64 at a time. If it has none, the publish is refused.
There is one exception: if a virtual machine is copied while it runs, with its memory, both copies use the rest of these 64.

**The position** of a record is checked when it is decrypted: its own sequence number must be the one of its place in the
segment. So a record that somebody puts in the place of another one of this log is found out.
