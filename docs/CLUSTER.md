# A cluster of brokers

A cluster is three or five brokers that all have the same messages. One of them serves the clients. If its computer breaks
down, another one goes on after a few seconds, with everything that was confirmed.

- [Starting one](#starting-one)
- [In a container](#in-a-container)
- [In Kubernetes](#in-kubernetes)
- [Beginning with a backup](#beginning-with-a-backup)
- [Clients](#clients)
- [What is safe](#what-is-safe)
- [When a broker is gone](#when-a-broker-is-gone)
- [Adding a broker](#adding-a-broker)
- [Removing a broker](#removing-a-broker)
- [A lost disk](#a-lost-disk)
- [Damaged files](#damaged-files)
- [Watching it](#watching-it)
- [Settings](#settings)
- [The data directory](#the-data-directory)
- [What there is not](#what-there-is-not)

## Starting one

Every broker needs a number, a computer and a data directory of its own. This is number 1 of three:

```sh
ironbus serve --data-dir /var/lib/ironbus --addr 10.0.0.1:7777 \
  --auth-config /etc/ironbus/users.toml --insecure-plaintext-wire \
  --cluster-id 1 \
  --cluster-peer 1=10.0.0.1:7400 --cluster-peer 2=10.0.0.2:7400 --cluster-peer 3=10.0.0.3:7400 \
  --cluster-secret-file /etc/ironbus/cluster.secret --insecure-plaintext-peers
```

The two others have the same flags with `--cluster-id 2` and `3`, and an `--addr` of their own.

- `--cluster-peer` says where the brokers reach each other. Names work as well as numbers, for example
  `1=broker-1.example.com:7400`. A broker looks them up again each time it connects.
- `--cluster-secret-file` is the same file for all of them: `head -c 32 /dev/urandom > cluster.secret`, and
  `chmod 600 cluster.secret`. Without it, whoever reaches port 7400 can pretend to be one of the brokers.
- `--insecure-plaintext-peers` says that you know that nothing encrypts what the brokers send each other, which is all
  messages. A private network or a VPN has to protect this port. See [TRANSPORT.md](TRANSPORT.md#25-the-port-for-the-other-brokers-of-a-cluster).
- `--insecure-plaintext-wire` says the same about the clients. With certificates (`--tls-cert`, `--tls-key`), you
  don't need it.

The same settings can be in the [config file](CONFIG.md#cluster-cluster) or in
[environment variables](CLI.md#environment-variable-mapping-and-precedence-89), so the package and the container image do not
need another command for a cluster:

```sh
IRONBUS_CLUSTER_ID=1
IRONBUS_CLUSTER_PEER=1=10.0.0.1:7400,2=10.0.0.2:7400,3=10.0.0.3:7400
IRONBUS_CLUSTER_SECRET_FILE=/etc/ironbus/cluster.secret
IRONBUS_INSECURE_PLAINTEXT_PEERS=true
```

**At the first start, all brokers have to be there at the same time.** They wait for each other, and say in the log which one
is missing. Later, more than half of them are enough.

A broker that has run without a cluster cannot join one with its data directory, because the others don't have its messages. But
a new cluster [can begin with them](#beginning-with-a-backup).

An odd number of brokers is best. Three go on without one of them, and so do four. Five go on without two. You can
[add](#adding-a-broker) and [remove](#removing-a-broker) some later.

To try it out on one computer, use three data directories and loopback addresses such as `127.0.0.1:7401`. Then neither the
secret nor the two `--insecure` flags are needed.

## In a container

The address that the others know is often the one of the computer around a container. A broker in there cannot listen on it. So
`--cluster-listen` says that it listens on all addresses of the container, and this port is published, too. With
[the image](DISTRIBUTION.md#starting-it), this is number 1 of three:

```sh
docker run -d --name ironbus -p 10.0.0.1:7777:7777 -p 10.0.0.1:7400:7400 \
  -v ironbus-data:/var/lib/ironbus -v /etc/ironbus:/etc/ironbus:ro \
  -e IRONBUS_AUTH_CONFIG=/etc/ironbus/users.toml -e IRONBUS_INSECURE_PLAINTEXT_WIRE=true \
  -e IRONBUS_CLUSTER_ID=1 -e IRONBUS_CLUSTER_LISTEN=0.0.0.0:7400 \
  -e IRONBUS_CLUSTER_PEER=1=10.0.0.1:7400,2=10.0.0.2:7400,3=10.0.0.3:7400 \
  -e IRONBUS_CLUSTER_SECRET_FILE=/etc/ironbus/cluster.secret -e IRONBUS_INSECURE_PLAINTEXT_PEERS=true \
  ghcr.io/elares/ironbus
```

- Each computer needs the same two files in `/etc/ironbus`. They have to belong to the user of the image
  (`chown 65532 users.toml cluster.secret`).
- If the port for clients is published with another number than `7777`, the brokers have to know that:
  `-e IRONBUS_CLUSTER_PEER_CLIENT=1=10.0.0.1:7801,2=10.0.0.2:7801,3=10.0.0.3:7801`.
- For the one start with `--cluster-join` ([a new broker](#adding-a-broker), or [one that has lost its disk](#a-lost-disk)), add
  `serve --cluster-join` at the end. When the broker is ready, replace the container by one without that.

## In Kubernetes

[packaging/kubernetes/ironbus.yaml](../packaging/kubernetes/ironbus.yaml) is an example with three brokers, for Kubernetes 1.32 or
newer. Its first lines say how to make the users and the secret of the cluster. Programs connect to `ironbus:7777`, and those in
another namespace to `ironbus.<namespace>:7777`.

**For an update,** change `image`, and apply the file again. Kubernetes replaces one pod after the other, and waits each time until all
is well again. The same goes for each other change, and for `kubectl rollout restart statefulset/ironbus`.

**If a volume is lost,** delete its claim and its pod, here those of number 2. The next pod gets an empty volume, and its broker gets
everything from the others:

```sh
kubectl delete pvc data-ironbus-2 --wait=false
kubectl delete pod ironbus-2
```

For this, all pods have `--cluster-join` all the time. [Elsewhere](#a-lost-disk), don't do that. But here, no pod starts without its
volume, so an empty one is really new.

**For more brokers,** take two steps, because those that are there have to know the new ones first:

1. Add the new ones to `IRONBUS_CLUSTER_PEER`, for example `4=ironbus-4.ironbus.$(NAMESPACE):7400` and the same for 5, and apply the
   file. Wait until `kubectl rollout status statefulset/ironbus` says that this is complete.
2. Then set `replicas` to 5, and apply it again.

Both at once does not work: the new ones wait for the others, and Kubernetes only goes on with the others when the new ones are ready.
Set `replicas` back to 3 then, apply the file, and go on with the second step when that is complete.

**For fewer brokers,** [remove those with the highest numbers from the cluster](#removing-a-broker) first, because Kubernetes ends their
pods. This needs a user with the scope `admin`:

1. Remove number 5, and then number 4:

   ```sh
   kubectl exec -i ironbus-1 -- ironbus cluster remove 5 --addr ironbus:7777 --user admin --password-file - < password
   ```

   If it is the one that serves the clients, delete its pod, wait until it is ready again, and repeat the command.
2. Set `replicas` to 3, take both out of `IRONBUS_CLUSTER_PEER`, and apply the file.
3. Delete their claims, `data-ironbus-4` and `data-ironbus-5`. Otherwise, brokers with these numbers would get the old files again,
   and the others would not take them in.

## Beginning with a backup

A new cluster can begin with everything that a single broker has stored, by way of a [backup](CLI.md#backup--restore-offline-unix-only-in-v1):

1. Stop the single broker, and make a backup of its data directory.
2. Restore it with `--cluster-id`. That makes the data directory of the broker with this number:

   ```sh
   ironbus backup --data-dir /var/lib/ironbus --out /mnt/backup
   ironbus restore --from /mnt/backup --data-dir /var/lib/ironbus-cluster --cluster-id 1
   ```
3. Start all brokers of the cluster as [above](#starting-one), the others with empty data directories.

This broker serves the clients at first, and the others get all files from it. **Until `ironbus server check` says for all of them that
all is well, only this one has the messages.** Keep the backup until then.

It is the same **if more than half of the brokers have lost their disks**. Then the others cannot go on, but one of them can be the
beginning of a new cluster. If several are left, make a backup of each. It says which term and which number the last change has that this
broker knows: take the one with the highest term, and if several have that, the one with the highest number. All others need empty data
directories. What was confirmed in the last moments can be missing, because the brokers that are left may not have heard of it.

## Clients

Clients should know all brokers: `--addr 10.0.0.1:7777,10.0.0.2:7777,10.0.0.3:7777` for the commands, and
[the same list](CLIENT_SDKS.md#errors-and-clusters) for the client libraries. They find the one that serves clients by
themselves, because the others tell them its address.

This address is the host in `--cluster-peer`, with the port in the `--addr` of that broker. If clients need another one, for
example because they are in another network, say so with `--cluster-peer-client 1=broker-1.example.com:7777`, and the same
for the others.

If a connection ends, connect again. A message that was not confirmed until then may be stored or not. Send it again, and
[with a number](CLIENT_SDKS.md#produce) if it must not be there twice.

## What is safe

**A message is confirmed when it is on the disks of more than half of the brokers.** So a confirmed message is lost only if
the disks of more than half of the brokers are lost.

This is about everything that a broker stores, and not only messages: streams with or without partitions and priority levels,
subjects, how far each group has read, which messages it has confirmed, dead letters, open transactions, and the numbers of
producers. The next broker finds it as after a crash of its own. In particular, some messages that a consumer has already
got can come a second time.

A broker that is cut off from the others stops serving clients. It cannot confirm anything in the meantime, because that takes
more than half of the brokers.

## When a broker is gone

| What happens | What clients see |
|---|---|
| One of the brokers that do not serve clients is gone | Nothing. |
| The one that serves clients is stopped (SIGTERM) | It hands over to another one first. Connections end, and clients can go on in less than a second. |
| It crashes | Connections end. The others wait for 2 to 4 seconds before one of them goes on, and clients find it within another half a second. |
| It hangs, or its computer loses its power or its network | The same, but no connection ends. A client that waits for an answer only gives up when its own time is over: after 30 seconds in the Rust clients (`read_timeout`), and at the deadline of the context in Go. A client that connects to a hanging broker first goes on to the next one after 10 seconds. |
| Its disk hangs for more than 4 seconds | It lets another one go on. |
| More than half of the brokers are gone | Nobody serves clients until enough of them are back. |

A broker that comes back gets what it has missed by itself, also if it has another address now. After a break in the network, or if
its computer was gone, it can take about 10 seconds until the others have noticed that their old connections to it are dead, and
have made new ones.

For an update, [stop and start one broker after the other](OPERATIONS.md#the-brokers-of-a-cluster),
and wait each time until `ironbus server check` says that all is well.

**If it was away for long, it gets all files of the broker that serves clients.** The brokers only keep the
[last changes](#the-data-directory). This happens by itself, and the log of both brokers says so. The old files are deleted first,
so the disk does not need more space for this. But until the last file is there, this broker has nothing. It is not ready
(`/readyz` is `503`), and does not count as one that has a copy of the messages. With three brokers, both others are needed
in the meantime. If a copy is interrupted, it begins again from the start.

## Adding a broker

A cluster can get more brokers while it serves clients. For example, these are number 4 and 5 of a cluster that has had three:

1. Add a `--cluster-peer` for each new broker to the flags of all that are there, and
   [start them again](OPERATIONS.md#the-brokers-of-a-cluster) one after the other. Each of them may have to reach the new ones
   later. Until those are there, nothing else changes: the cluster still has three brokers.
2. Start the new ones with empty data directories, with the same `--cluster-peer` flags, a `--cluster-id` of their own, and
   `--cluster-join`.
3. When `ironbus server check` says for a new one that all is well, it has everything, and counts like the others.

A new broker gets all files, and then the latest messages. Until it has nearly all of them, it does not count: a message is confirmed as
soon as before. From the next start on, it does not need `--cluster-join`, and [should not have it](#a-lost-disk).

If the cluster does not take it in, its log says why, and so does the log of the broker that serves clients. For example, there may be
one that does not know the address of the new one yet.

A cluster can also begin with one broker, whose only `--cluster-peer` is itself. It confirms messages alone, and two more can come
later. **Add both of them soon after each other**, because two brokers cannot go on if one of them is gone.

## Removing a broker

This takes number 3 out of the cluster for good:

```sh
ironbus cluster remove 3 --addr 10.0.0.1:7777,10.0.0.2:7777,10.0.0.3:7777
```

The others don't have to be started again for this, and clients notice nothing. When the command has ended without an error, stop
number 3 if it is still running. Until then, its `/readyz` is `503` and says that it was removed. Nobody needs its files any more.

**It also helps if a broker is gone and does not come back,** because it still counts. Five brokers of which two are gone cannot lose
another one. Without those two in the cluster, the three others can.

- **Don't delete anything before the command says that it is done.** The others have to go on without this broker. So most of them
  must have everything before that, and know about it after that. If this takes longer than 10 seconds, the command ends with 1, and
  says what it waits for. Then repeat it.
- The broker that serves the clients cannot be removed. [Start it again](OPERATIONS.md#the-brokers-of-a-cluster), so that another one
  does that, and then repeat the command.
- More than half of all brokers have to agree, this one included. So of two brokers, one can only be removed while both are there.
- If the brokers have a login, this needs a user with the scope `admin` who does not belong to a
  [tenant](AUTHENTICATION.md).
- The others don't need the `--cluster-peer` of this one any more. Take it out before they are started the next time. As long as they
  have it, the same number can come back as a [new broker](#adding-a-broker).

## A lost disk

A broker that has lost its disk has to come back as a new one. Give it an empty data directory, and start it once with the same
flags as always and `--cluster-join`. It can be on another computer.

1. The others take it in as soon as they have not heard the old one for 10 seconds.
2. It gets all files, and then the latest messages. Until it has nearly all of them, it does not count: the others go on without
   it, as if it was not there.
3. When `ironbus server check` says that all is well, it counts like the others, and may serve the clients.

From the next start on, it does not need the flag. **Don't leave it in the settings.** Without it, a broker whose files are missing
only says so in the log, and waits. With it, the others take it for a new one, also if somebody has only forgotten to mount its disk,
and then its old files are of no use any more. So there is neither a variable nor a key for it. (It is different
[in Kubernetes](#in-kubernetes).) With the package, do this one start by hand. When the broker is ready, stop it with Ctrl-C, and go
on with `sudo systemctl start ironbus`:

```sh
sudo systemctl stop ironbus
sudo -u ironbus sh -c 'set -a; . /etc/ironbus/ironbus.env; exec ironbus serve --cluster-join'
```

- **More than half of all brokers have to be there for this, with their files.** So a cluster of three can replace one at a time:
  wait until it is ready before you stop or replace another one. A cluster of two cannot replace any. If fewer are left, one of
  them can be the [beginning of a new cluster](#beginning-with-a-backup).
- If its old disk is found again, a broker that is started with it says in the log that another one has taken its place, and the
  others don't listen to it.
- If its address is another one now, the others need it in `--cluster-peer`, too, and that takes a new start of each of them. With
  names instead of numbers, it is enough to change the name service.

## Damaged files

A disk can also damage what is on it without failing. The other brokers still have good copies then. So each broker looks for
damage: it reads all messages on its disk after its start, and once a day after that. It takes its time, so that clients do not
notice it. If something is damaged, it gets the good bytes from another broker, and puts them in their place. Nobody has to do
anything, and everything else goes on.

- The log says in which file the damage was, and which broker has helped. `ironbus_cluster_repairs_total` counts such places. A
  disk that has done that once may soon do it again, so it is time for a new one.
- On Linux, a broker reads what is on the disk, also if the system still has it in its memory. macOS and Windows cannot do that for one
  file. There, damage is only found once the system has forgotten it, for example after it was restarted.
- If no other broker has good bytes, it tries it again, at first after a minute and later every hour. Until then, its `/readyz`
  stays `200`, but says so, and `ironbus_cluster_damaged_files` is not 0. If all brokers have lost the same message, it stays
  like that.

A broker can also find damage at another time: it checks all its files once more when it is about to serve the clients, and each
message when a client gets it. If something is damaged then, the broker lets another one go on. If it has served clients until then,
they lose their connections, and find the other one when they connect again. After that, it reads all its files as quickly as it
can, and gets good bytes for what is damaged. Then it can serve clients again. Nothing is lost.

Bytes do not help if a whole file is missing, or if the damage is in one of the small files next to the messages, for example the one
with the positions of a group. Then the broker gets all files of the one that serves the clients, as
[after a long time](#when-a-broker-is-gone).

- The broker with the damaged files says in its log what is wrong. Until they are good again, its `/readyz` is `503`, and
  `ironbus server check` ends with 3. If it is started again before that, it does not know of the damage any more, but finds it again
  when it looks for it.
- It still counts, and stores all new messages, also while it gets files.
- If it needs all files, it deletes its own ones before it gets the others. So it keeps them until at least half of all brokers are
  there and have files. In a cluster of three, both others have to be there. If one of them does not come back,
  [remove it](#removing-a-broker), or [replace its disk](#a-lost-disk). Several such brokers get good files one after the other.
- If no other broker can go on, the clients wait until one of them has repaired its files. So two brokers with damage at different
  places can help each other, also while the third one is gone.
- If that does not work, one of them does [what a single broker does](RECOVERY.md) with damaged files. It gives up damaged messages in
  the newest file of a stream, and then the others lose them, too. With damage in an older file of a named stream, this stream is not
  available, and with any other damage, the broker does not start. That is what `--damaged-segments accept` is for, which does not
  count before.
- Before that, they try it for about 10 seconds, because a broker that is gone could come back with good files. If one with good files
  is still getting changes that it has missed, they wait as long as it gets on.
- If a whole file is missing on the broker that serves the clients, it goes on without it, and says so as above. Start it again: then
  another one serves them, and this one gets all files.

## Watching it

With `--health-addr`, each broker says how it is ([MONITORING.md](MONITORING.md)):

- `/readyz` is `200` if there is a broker that serves clients, this one knows it, and has everything that it had missed. It says
  which one serves the clients, and which brokers it has no connection to, and why. `ironbus server check` ends with 3 then.
- `/metrics` has [the state of the cluster](METRICS.md#the-cluster) at each broker. All other figures are only there where the
  clients are served, and so are `/admin`, `ironbus report` and `ironbus top`.

## Settings

Give all brokers the same settings apart from their numbers and addresses, because each of them can have to serve the
clients. A [reload](CONFIG.md#what-a-reload-does) with SIGHUP has to go to all of them, too. With `--links-file`, only the one
that serves the clients [copies streams](LINKS.md#a-broker-that-runs-its-links) from and to other brokers.

These do not work in a cluster, and the broker says so at the start:

| Setting | Why |
|---|---|
| `--storage memory` | The brokers keep everything on their disks. |
| `--durability-level` other than `sync` | A message counts as stored when more than half of the brokers have it on the disk. |
| `--io-mode direct` | The brokers do not write whole blocks. |
| `--ram-ceiling-bytes`, also from `--profile edge-tiny` | It does not count what a broker keeps in memory for the others. |
| `--compact`, `--encryption-key-file` | Not tested yet. |

## The data directory

A broker of a cluster has the messages, and everything else that a single broker stores, in `files/`. In `raft/` are the last
changes that it has agreed on with the others: about 64 to 150 MiB, or an eighth of `files/` and up to 80 MiB more if that is
larger. If one of the others is gone, or is getting all files, the broker that serves clients keeps more for it, up to as much as
`files/` has. One that was not heard for a minute does not count any more.

The commands that [work without a broker](CLI.md#online-versus-offline) take the data directory as usual, for example
`ironbus verify --data-dir /var/lib/ironbus`:

- Those that only look go to `files/` by themselves: `verify`, `scrub`, `peek`, `dump`, `backup`, `stream ls`, `group ls`,
  `dlq ls` and others. They see what this broker has, and the others can have more. After a power failure, start the broker once
  before, because it puts right then what its disk has lost. Only `backup` does not need that, because it also takes the changes that
  are in `raft/`.
- Those that change something refuse, because the other brokers would not do the same: `repair --apply`, `stream create`,
  `group reset`, `dlq redrive` and others. `restore` only takes such a directory with `--cluster-id`, for a new cluster.
  Without `--data-dir`, `stream create` asks the running cluster, and that works.

To go on without a cluster, stop its brokers and make a [backup](CLI.md#backup--restore-offline-unix-only-in-v1) of the one that
has served the clients last. Restore it into a new data directory, and start a broker there without the `--cluster` flags. The way
back is [the same](#beginning-with-a-backup).

## What there is not

- **A broker does not find all [damage](#damaged-files) before it is about to serve the clients.** It does not notice if the last
  messages of a stream are gone without a trace. It does not look at the small files next to the messages either, for example with the
  positions of the groups, but those that matter [are written again](RECOVERY.md#small-files-are-written-again) once a day. And as
  long as it does not know of its damage, it can give the damaged files to another broker that needs all files.
- Consumers cannot read from the brokers that do not serve clients.
