# Distribution channels and lifecycle

How IronBus ships and how a deployed broker is upgraded and rolled back safely (#104, parent #17).

IronBus is one static `musl` binary that is both the broker and the client tooling. Every channel
below ships the SAME reproducible binary (see [RELEASING.md](../RELEASING.md)); the difference is
only the packaging. There are four channels, each fail-closed verified before it places a binary:

1. The fail-closed `curl | sh` installer (`scripts/install.sh`).
2. A Debian `.deb` package (cargo-deb).
3. A distroless container image (`gcr.io/distroless/static`).
4. The checksummed GitHub Releases (the raw binaries + `SHA256SUMS` + SBOM + provenance).

There are two release CHANNELS the GitHub Releases come from:

- A **rolling, calendar-versioned** release published AUTOMATICALLY once CI has passed on main
  (`.github/workflows/rolling-release.yml`), versioned `YYMM.1DD.1{Build}` (the UTC date plus a per-day
  build number). Each rolling build ships the three static musl binaries, their per-binary
  `.sha256`, a `.deb` with each of them, a consolidated `SHA256SUMS`, and a keyless Sigstore
  build-provenance attestation. It is a NORMAL release, so GitHub's `releases/latest` (and
  therefore the `curl | sh` installer's default and the installer's `--version latest`) resolves to
  the newest rolling build. This is the continuous channel that makes "install" mean "grab the binary for your arch from the latest
  release". It carries NO changelog gate (rolling builds are continuous, not curated). Every rolling
  build also pushes the distroless container image, a multi-arch (amd64/arm64/armv7) one, to
  `ghcr.io/elares/ironbus`, tagged `:latest` and `:YYMM.1DD.1{Build}`, so the registry image is the live, continuously-published one (#334).
- A **formal, tagged** release cut on a `v*` tag by the maintainer (`.github/workflows/release.yml`).
  This is the curated channel: it adds the SBOMs, and a changelog gate (an empty `## [Unreleased]` FAILS
  the release before any binary is built). It also has the `.deb` packages, and pushes the same multi-arch container image to `ghcr.io/elares/ironbus` (tagged `:vX.Y.Z`, plus
  `:latest` for a non-prerelease). A 0.x tag is published as a prerelease, so it does not move
  `releases/latest` or the image `:latest`. So far there is only `v0.1.0`. Its workflow failed
  at the last step, so it has no files.

Plus the lifecycle on an unattended edge node: an atomic in-place [upgrade](#in-place-upgrade-and-rollback)
that never overwrites the live binary, one-command rollback, fall-back after N failed starts, and an
explicit [`migrate` gate](#on-disk-format-compatibility-and-the-migrate-gate) so an on-disk format
bump is never silent.

## 1. The fail-closed installer

`scripts/install.sh` detects the host architecture, maps it to a friendly asset suffix, downloads the
matching `ironbus-linux-<arch>` binary (e.g. `ironbus-linux-arm64`) AND the release `SHA256SUMS`, and
verifies the SHA256 BEFORE installing. The asset is a static `musl` binary with no runtime dependency
even though the friendly name drops `musl`; the `unknown`-vendored triple stays the internal build
target only. It
is fail-closed: any download error, a missing or mismatched checksum, a malformed `SHA256SUMS`, or an
unsupported platform aborts with a non-zero exit and installs nothing. It never `eval`s or `sh`-pipes
downloaded content, and there is no skip-verification override. On an upgrade it stages a COPY of the
live binary to a sibling temp (the live binary is never moved), swaps the new verified binary into
place with ONE atomic same-directory rename, and only then commits the staged copy as `ironbus.prev`,
so a failed install leaves both the live binary and any pre-existing `ironbus.prev` untouched (#421).
A byte-identical re-run is a no-op that preserves `ironbus.prev` (#422). Full usage is in
[RELEASING.md](../RELEASING.md#install-the-fail-closed-installer).

```sh
curl -fsSL https://raw.githubusercontent.com/ELares/IronBus/main/scripts/install.sh | sh
```

### Install destination: the script vs the `.deb`, and `IRONBUS_INSTALL_DEST` (#433)

The two channels place the binary at DIFFERENT default paths, and the packaged systemd unit is
wired to the `.deb`'s:

- The **script** installs to `/usr/local/bin/ironbus` when that dir is writable (typically a root
  run), else `~/.local/bin/ironbus`: the standalone path.
- The **`.deb`** installs `/usr/bin/ironbus`, and the packaged unit hardcodes
  `ExecStart=/usr/bin/ironbus serve` plus `Environment=IRONBUS_BIN=/usr/bin/ironbus`, so the whole
  fall-back-after-N mechanism (`record-start`, `rollback`, `ironbus.prev`) operates on
  `/usr/bin/ironbus` and ONLY there.

On a host running the packaged unit, the script's default would therefore upgrade a binary the
service never executes: the unit keeps running `/usr/bin/ironbus`, and `/usr/local/bin` usually
precedes `/usr/bin` on PATH, so the interactive `ironbus` and the running broker can be two
different versions indefinitely while the unit's rollback machinery never sees script-side
upgrades. The installer detects this (`systemctl cat ironbus`, falling back to the unit file under
`/etc/systemd/system` then `/lib/systemd/system`) and prints a loud warning, never an error, when
the unit's `ExecStart` binary differs from the chosen destination; a host without systemd (or
without the unit) sees no warning.

Unit users pair the script with the unit by setting `IRONBUS_INSTALL_DEST` to the FULL destination
path. It bypasses the default directory selection (and `--bin-dir`) and flows through the same
atomic install, so the same-version no-op (#422) and the `ironbus.prev` retention (#421) operate
on the override path:

```sh
curl -fsSL https://raw.githubusercontent.com/ELares/IronBus/main/scripts/install.sh \
  | sudo IRONBUS_INSTALL_DEST=/usr/bin/ironbus sh
```

`IRONBUS_INSTALL_DEST` is validated fail-closed: it must be an absolute path, must not name a
directory, and its parent directory must already exist and be writable; anything else aborts with
an error naming the problem and installs nothing.

## 2. The Debian `.deb` package

Built with [`cargo deb`](https://github.com/kornelski/cargo-deb) ([archived 2026-06-05](https://web.archive.org/web/20260605144432/https://github.com/kornelski/cargo-deb)) from the verified static binary; the
metadata lives in `[package.metadata.deb]` in `crates/ironbus-cli/Cargo.toml`. cargo-deb is a
build-time tool only: it is NOT a runtime or compile dependency of any shipped crate, so it adds
nothing to the binary's dependency graph and leaves the `cargo-deny` supply-chain gate untouched.

The package installs:

- `/usr/bin/ironbus`, the static binary (mode 0755).
- `/lib/systemd/system/ironbus.service`, a systemd unit running the broker as the unprivileged
  `ironbus` system user (created by the postinst) against `/var/lib/ironbus`.
- `/etc/ironbus/ironbus.env`, the default config (a dpkg conffile, so local edits survive upgrades).

An update with a newer package (`dpkg -i`) starts a running broker again. It keeps the program from before as
`/usr/bin/ironbus.prev`, so that `ironbus rollback` or the unit can take it back, for example if the new
version does not start. (`dpkg` goes on to say that the new version is installed then.) Removing the package
also removes that one, but never `/var/lib/ironbus`.

The published `.deb` asset carries the same friendly CPU-arch name as the binary,
`ironbus-linux-<arch>.deb` (`ironbus-linux-amd64.deb`, `ironbus-linux-arm64.deb`,
`ironbus-linux-armv7.deb`), so it too drops the `unknown`-vendored triple; the triple stays the cargo
`--target` only. The unit is installed but NOT enabled or started automatically; enable it
deliberately:

```sh
curl -fLO https://github.com/ELares/IronBus/releases/latest/download/ironbus-linux-<arch>.deb
sudo dpkg -i ironbus-linux-<arch>.deb
sudo systemctl enable --now ironbus
```

A file with a secret, such as the private key of a certificate, the users with their passwords, or the secret
of a cluster, can belong to root. Then the broker can read it, but not change it:

```sh
sudo install -o root -g ironbus -m 0640 cluster.secret /etc/ironbus/cluster.secret
```

### Another disk

The unit lets the broker write only to `/var/lib/ironbus`, and takes many other rights away from it that it never
needs. So for messages on another disk, for example an SSD that is mounted at `/mnt/ssd`, the unit has to know the
other directory, too:

```sh
sudo install -d -o ironbus -g ironbus -m 0700 /mnt/ssd/ironbus
sudo systemctl edit ironbus
```

Write this into the file that opens:

```ini
[Service]
ReadWritePaths=/mnt/ssd/ironbus
```

Then set `IRONBUS_DATA_DIR=/mnt/ssd/ironbus` in `/etc/ironbus/ironbus.env`. If there are messages already, take
them along while the broker is stopped:

```sh
sudo systemctl stop ironbus
sudo cp -a /var/lib/ironbus/. /mnt/ssd/ironbus/
sudo systemctl start ironbus
```

Without the disk, this directory does not exist. So the broker never writes to the wrong disk then, and systemd
tries to start it every five seconds until the disk is there. A directory below `/home` does not work: the
broker does not see that at all.


The CI/release path builds the verified static musl binary first, then packages it WITHOUT a rebuild
so the `.deb` ships the exact reproducible release bytes:

```sh
# (after the static musl binary is built and verified into target/<triple>/release/ironbus)
cargo deb -p ironbus-cli --no-build --no-strip --target <triple>
```

`.rpm` is deferred behind the same spec: the `assets` map that drives the `.deb` also drives an
[nfpm](https://nfpm.goreleaser.com/) ([archived 2026-04-13](https://web.archive.org/web/20260413200705/https://nfpm.goreleaser.com/)) config, and an `.rpm` job is added once a dnf/yum fleet exists.

### Fall-back-after-N wiring (the systemd unit)

The packaged unit (`packaging/systemd/ironbus.service`) wires the atomic-upgrade fall-back with a
consecutive-failed-start counter (a file next to the binary). Each lifecycle hook has ONE job, so the
count means "consecutive genuinely-failed starts" and a HEALTHY broker is never spuriously rolled back
(e.g. by repeated unclean power losses):

- `ExecStartPre` runs `ironbus record-start --dest <bin> --check`: it only CONSULTS the counter (never
  bumps it) and, once it has reached N (default 3) AND an `ironbus.prev` exists, runs
  `ironbus rollback --dest <bin>` to restore the last known-good binary before this start.
- `ExecStartPost` runs `ironbus record-start --dest <bin> --ok` AFTER a short readiness grace window
  (`IRONBUS_STARTUP_GRACE_SEC`, default 10s), CLEARING the budget, but only if the broker is still there
  then. systemd does not stop this line when the broker ends, so `--ok` looks itself whether there still
  is a process with the number that systemd has put into `$MAINPID`. Version 0.1.0 relied on systemd:
  each failed start counted as a healthy one, and the unit never took an old version back. It is enough
  to update the program: the unit of 0.1.0 works with it, too.
- `ExecStopPost` runs `ironbus record-start --dest <bin> --failed` ONLY on a non-clean exit. This is
  the SINGLE place the counter is incremented, so one crash cycle bumps it by exactly 1 (no
  double-count) and a deliberate `systemctl stop` (a clean exit) leaves it untouched. If that comes within
  the grace window, systemd reports a failure, because it has to stop `ExecStartPost`, too. So `--failed`
  looks at how the broker itself has ended (`$EXIT_STATUS`).

**A binary that cannot run at all**, because it is damaged or for another kind of processor, can neither count its
failed starts nor replace itself. `ironbus upgrade` notices this before it changes anything. In case such a file
gets there in another way, `ExecStartPre` and `ExecStopPost` ask the binary for its version first. If it does not
answer, they use `ironbus.prev` instead.

**A binary that has once come up well stays.** `--ok` also notes which binary it was
(`.ironbus-good-fingerprint`, next to the binary). If that one cannot start any more, the upgrade was not
the reason, but for example a mistake in the settings, or a port that is in use. An older version would not
help then, and might not know [everything that is on the disk](COMPATIBILITY.md). So the unit goes on trying
the same binary, and `ironbus rollback` still takes the old one back if you want that. The counter is for one
binary, too: a new one does not inherit the failed starts of the one before it.

All three helper lines carry systemd's `+` full-privilege Exec prefix (#420), so they are exempt
from `User=ironbus` and the `ProtectSystem=strict` filesystem sandbox, while `ExecStart` itself
stays fully sandboxed. They have to be: the counter lives next to the binary under the read-only
`/usr`, and a rollback replaces the root-owned binary. Without the prefix every counter write failed
with EROFS, the failed `ExecStartPost` made systemd kill a healthy broker at the end of the grace
window and restart it forever, and the EROFS-failed `ExecStopPost` meant the fall-back-after-N
mechanism could never trigger.

On versions: the `+` prefix itself dates to systemd v231, but 231 is not a supported floor for this
unit. The real floor is systemd 235 (`StateDirectory=`), with 232 needed for `$SERVICE_RESULT` and
`ProtectSystem=strict`. On exactly 231, `$SERVICE_RESULT` is never set, so the `ExecStopPost` guard
would run `record-start --failed` as root on every clean stop, and three clean stops would roll back
a healthy binary.

So a node that cannot start a freshly-upgraded binary heals itself to the prior bytes after N genuine
consecutive failed starts, while an unclean power loss of a working broker never accumulates toward a
rollback (the consult-only `ExecStartPre` does not bump, and `ExecStartPost --ok` cleared the budget
on the last healthy start). `StartLimitIntervalSec=0` disables systemd's start-rate limiter so the
fall-back-after-N logic, not the rate limiter, governs restarts. N is `--max-failed-starts`
(default 3).

Each night, `scripts/ci/package-smoke.sh` installs the package on a machine with systemd, and updates it
to versions that do not start, in all these ways.

### Signals and config changes (the unit)

The broker treats SIGINT and SIGTERM as a graceful stop: it stops accepting,
flushes every work-group's committed cursor, and exits 0. With SIGHUP (`systemctl reload ironbus`), it
[reads the config file again](CONFIG.md#what-a-reload-does), and says on stderr which of the changes need a
restart. SIGHUP
never stops the broker, so the `Restart=on-failure` interaction no longer applies to it: a
`kill -HUP` reloads config and leaves the broker UP. To change a restart-required knob, edit
`/etc/ironbus/ironbus.env` and run `systemctl restart ironbus`. The settings can also be in a
[TOML file](CONFIG.md) that `IRONBUS_CONFIG_FILE` names there.

### Memory mode under the unit: `Restart=` revives an EMPTY broker (#443, #444)

A unit configured for the ephemeral backend (`IRONBUS_STORAGE=memory` plus
`IRONBUS_EPHEMERAL_LOSS_ACK=true` and a non-zero `IRONBUS_MAX_TOTAL_BYTES` in
`/etc/ironbus/ironbus.env`, and an empty `IRONBUS_DATA_DIR=` there, or the equivalent
flags) keeps NO state across process exits, by
contract. Under `Restart=on-failure`, a crashed memory broker is revived EMPTY: offset 0, no
records, no group cursors, every acknowledged message of the previous incarnation gone. The
restart is a fresh broker that happens to share the unit name. Plan for that explicitly: pair
the unit with consumers that tolerate replay-from-live (re-subscribe and continue from whatever
arrives next) and producers that can re-publish or accept the loss; alert on the
`storage=memory` materialized-config echo if a fleet must never run ephemeral by accident. The
fall-back-after-N machinery above is unaffected (it tracks the BINARY, not the data), and the
data-dir-related guidance elsewhere in this document simply does not apply: a memory broker
needs no `StateDirectory=`, no writable data-dir mount, and leaves nothing for the offline
verbs to inspect after it stops (live `/healthz`, `/readyz`, `/metrics`, `/admin`, and
`ironbus top --addr` are the introspection surface; see `docs/CLI.md`).

The empty `IRONBUS_DATA_DIR=` line is needed because the shipped unit sets
`Environment=IRONBUS_DATA_DIR=/var/lib/ironbus`, and a broker in memory mode refuses to start with a
data directory. An `EnvironmentFile=` cannot unset a variable, but the broker takes an empty one for
none. Without that line every start exits 1, which under `Restart=on-failure` with the rate limiter
disabled is a crashloop where `ExecStopPost` counts each exit as a failed start. If this version has never
come up well on the node, the fall-back takes the old one back after N=3 of them, for what is only a
configuration mistake.

The same applies to the container image, which sets the variable as well: a container with
`--storage memory` needs `-e IRONBUS_DATA_DIR=`, but no volume for messages, and an
orchestrator restart revives it empty.

## 3. The distroless container image

`Dockerfile` builds a multi-stage image whose runtime stage is `gcr.io/distroless/static:nonroot`.
distroless static provides exactly what a static musl binary needs and nothing else: CA certificates
(for the future TLS uplink, #107), tzdata, an `/etc/passwd` `nonroot` user, and NO shell, package
manager, or libc. The image runs as the non-root `nonroot` user (uid 65532), never root.

A `FROM scratch` variant is RESERVED, not used: scratch carries no CA certs, no tzdata, and no passwd
entry, so a binary that does TLS or non-root execution would silently break on it. We default to
distroless to avoid that footgun; scratch is only viable once there is provably no TLS or tz
dependency.

### Starting it

In a container, the broker listens on all addresses, because its loopback address cannot be reached from
outside. So it [wants a login](TRANSPORT.md#22-the-precondition-encryption-and-a-login), also if the port is
only published on this computer: other containers can reach it, too. These commands create a user, start a
broker, and publish a message:

```sh
printf %s 'choose a password' | docker run --rm -i -v ironbus-config:/etc/ironbus \
  ghcr.io/elares/ironbus passwd --auth-config /etc/ironbus/users.toml --user app --scopes publish,subscribe

docker run -d --name ironbus -p 127.0.0.1:7777:7777 \
  -v ironbus-data:/var/lib/ironbus -v ironbus-config:/etc/ironbus \
  ghcr.io/elares/ironbus serve --auth-config /etc/ironbus/users.toml --insecure-plaintext-wire

printf %s 'choose a password' | docker run --rm -i --network container:ironbus \
  ghcr.io/elares/ironbus pub --user app --password-file - 'hello'
```

- `--insecure-plaintext-wire` says that you know that nothing encrypts the connections, neither the messages
  nor the password. The published binaries have no TLS. So publish the port on the loopback address only, as
  above, or let a VPN, a mesh or a proxy encrypt what leaves the computer. With a binary that has the `tls`
  feature, use `--tls-cert` and `--tls-key` instead.
- On Linux, a broker that only programs on the same computer use needs no login if it shares the network of
  the computer: `--network host -e IRONBUS_ADDR=127.0.0.1:7777` in place of `-p`.
- `docker stop` ends it cleanly, and `docker start` goes on with the messages in the volume.

**Settings.** Nearly all settings of `serve` have [an environment variable](CLI.md#environment-variable-mapping-and-precedence-89),
for example `-e IRONBUS_MAX_TOTAL_BYTES=1073741824`. For a [config file](CONFIG.md), put it into the volume for `/etc/ironbus`,
and add `-e IRONBUS_CONFIG_FILE=/etc/ironbus/ironbus.toml`. The image sets `IRONBUS_DATA_DIR` and `IRONBUS_ADDR`, and a
variable counts more than the file. Several brokers can be [a cluster](CLUSTER.md#in-a-container), also
[in Kubernetes](CLUSTER.md#in-kubernetes).

**Volumes.** The messages are in `/var/lib/ironbus` (`IRONBUS_DATA_DIR`), and `/etc/ironbus` is for the file
with the users. A new Docker volume that is mounted there belongs to the user of the image (uid 65532). A
directory of the host does not, so give it to that user first (`chown 65532:65532 <dir>`). The broker writes
nowhere else, so the container can be `--read-only`. Without `-v`, the messages are in a volume without a
name, which `docker run --rm` deletes with the container.

### Published image: `ghcr.io/elares/ironbus` (#334)

The image IS published to GitHub Container Registry. **Every rolling build**
(`.github/workflows/rolling-release.yml`) builds the distroless image FROM the three already-verified
release binaries (no recompile) and pushes a `linux/amd64` + `linux/arm64` + `linux/arm/v7`
multi-arch manifest to `ghcr.io/elares/ironbus`, tagged with the calendar version AND `:latest`:

- `ghcr.io/elares/ironbus:latest` always tracks the newest rolling build.
- `ghcr.io/elares/ironbus:YYMM.1DD.1{Build}` pins a specific rolling build.

The formal `v*` channel (`.github/workflows/release.yml`) pushes the same multi-arch manifest on a
tag, tagged `:vX.Y.Z` plus `:latest` (a 0.x prerelease pushes only the version tag, never moving
`:latest`). Both channels build with `Dockerfile.release`, a COPY-only image that copies the binary
that passed the `SHA256SUMS` check straight in, so the verify-before-package property holds and no
QEMU is needed (no foreign code runs during the build). The push uses the workflow's built-in
`GITHUB_TOKEN` with `packages: write` (ghcr.io is the repo's own registry), so no external or
org-level secret is required.

The image is multi-arch, so `docker` selects the layer for your CPU automatically.
[Starting it](#starting-it) says how to run it. `scripts/ci/image-smoke.sh` runs these commands with a new
image before it is pushed, and in CI.

**The package is public,** so `docker pull` needs no login. A fork has a package of its own, and GitHub makes that one
**private** with the first push. The workflow can push to it all the same. To let others pull from it, change that once in the
settings of the package (*Package settings -> Danger Zone -> Change visibility*).

To build the image by hand from a verified binary (the single-arch path, e.g. for a local smoke), or from the
source:

```sh
docker build -f Dockerfile.release \
  --build-arg IRONBUS_BIN=dist/ironbus-linux-amd64 \
  -t ghcr.io/elares/ironbus:local .
docker build -t ironbus:dev .
```

## 4. Checksummed GitHub Releases

Each release publishes, for the three edge CPUs, a friendly-named static binary
(`ironbus-linux-amd64` for x86_64/amd64, `ironbus-linux-arm64` for arm64 / Raspberry Pi 4-5 64-bit,
`ironbus-linux-armv7` for armv7 / 32-bit Pi), a per-binary `.sha256`, one consolidated `SHA256SUMS`,
a [`.deb` package](#2-the-debian-deb-package) with each of the binaries, and a keyless Sigstore
build-provenance attestation over all of these. Each binary is
a static `musl` build with no runtime dependency (the friendly name drops `musl`; the
`unknown`-vendored triple is only the internal cargo build target). This is the source of truth the
installer, the `.deb`, and the container all consume. The installer auto-detects the host arch and
picks the matching asset. Verify integrity with `sha256sum -c SHA256SUMS` and provenance with
`gh attestation verify <binary> --repo ELares/IronBus`.

These releases come from the two channels above: the **rolling** channel (automatic once CI has passed
on main, `YYMM.1DD.1{Build}`) and the **formal** `v*` channel (which additionally attaches the
cargo-auditable and CycloneDX SBOMs, and rides the changelog gate). The `curl | sh` installer and the
`releases/latest` default both resolve to the newest rolling build. Details in [RELEASING.md](../RELEASING.md#what-the-release-produces).

## In-place upgrade and rollback

A running broker is a binary with an open WAL, so an upgrade is a lifecycle operation, not a one-shot
install. The `ironbus upgrade` verb (and the installer's `install_binary`/shell twin) enforce two
properties:

- **The live binary is never overwritten in place, and a failed upgrade never destroys the rollback
  copy (#421).** The new bytes are written to a sibling temp file ON THE SAME FILESYSTEM, the current
  binary is COPIED (never moved) to a second sibling temp, the new file is `rename(2)`d over the
  destination in ONE atomic step, and only then is the staged copy committed as `<dest>.prev`.
  `rename` is atomic on POSIX, so **a power cut mid-upgrade leaves either the old binary (rename not
  yet applied) or the new binary fully on disk, never a truncated one.** A failed final rename leaves
  the destination AND any pre-existing `<dest>.prev` exactly as they were. A crash between the swap
  and the `.prev` commit leaves `.prev` one version stale: an OLDER known-good binary, which is the
  deliberate safer trade versus committing first and leaving `.prev` byte-identical to the
  possibly-bad binary just installed. A byte-identical re-run is a no-op that touches neither the
  destination nor `.prev` (#422). The `ironbus upgrade` verb fsyncs the staged files before the
  rename and the directory after it, so the new bytes are durable before the rename publishes them;
  POSIX `sh` has no portable fsync, so the shell installer enforces the same ordering and atomicity
  but cannot make the same durability promise: the Rust verb is the durably-synced path of the pair.
- **A node that cannot start the new binary falls back to `ironbus.prev` after N failed starts**
  (default N = 3). The systemd unit records each failed start and, at the threshold, runs
  `ironbus rollback` to restore the prior known-good bytes, unless the new binary has come up well
  before. See the
  [unit wiring](#fall-back-after-n-wiring-the-systemd-unit).
- **The rollback is re-entrant under a power cut (#348).** A two-rename swap has a sub-microsecond
  window between the renames where `ironbus.prev` momentarily holds the bytes that were at the
  destination (the just-failed binary). A power cut there, or after the swap but before the
  failed-start counter is cleared, could otherwise let a re-entered `--check` promote those known-bad
  bytes. Two protections close it: (1) `rollback` restores `ironbus.prev` over the destination
  WITHOUT first moving the destination onto `.prev`, so the last known-good bytes in `.prev` are
  preserved for the whole rollback and a re-entry converges to the good binary; (2) when the counter
  reaches the cap, the failing binary's content fingerprint is recorded (durably, alongside the
  counter) as a known-bad guard, and `rollback` REFUSES to promote `ironbus.prev` if its fingerprint
  matches the recorded known-bad one. The guard is cleared only after a rollback restores the bytes
  and resets the counter (so a crash before that keeps the re-entry deterministic), and a genuine
  healthy start (`record-start --ok`) clears it too. These live entirely in the verbs; no unit change
  is needed.

The download-and-verify step is NOT re-implemented in `upgrade`: it stays in the fail-closed
`scripts/install.sh` (the single source of verify-before-install). `ironbus upgrade` is the
post-verify atomic swap, so it never weakens the fail-closed posture: any download/verify happens
BEFORE the swap. Before it, `ironbus upgrade` also runs the new binary once, with `version`, and refuses it
if that does not work on this machine.

```sh
# Verify and download the new binary with the fail-closed installer to a staging path, then swap it
# in atomically (retaining the prior binary as /usr/bin/ironbus.prev):
ironbus upgrade --new-binary /tmp/ironbus.new --dest /usr/bin/ironbus

# One-command rollback to the retained previous binary:
ironbus rollback --dest /usr/bin/ironbus
```

## On-disk format compatibility and the `migrate` gate

On-disk WAL/segment formats are forward/backward compatible WITHIN a major version (#4, #5): the
record header, segment header, and segment footer each carry a single `FORMAT_VERSION` byte (= 1
today), unknown record-flag bits are preserved, and the reserved header bytes give a future version
room to add fields without disturbing older readers. A v1 reader reads only v1 and refuses any other
version loudly rather than guessing a layout it does not know (see
[COMPATIBILITY.md](COMPATIBILITY.md)).

`ironbus migrate` says before an update whether the new version can read a data directory. It looks at
the header of every segment of every stream, and changes nothing:

- If it can, it says "no migration needed".
- If not, it names the first segment that it cannot read, and its exit code is not 0. `--allow <to-version>`
  is there for a future version that can convert a data directory. So far, none can.

```sh
ironbus migrate --data-dir /var/lib/ironbus
```

## Build provenance

`ironbus --version` emits the build version. The reproducible release embeds the exact commit and
build provenance (a keyless Sigstore build-provenance attestation over every artifact, verifiable
with `gh attestation verify`, plus a cargo-auditable SBOM embedded in the binary); see
[RELEASING.md](../RELEASING.md#reproducibility) and [SECURITY.md](../SECURITY.md).
