#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Tries the Debian package with the systemd of this machine, in the way that docs/DISTRIBUTION.md and docs/OPERATIONS.md
# describe: it installs the package, starts the broker and updates it. Some of the new versions do not start, so that the unit has
# to take the old one back. At the end it removes the package.
#
# Usage: scripts/ci/package-smoke.sh <program>
#
# <program> is a finished `ironbus`. Needs Debian or Ubuntu with systemd, sudo and cargo-deb. This is only for a machine that
# nobody needs afterwards.
set -eu

program="${1:?usage: package-smoke.sh <program>}"
installed=/usr/bin/ironbus
settings=/etc/ironbus/ironbus.env

fail() {
	echo "::error::package-smoke: $*" >&2
	{
		systemctl status ironbus --no-pager || true
		sudo journalctl -u ironbus --no-pager -o cat | tail -n 60
		ls -la /usr/bin/*ironbus* /usr/bin/.ironbus*
	} >&2 2>&1
	exit 1
}

if [ -e "$installed" ] || [ -e /var/lib/ironbus ]; then
	echo "package-smoke: this machine has IronBus already" >&2
	exit 1
fi
work="$(mktemp -d)"
other_disk=/mnt/ironbus-smoke
changes=/etc/systemd/system/ironbus.service.d
trap 'sudo dpkg --purge ironbus > /dev/null 2>&1; sudo rm -rf "$work" /var/lib/ironbus* "$other_disk"* "$changes"' EXIT

# Makes a package with the program $1 as version $2.
pack() {
	mkdir -p "$work/target/release"
	install -m 0755 "$1" "$work/target/release/ironbus"
	CARGO_TARGET_DIR="$work/target" cargo deb -p ironbus-cli --no-build --no-strip --deb-version "$2" \
		--output "$work/$2.deb" > /dev/null
}

# Waits until the broker answers, and looks whether it still has the message from the beginning. Each time with a new group, because
# a group gets a message only a few times.
groups=0
wait_until_it_answers() {
	groups=$((groups + 1))
	tries=0
	until "$work/first" sub --group "look-$groups" 2> /dev/null | grep -q "payload=hello"; do
		tries=$((tries + 1))
		[ "$tries" -lt 90 ] || fail "$1: the broker does not answer, or has lost a message"
		sleep 1
	done
}

is_installed() { # $1 program, $2 when
	sudo cmp -s "$1" "$installed" || fail "$2: another program is installed"
}

# How often the log of the unit says $1.
in_the_log() {
	sudo journalctl -u ironbus --no-pager -o cat | grep -c "$1" || true
}

# Two versions that work, one that cannot serve, and one for a processor that does not exist.
install -m 0755 "$program" "$work/first"
cp "$work/first" "$work/second"
printf x >> "$work/second"
cat > "$work/broken" <<END
#!/bin/sh
[ "\$1" != serve ] || { echo "this version cannot serve"; exit 1; }
exec "$work/first" "\$@"
END
chmod 0755 "$work" "$work/broken"
cp "$work/first" "$work/foreign"
printf '\377\377' | dd of="$work/foreign" bs=1 seek=18 conv=notrunc 2> /dev/null
pack "$work/first" 1.0.0
pack "$work/second" 2.0.0
pack "$work/broken" 3.0.0

echo "install the package, and start the broker"
sudo dpkg -i "$work/1.0.0.deb" > /dev/null
[ "$(systemctl is-enabled ironbus)" = disabled ] || fail "the package has enabled the broker"
[ "$(systemctl is-active ironbus)" = inactive ] || fail "the package has started the broker"
[ "$(sudo stat -c '%a %U %G' /var/lib/ironbus)" = "700 ironbus ironbus" ] || fail "others can look into the data directory"
sudo systemctl enable --now ironbus
ironbus pub hello
wait_until_it_answers "after the first start"
[ "$(ps -o user= -C ironbus)" = ironbus ] || fail "the broker runs as another user"

echo "update the package while the broker runs"
echo "IRONBUS_STARTUP_GRACE_SEC=2" | sudo tee -a "$settings" > /dev/null
sudo systemctl reload ironbus
before="$(systemctl show ironbus -p MainPID --value)"
sudo dpkg -i "$work/2.0.0.deb" > /dev/null
[ "$(systemctl show ironbus -p MainPID --value)" != "$before" ] || fail "the old version still runs after the update"
wait_until_it_answers "after the update"
is_installed "$work/second" "after the update"
sudo cmp -s "$work/first" "$installed.prev" || fail "the update has not kept the old version"
tail -n 1 "$settings" | grep -q "GRACE_SEC=2" || fail "the update has changed the settings"

echo "update the package to a version that does not start"
sudo dpkg -i "$work/3.0.0.deb" > /dev/null
wait_until_it_answers "after a package that does not start"
is_installed "$work/second" "after a package that does not start"
[ "$(in_the_log "this version cannot serve")" = 3 ] || fail "the old version did not come back after three failed starts"

echo "the same with ironbus upgrade"
sudo ironbus upgrade --new-binary "$work/broken" --dest "$installed"
sudo systemctl restart ironbus || true
wait_until_it_answers "after an upgrade that does not start"
is_installed "$work/second" "after an upgrade that does not start"
[ "$(in_the_log "this version cannot serve")" = 6 ] || fail "the old version did not come back after three failed starts"

echo "a program for another processor"
if sudo ironbus upgrade --new-binary "$work/foreign" --dest "$installed"; then
	fail "ironbus upgrade has installed a program that cannot run"
fi
is_installed "$work/second" "after a program that cannot run"
sudo cp "$work/second" "$installed.prev"
sudo cp "$work/foreign" "$installed.new"
sudo mv "$installed.new" "$installed"
sudo systemctl restart ironbus || true
wait_until_it_answers "after a program that cannot run"
is_installed "$work/second" "after a program that cannot run"

echo "a mistake in the settings is no reason to take an older version"
sudo cp "$work/first" "$installed.prev"
sleep 3
sudo cp "$settings" "$work/settings"
echo "IRONBUS_MAX_DELIVER=many" | sudo tee -a "$settings" > /dev/null
sudo systemctl restart ironbus || true
tries=0
until [ "$(in_the_log "no fall-back, because $installed has come up well before")" -ge 2 ]; do
	tries=$((tries + 1))
	[ "$tries" -lt 90 ] || fail "the unit does not say that it keeps this version"
	sleep 1
done
is_installed "$work/second" "after a mistake in the settings"
sudo cp "$work/settings" "$settings"
sudo systemctl restart ironbus
wait_until_it_answers "after the mistake in the settings"

echo "put the messages on another disk"
sudo install -d -o ironbus -g ironbus -m 0700 "$other_disk"
sudo sed -i "s,^IRONBUS_DATA_DIR=.*,IRONBUS_DATA_DIR=$other_disk," "$settings"
sudo systemctl restart ironbus || true
tries=0
until [ "$(in_the_log "$other_disk is not writable: .*ReadWritePaths=")" -ge 1 ]; do
	tries=$((tries + 1))
	[ "$tries" -lt 30 ] || fail "the broker does not say what the unit needs"
	sleep 1
done
sudo systemctl stop ironbus
sudo mkdir -p "$changes"
printf '[Service]\nReadWritePaths=%s\n' "$other_disk" | sudo tee "$changes/override.conf" > /dev/null
sudo systemctl daemon-reload
sudo cp -a /var/lib/ironbus/. "$other_disk/"
sudo mv /var/lib/ironbus /var/lib/ironbus.before
sudo systemctl start ironbus
wait_until_it_answers "on another disk"
sudo systemctl stop ironbus
sudo mv "$other_disk" "$other_disk.gone"
sudo systemctl start ironbus || true
sleep 12
[ ! -e "$other_disk" ] || fail "the broker has made a new directory instead of the other disk"
sudo mv "$other_disk.gone" "$other_disk"
wait_until_it_answers "after the other disk came back"
sudo systemctl stop ironbus
sudo rm -rf "$changes" /var/lib/ironbus
sudo mv /var/lib/ironbus.before /var/lib/ironbus
sudo systemctl daemon-reload
sudo cp "$work/settings" "$settings"
sudo systemctl start ironbus
wait_until_it_answers "back on the first disk"

echo "remove the package, and install it again"
sudo dpkg -r ironbus > /dev/null
[ -z "$(find /usr/bin -maxdepth 1 -name '*ironbus*')" ] || fail "the package has left something in /usr/bin"
[ -e "$settings" ] || fail "the settings are gone"
sudo dpkg -i "$work/1.0.0.deb" > /dev/null
sudo systemctl start ironbus
wait_until_it_answers "after the package was installed again"
sudo dpkg --purge ironbus > /dev/null
[ ! -e /etc/ironbus ] || fail "the settings are still there"
sudo ls /var/lib/ironbus | grep -q "seg-" || fail "the messages are gone"
echo "the package works"
