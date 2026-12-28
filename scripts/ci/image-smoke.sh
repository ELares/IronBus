#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Tries a container image of the broker in the way that docs/DISTRIBUTION.md describes: it creates a user, starts a
# broker with new volumes, publishes through the published port, and starts the broker again.
#
# Usage: scripts/ci/image-smoke.sh <image>
#
# Needs Docker on Linux. The container and the volumes that it makes are removed at the end.
set -eu

image="${1:?usage: image-smoke.sh <image>}"
name="ironbus-smoke-$$"
password="smoke-$$"
users="/etc/ironbus/users.toml"

fail() {
	echo "::error::image-smoke: $*" >&2
	docker logs "$name" >&2 2>&1 || true
	exit 1
}

clean_up() {
	docker rm -f "$name" >/dev/null 2>&1 || true
	docker volume rm "$name-data" "$name-config" >/dev/null 2>&1 || true
}
trap clean_up EXIT

# Runs a command of the image that gets the password on stdin. $1 is what it shares the network with.
with_password() {
	network="$1"
	shift
	printf %s "$password" |
		docker run --rm -i --network "$network" -v "$name-config:/etc/ironbus" "$image" "$@"
}

# Waits until the broker says for the $1-th time that it listens, and sets `addr` to its published address.
wait_until_it_listens() {
	tries=0
	while [ "$(docker logs "$name" 2>&1 | grep -c "listening on")" -lt "$1" ]; do
		tries=$((tries + 1))
		[ "$tries" -lt 60 ] || fail "the broker does not listen"
		[ "$(docker inspect -f '{{.State.Running}}' "$name")" = true ] || fail "the broker has stopped"
		sleep 1
	done
	addr="$(docker port "$name" 7777/tcp | head -n 1)"
}

docker run --rm "$image" --version

# Whoever can reach the port of a container could use the broker, so it wants a login.
if refusal="$(docker run --rm "$image" serve --insecure-plaintext-wire --check-only 2>&1)"; then
	fail "it starts without a login"
fi
case "$refusal" in
*"without a login"*"ironbus passwd"*) ;;
*) fail "it does not say that it wants a login: $refusal" ;;
esac

with_password none passwd --auth-config "$users" --user app --scopes publish,subscribe

# The broker writes to its volumes only.
docker run -d --read-only --name "$name" -p 127.0.0.1::7777 \
	-v "$name-data:/var/lib/ironbus" -v "$name-config:/etc/ironbus" \
	"$image" serve --auth-config "$users" --insecure-plaintext-wire >/dev/null
wait_until_it_listens 1
with_password host pub --addr "$addr" --user app --password-file - "hello container"
if docker run --rm --network host "$image" pub --addr "$addr" "nobody" 2>/dev/null; then
	fail "it takes messages without a login"
fi

docker stop "$name" >/dev/null
code="$(docker inspect -f '{{.State.ExitCode}}' "$name")"
[ "$code" = 0 ] || fail "it ends with $code when it is stopped"

docker start "$name" >/dev/null
wait_until_it_listens 2
messages="$(with_password "container:$name" sub --user app --password-file - --ack)"
echo "$messages"
case "$messages" in
*"payload=hello container"*) ;;
*) fail "the message is gone after a restart" ;;
esac

# Messages in memory need no volume. The image names a data directory, and only an empty variable takes that back.
docker run --rm -e IRONBUS_DATA_DIR= "$image" serve --check-only --addr 127.0.0.1:0 \
	--storage memory --ephemeral-loss-ack --max-total-bytes 1048576

echo "ok: $image starts, wants a login, and keeps its messages"
