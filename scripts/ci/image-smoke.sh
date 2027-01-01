#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Tries a container image of the broker in the way that docs/DISTRIBUTION.md describes: it creates a user, starts a
# broker with new volumes, publishes through the published port, and starts the broker again. Then it makes a cluster
# of three containers, as docs/CLUSTER.md describes, and stops each of them once.
#
# Usage: scripts/ci/image-smoke.sh <image>
#
# Needs Docker on Linux. The containers, the network and the volumes that it makes are removed at the end.
set -eu

image="${1:?usage: image-smoke.sh <image>}"
name="ironbus-smoke-$$"
password="smoke-$$"
users="/etc/ironbus/users.toml"

fail() {
	echo "::error::image-smoke: $*" >&2
	for container in "$name" "$name-1" "$name-2" "$name-3"; do
		echo "--- $container"
		docker logs "$container" || true
	done >&2 2>&1
	exit 1
}

clean_up() {
	docker rm -f "$name" "$name-1" "$name-2" "$name-3" >/dev/null 2>&1 || true
	docker volume rm "$name-config" "$name-data" "$name-data-1" "$name-data-2" "$name-data-3" >/dev/null 2>&1 || true
	docker network rm "$name" >/dev/null 2>&1 || true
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

# A cluster of three containers, as if each was on another computer: all that they and their clients know of each other are
# published ports. Everything comes from the environment, so the command is the one of the image.
docker stop "$name" >/dev/null
docker network create "$name" >/dev/null
host="$(docker network inspect -f '{{(index .IPAM.Config 0).Gateway}}' "$name")"
for number in 1 2 3; do
	docker run -d --read-only --name "$name-$number" --network "$name" \
		-p "$host:777$number:7777" -p "$host:740$number:7400" -p "$host:909$number:9090" \
		-v "$name-data-$number:/var/lib/ironbus" -v "$name-config:/etc/ironbus:ro" \
		-e "IRONBUS_AUTH_CONFIG=$users" -e IRONBUS_INSECURE_PLAINTEXT_WIRE=true \
		-e IRONBUS_HEALTH_ADDR=0.0.0.0:9090 -e IRONBUS_HEALTH_ALLOW_PUBLIC=true \
		-e "IRONBUS_CLUSTER_ID=$number" -e IRONBUS_CLUSTER_LISTEN=0.0.0.0:7400 \
		-e "IRONBUS_CLUSTER_PEER=1=$host:7401,2=$host:7402,3=$host:7403" \
		-e "IRONBUS_CLUSTER_PEER_CLIENT=1=$host:7771,2=$host:7772,3=$host:7773" \
		-e IRONBUS_INSECURE_PLAINTEXT_PEERS=true \
		"$image" >/dev/null
done

# Waits until the broker with this number says that it has everything, and that it has a connection to both others.
wait_until_it_is_well() {
	tries=0
	until docker run --rm --network host "$image" server check --health-addr "$host:909$1"; do
		tries=$((tries + 1))
		[ "$tries" -lt 60 ] || fail "number $1 of the cluster is not well"
		sleep 1
	done
}

version="$(docker run --rm "$image" --version)"
for number in 1 2 3; do
	wait_until_it_is_well "$number"
	info="$(docker run --rm --network host "$image" server info --health-addr "$host:909$number")"
	case "$info" in
	*"version:  ${version#ironbus }"*) ;;
	*) fail "the program says that it is $version, but the broker says: $info" ;;
	esac
done
brokers="$host:7771,$host:7772,$host:7773"
with_password host pub --addr "$brokers" --user app --password-file - "hello cluster"
for number in 1 2 3; do
	docker stop "$name-$number" >/dev/null
	messages="$(with_password host sub --addr "$brokers" --user app --password-file - --group "without-$number" --ack)"
	case "$messages" in
	*"payload=hello cluster"*) ;;
	*) fail "without number $number, the cluster does not have the message: $messages" ;;
	esac
	docker start "$name-$number" >/dev/null
	wait_until_it_is_well "$number"
done

echo "ok: $image starts, wants a login, and keeps its messages, also as a cluster of three"
