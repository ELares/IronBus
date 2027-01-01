#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Runs the tests that make up from a seed what happens, again and again, each time with other seeds:
#
#   new-seeds.sh <number> <seconds>
#
# They get their seeds from the function `seeds` in crates/ironbus-storage/src/sim.rs. With a number in
# IRONBUS_SEEDS, it returns others, and ten times as many. This begins with <number>, and does not begin
# again after <seconds>. It prints the number each time, so `IRONBUS_SEEDS=<number> cargo test <name>`
# repeats a failure.
set -eu

number=$1
seconds=$2

run() {
	failed=0
	cargo test --quiet --locked --no-fail-fast -p ironbus-storage -p ironbus-server -- "$@" || failed=1
	cargo test --quiet --locked -p ironbus-cli --bin ironbus -- "$@" || failed=1
	return "$failed"
}

# The functions that ask for seeds. If one of them is no test, but only used by some, nobody would run these here.
names="$(git grep -hE '^ *fn |seeds\([0-9]' -- crates |
	awk '/^ *fn / { name = $2; sub(/[(<].*/, "", name); next } { print name }' | sort -u)"
tests="$(run --list)"
for name in $names; do
	if ! printf '%s\n' "$tests" | grep -qE "(^|::)${name}: test$"; then
		echo "error: ${name} asks for seeds, but is no test" >&2
		exit 1
	fi
done

# The tests are built by now, so there is at least one round.
end=$(($(date +%s) + seconds))
while true; do
	export IRONBUS_SEEDS="$number"
	echo "IRONBUS_SEEDS=${number}"
	# shellcheck disable=SC2086 # These are several names.
	run $names
	[ "$(date +%s)" -lt "$end" ] || break
	# No test uses more of them than that.
	number=$((number + 100000))
done
