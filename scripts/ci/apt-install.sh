#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
# Installs packages of the distribution on a CI runner: apt-install.sh <package> ...
#
# The runners also know package sources of other vendors. If one of them is down, `apt-get update` fails, although nothing
# here comes from there. So what counts is whether the packages can be installed.
set -eu
tries=3
while :; do
  sudo apt-get update -q || echo "warning: some package sources could not be read" >&2
  if sudo apt-get install -q -y --no-install-recommends "$@"; then
    exit 0
  fi
  tries=$((tries - 1))
  if [ "$tries" -eq 0 ]; then
    echo "error: could not install $*" >&2
    exit 1
  fi
  echo "trying again in 20 seconds" >&2
  sleep 20
done
