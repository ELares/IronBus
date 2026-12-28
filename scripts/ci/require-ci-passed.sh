#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Fails unless CI has passed for the checked-out commit on main. Releases that CI has not started itself run
# this first, so that nothing is published from a commit that does not build or whose tests fail.
#
# Usage, in a workflow with `actions: read` and the environment variable GH_TOKEN:
#   scripts/ci/require-ci-passed.sh
set -eu

commit="$(git rev-parse HEAD)"
run="$(gh run list --repo "$GITHUB_REPOSITORY" --workflow ci.yml --branch main --event push \
	--commit "$commit" --status success --limit 1 --json url --jq '.[].url')"
if [ -z "$run" ]; then
	echo "::error::CI has not passed on main for ${commit}, so it is not released. If CI is still running, run this workflow again when it has passed. If its run was cancelled because a newer commit was waiting, start that run again first."
	exit 1
fi
echo "ok: CI passed for ${commit}: ${run}"
