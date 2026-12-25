#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Opens an issue for every job of a nightly run that did not pass, unless one is open already. A
# failed scheduled run is easy to miss: none of the first 190 had passed.
#
# Environment:
#   RESULTS   the jobs and their results, as GitHub passes them in the `needs` context:
#             {"miri": {"result": "failure", ...}, ...}
#   RUN_URL   the address of the run
#   GH_REPO   owner/name of the repository
# Needs `jq`, and `gh` with `issues: write`.
set -eu

# A job that ran into its time limit counts as cancelled.
jobs="$(printf '%s' "$RESULTS" |
	jq -r 'to_entries[] | select(.value.result == "failure" or .value.result == "cancelled") | .key')"

for job in $jobs; do
	title="[nightly] the ${job} job fails"
	open="$(gh issue list --state open --search "\"${title}\" in:title" --json title \
		--jq "[.[] | select(.title == \"${title}\")] | length")"
	if [ "$open" -ne 0 ]; then
		echo "already reported: ${title}"
		continue
	fi
	gh issue create --title "$title" --label "area:testing" --body "The \`${job}\` job of the nightly workflow did not pass: ${RUN_URL}

As long as this issue is open, further failures of the job are not reported.

Filed by \`scripts/ci/nightly-report.sh\`."
done
