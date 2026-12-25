#!/bin/sh
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Rust toolchain pin check (refs #142).
#
# Pinning the `dtolnay/rust-toolchain` action to a commit pins the installer, not Rust: unless it is told
# an exact release, it installs whatever stable is newest that day. A new release (a renamed std method, a
# new clippy lint) then turns every build red with no change in this repository, and a release build can
# no longer be reproduced from its tag.
#
# Usage: scripts/ci/toolchain-pin-check.sh [workflow-dir]
#
# Every `dtolnay/rust-toolchain` step must install one of
#   - `${{ env.RUST_STABLE }}`, which the workflow sets to an exact X.Y.Z, the same one everywhere,
#   - the MSRV from Cargo.toml,
#   - `nightly`, which fuzzing and Miri need.
set -eu

msrv="$(sed -n 's/^rust-version = "\([0-9.]*\)"$/\1.0/p' Cargo.toml)"

awk -v msrv="$msrv" '
	function value(line) {
		sub(/^[^:]*:[ \t]*/, "", line)
		sub(/[ \t]+(#.*)?$/, "", line)
		gsub(/"/, "", line)
		return line
	}
	function fail(where, what) {
		printf "::error::%s: %s\n", where, what
		bad = 1
	}
	function end_step() {
		if (step == "") return
		if (toolchain == "${{ env.RUST_STABLE }}") {
			if (!declared) fail(step, "uses RUST_STABLE, but no `env:` above it sets that")
		} else if (toolchain == "") {
			fail(step, "has no `toolchain:` input, so it installs the newest stable")
		} else if (toolchain != msrv && toolchain != "nightly") {
			fail(step, "installs " toolchain ", which is neither RUST_STABLE, nor the MSRV, nor nightly")
		}
		step = ""
	}
	FNR == 1 { end_step(); declared = 0 }
	/^[ \t]*RUST_STABLE:/ {
		declared = 1
		version = value($0)
		if (version !~ /^[0-9]+\.[0-9]+\.[0-9]+$/) {
			fail(FILENAME ":" FNR, "RUST_STABLE must be an exact X.Y.Z release, not " version)
		} else if (pinned == "") {
			pinned = version
		} else if (version != pinned) {
			fail(FILENAME ":" FNR, "RUST_STABLE is " version " here, but " pinned " in another workflow")
		}
	}
	/^[ \t]*-[ \t]/ { end_step() }
	/uses:[ \t]*dtolnay\/rust-toolchain@/ { step = FILENAME ":" FNR; toolchain = ""; steps++ }
	step != "" && /^[ \t]*toolchain:/ { toolchain = value($0) }
	END {
		end_step()
		if (!steps) fail("workflows", "no step installs Rust; has the action been replaced?")
		if (bad) exit 1
		print "ok: " steps " steps install Rust " pinned ", the MSRV " msrv " or nightly"
	}
' "${1:-.github/workflows}"/*.yml
