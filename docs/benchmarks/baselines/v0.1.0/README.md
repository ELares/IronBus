# v0.1.0 archived baselines

The performance and coverage baselines snapshotted at the `v0.1.0` release, so the
two dormant CI regression gates have something to compare against and begin
enforcing (issue #1068). Each subsequent release archives its own
`docs/benchmarks/baselines/<tag>/` directory; the CI gates point at the newest.

## `perf-baseline.json` — the #114 rolling-median perf gate baseline

Format: the `ironbus_bench::regression::Baseline` struct
(`crates/ironbus-bench/src/regression.rs`) — `{ "tag", "runs": [RunPoint...] }`,
one `RunPoint` per archived reference-device run
(`device`, `unix_secs`, `throughput_msgs_per_sec`, `p99_us`, `p999_us`,
`warmup_cov_ok`). The `regression-gate` job in `.github/workflows/ci.yml` passes
this file via `--baseline`, so the gate runs its ENFORCING path (per-device
7-day rolling median vs this baseline, thresholds: throughput -10%, p99 +15%,
p99.9 +25%) instead of the pre-release no-op.

**Provenance / honesty note.** These numbers are seeded from the committed
reference run history (`crates/ironbus-bench/tests/fixtures/regression-history.json`,
which encodes the documented ~60k msg/s reference-Pi4 target). Per
[`docs/BASELINE_RIG.md`](../../../BASELINE_RIG.md), the LIVE per-device macro-bench
runs (the #111 reference-device numbers) are a documented host/device residual
that CI cannot produce, so this is the best faithful baseline available at the
first tag. **Owner action to re-anchor:** replace these runs with the medians
from a real `ironbus bench` macro-bench run on the reference edge device (#111)
when one is next taken, keeping the same schema and `"tag": "v0.1.0"`.

## `coverage-baseline.json` — the #385 coverage-regression gate baseline

Format: `{ "tag", "line_coverage_pct", "tolerance_pct", "note" }`. The nightly
`coverage-regression-gate` step (`.github/workflows/nightly.yml`) reads it and
enforces `current >= line_coverage_pct - tolerance_pct`.

The number is the line coverage that the nightly run of 2026-12-14 measured on
commit `75799b0`. The log of the first nightly after the tag had expired by the
time it was recorded. Measure it with that job only: its runner has the C
toolchain that the instrumented build with all features needs, and builds the
same way every time.

`scripts/prepare-release.sh` sets the number to `null` in the baseline of a new
release. While it is `null`, the step prints the coverage and does not fail.
