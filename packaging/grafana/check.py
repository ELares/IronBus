#!/usr/bin/env python3
# SPDX-License-Identifier: MIT OR Apache-2.0
"""Checks the dashboard, the alerts, and the names of metrics in the documents.

- The dashboard is what `dashboard_gen.py` writes.
- Every `ironbus_*` name in the dashboard, the alerts, README.md and docs/ is a metric that the broker has, and
  docs/METRICS.md explains every metric. Only docs/UPDATING.md also names some that are gone.
- Prometheus understands every query and every rule. This needs its tool `promtool`.

Nobody notices such a mistake otherwise: the panel is empty, or the alert never comes.

Usage: python3 packaging/grafana/check.py [<path of promtool>]
"""
import json
import pathlib
import re
import subprocess
import sys

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parent.parent
DASHBOARD = HERE / "ironbus-dashboard.json"
ALERTS = HERE / "ironbus-alerts.yml"
HEALTH = ROOT / "crates/ironbus-server/src/health.rs"

# What else begins like a metric: the crates, as they are called in Rust.
CRATES = {path.name.replace("-", "_") for path in (ROOT / "crates").iterdir()}


def metrics():
    """The names of all metrics, and what kind each of them is."""
    code, tests = HEALTH.read_text().split("\nmod tests {", 1)
    # A test compares this list with what a broker serves.
    listed = tests[tests.index("const FROZEN_METRIC_TYPES"):]
    kinds = dict(re.findall(r'\("(ironbus_\w+)",\s*"(\w+)"\)', listed[:listed.index("];")]))
    # Not every broker has these. For example, only a node of a cluster has those in node.rs.
    for text in (code, (HEALTH.with_suffix("") / "node.rs").read_text()):
        kinds.update(re.findall(r"# TYPE (ironbus_\w+) (\w+)", text))
    text = HEALTH.with_suffix("").joinpath("links.rs").read_text()
    kinds.update(re.findall(r'"(ironbus_link_\w+)",\s*"(\w+)"', text))
    return kinds


def unknown_names(text, names):
    """The names in this text that are no metrics, with their lines. A name can also be the beginning of several ones: `ironbus_link_*`."""
    for found in re.finditer(r"(?<![\w/-])ironbus_\w+", text):
        name = found.group()
        is_beginning = name.endswith("_") or text[found.end():found.end() + 1] == "*"
        if is_beginning and any(other.startswith(name) for other in names):
            continue
        if name not in names and name not in CRATES:
            yield name, text.count("\n", 0, found.start()) + 1


def queries(part):
    """All queries in this part of the dashboard."""
    if isinstance(part, dict):
        if isinstance(part.get("expr"), str):
            yield part["expr"]
        part = part.values()
    if not isinstance(part, str) and hasattr(part, "__iter__"):
        for below in part:
            yield from queries(below)


def main():
    problems = []
    kinds = metrics()
    parts = ("_bucket", "_sum", "_count")
    names = set(kinds) | {name + part for name, kind in kinds.items() if kind == "histogram" for part in parts}

    dashboard = DASHBOARD.read_text()
    written = subprocess.run([sys.executable, HERE / "dashboard_gen.py", "--stdout"], check=True, capture_output=True, text=True)
    if written.stdout != dashboard:
        problems.append(f"{DASHBOARD.name} is not what dashboard_gen.py writes")

    docs = set((ROOT / "docs").rglob("*.md")) - {ROOT / "docs/UPDATING.md"}
    files = [DASHBOARD, ALERTS, ROOT / "README.md", *sorted(docs)]
    for file in files:
        for name, line in unknown_names(file.read_text(), names):
            problems.append(f"{file.relative_to(ROOT)}:{line}: the broker has no metric {name}")
    explained = set(re.findall(r"ironbus_\w+", (ROOT / "docs/METRICS.md").read_text()))
    problems += [f"docs/METRICS.md does not explain {name}" for name in sorted(set(kinds) - explained)]

    found = list(queries(json.loads(dashboard)))
    if len(sys.argv) > 1:
        promtool = sys.argv[1]
        for query in found:
            # Grafana puts a time there.
            query = query.replace("$__rate_interval", "5m")
            checked = subprocess.run([promtool, "--experimental", "promql", "format", query], capture_output=True, text=True)
            if checked.returncode != 0:
                problems.append(f"Prometheus does not understand this query: {query}\n  {checked.stderr.strip()}")
        checked = subprocess.run([promtool, "check", "rules", "--lint=all", "--lint-fatal", ALERTS], capture_output=True, text=True)
        if checked.returncode != 0:
            problems.append(f"{ALERTS.name}: {checked.stdout.strip()} {checked.stderr.strip()}")

    print(f"{len(kinds)} metrics, {len(found)} queries, {len(files)} files")
    for problem in problems:
        print("-", problem)
    sys.exit(1 if problems else 0)


if __name__ == "__main__":
    main()
