#!/usr/bin/env bash
# The upgrade validation gate: the workflow's own tests, then its two
# examples. examples/upgrade-check/run.sh records evidence for the supported
# compiled job with a baseline and checks candidates against it;
# examples/sql-upgrade-check/run.sh does the same for SQL jobs the user
# supplies and for savepoints that already exist. Every build process runs
# under proven loopback-only isolation.
#
#   scripts/upgrade-gate.sh           the bounded subset of each (what CI runs)
#   scripts/upgrade-gate.sh --full    every scenario of each: the local
#                                     qualification, the pinned prior releases
#                                     included (built from their tags if absent)
#
# CLINK_BIN_DIR (default build/) must hold clink, clink_node, clink_submit_sql
# and the compiled example's job modules. The SQL example also needs a
# ClickHouse server binary, CLICKHOUSE_SERVER or `clickhouse` on PATH, and the
# full form a Docker daemon for its Kafka broker and Python with pyarrow and
# confluent-kafka (examples/sql-upgrade-check/run.sh says what each is for).
# WORK, when set, keeps the compiled job's bundle under WORK/compiled and the
# SQL jobs' under WORK/sql; otherwise each makes a temporary directory and
# prints it. Exit 0 only when every expectation of both was met and, with
# --full, every scenario ran.
set -euo pipefail

repo=$(cd "$(dirname "$0")/.." && pwd)
full=0
for a in "$@"; do
    case "$a" in
        --full) full=1 ;;
        *) echo "usage: scripts/upgrade-gate.sh [--full]" >&2; exit 2 ;;
    esac
done

# Checked before anything runs, so a gate that cannot run its SQL half says so
# at once instead of after the compiled half has passed.
bin=${CLINK_BIN_DIR:-$repo/build}
[ -x "$bin/clink_submit_sql" ] ||
    { echo "upgrade-gate: $bin/clink_submit_sql is missing; the gate checks SQL jobs too, so build the tree with the SQL frontend" >&2; exit 2; }
clickhouse=${CLICKHOUSE_SERVER:-$(command -v clickhouse || true)}
[ -n "$clickhouse" ] && [ -x "$clickhouse" ] ||
    { echo "upgrade-gate: a ClickHouse server binary is needed for the SQL jobs: set CLICKHOUSE_SERVER, or put clickhouse on PATH" >&2; exit 2; }

echo "==> The workflow's tests"
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s "$repo/python/clink-audit/tests" \
    -p 'test_upgrade*.py'
# The reference library is read from the tree: the gate may have no network to
# install it with, and it needs nothing outside the standard library here.
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$repo/python/clink-reference" python3 -m unittest discover \
    -s "$repo/python/clink-reference/tests" -p 'test_upgrade_reference.py'

run_example() {
    local name=$1 script=$2
    if [ -n "${WORK:-}" ]; then
        if [ "$full" = 1 ]; then WORK="$WORK/$name" "$script"; else WORK="$WORK/$name" QUICK=1 "$script"; fi
    else
        if [ "$full" = 1 ]; then "$script"; else QUICK=1 "$script"; fi
    fi
}

echo "==> The compiled job's example"
run_example compiled "$repo/examples/upgrade-check/run.sh"

echo "==> The SQL jobs' example"
CLICKHOUSE_SERVER=$clickhouse run_example sql "$repo/examples/sql-upgrade-check/run.sh"
