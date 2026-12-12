#!/usr/bin/env bash
# The qualification of upgrade validation for SQL jobs: every scenario in
# sql_upgrade_scenarios.py, against this build and the pinned prior release.
#
#   examples/sql-upgrade-check/run.sh                  every scenario
#   QUICK=1 examples/sql-upgrade-check/run.sh          the bounded subset CI runs
#   ONLY=control,history examples/sql-upgrade-check/run.sh   named scenarios
#   SEEDS=5,6,7 examples/sql-upgrade-check/run.sh      other seeds for the generated layouts
#
# CLINK_BIN_DIR (default build/) must hold clink, clink_node and
# clink_submit_sql. A ClickHouse server binary is needed, CLICKHOUSE_SERVER or
# `clickhouse` on PATH: every command starts a disposable server from it.
#
# The full qualification also uses, and says so when one is missing:
#   the prior release v0.16.3 at the commit pinned below, built with the SQL
#     frontend from this repository's own tag (never downloaded) into
#     CLINK_SUC_PRIOR_DIR (default build/upgrade-baselines/v0.16.3) when
#     absent; the tag must resolve to the pinned commit or nothing is built
#   a release built without the SQL frontend, CLINK_SUC_OLDER_DIR (default
#     build/upgrade-baselines/v0.15.0, which examples/upgrade-check/run.sh
#     builds), to show a missing capability reported as one
#   a Kafka broker, started here with Docker (docker-compose.yml) unless
#     KAFKA_BOOTSTRAP names one that is disposable, and removed afterwards
#   Python with pyarrow (the faults that rewrite a snapshot) and
#     confluent-kafka (the broker scenario)
#
# WORK (default a new temporary directory) keeps everything: results/summary.txt,
# scenarios.json, not-run.json, failures.json, builds.json, evidence.json,
# commands.txt, costs.json and logs/, every evidence set, report and run.
# Exit 0: every scenario ran and every expectation was met. 1: an expectation
# was not met. 3: every expectation of the scenarios that ran was met, and
# some scenarios did not run (summary.txt names them): not a qualification.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
bin=${CLINK_BIN_DIR:-$repo/build}
prior_tag=v0.16.3
prior_commit=a7cf722f0043229f159bb53c19df1209cbee28b4
prior=${CLINK_SUC_PRIOR_DIR:-$repo/build/upgrade-baselines/$prior_tag}
older=${CLINK_SUC_OLDER_DIR:-$repo/build/upgrade-baselines/v0.15.0}
export WORK=${WORK:-$(mktemp -d "${TMPDIR:-/tmp}/clink-sql-upgrade-check.XXXXXX")}
# The broker's log is written there before the scenarios create anything.
mkdir -p "$WORK"

python3 -c 'import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)' ||
    { echo "run.sh: Python 3.10 or later is needed" >&2; exit 2; }
for f in clink clink_node clink_submit_sql; do
    [ -x "$bin/$f" ] || { echo "run.sh: $bin/$f is missing; build the tree first" >&2; exit 2; }
done
export CLICKHOUSE_SERVER=${CLICKHOUSE_SERVER:-$(command -v clickhouse || true)}
[ -n "$CLICKHOUSE_SERVER" ] && [ -x "$CLICKHOUSE_SERVER" ] ||
    { echo "run.sh: a ClickHouse binary is needed: set CLICKHOUSE_SERVER, or put clickhouse on PATH" >&2; exit 2; }

build_prior() {
    local have
    have=$(git -C "$repo" rev-parse "$prior_tag^{commit}" 2>/dev/null || true)
    if [ "$have" != "$prior_commit" ]; then
        echo "run.sh: $prior_tag resolves to '${have:-nothing}', not the pinned $prior_commit; not building it" >&2
        return 1
    fi
    echo "==> Building the prior release $prior_tag ($prior_commit) into $prior"
    mkdir -p "$prior"
    [ -d "$prior/src/.git" ] || git clone --quiet --no-checkout "$repo" "$prior/src"
    git -C "$prior/src" checkout --quiet --detach "$prior_commit"
    cmake -S "$prior/src" -B "$prior/build" -DCMAKE_BUILD_TYPE=RelWithDebInfo \
        -DCLINK_BUILD_TESTS=OFF -DCLINK_BUILD_EXAMPLES=OFF -DCLINK_BUILD_IMPLS=ON \
        -DCLINK_BUILD_SQL=ON -DCMAKE_INSTALL_PREFIX="$prior/prefix" >"$prior/configure.log" 2>&1
    cmake --build "$prior/build" --parallel 10 >"$prior/build.log" 2>&1
    cmake --install "$prior/build" >"$prior/install.log" 2>&1
}

prior_ready() {
    [ -x "$prior/prefix/bin/clink_node" ] && [ -x "$prior/prefix/bin/clink_submit_sql" ] &&
        [ "$(git -C "$prior/src" rev-parse HEAD 2>/dev/null)" = "$prior_commit" ]
}

compose() { docker compose -f "$here/docker-compose.yml" "$@"; }

if [ "${QUICK:-0}" != 1 ]; then
    prior_ready || build_prior || echo "run.sh: the prior release was not built; its scenarios will be reported as not run" >&2
    if prior_ready; then
        export CLINK_SUC_PRIOR_DIR=$prior CLINK_SUC_PRIOR_COMMIT=$prior_commit
    fi
    if [ -x "$older/prefix/bin/clink_node" ] && [ ! -e "$older/prefix/bin/clink_submit_sql" ]; then
        export CLINK_SUC_OLDER_DIR=$older
    fi
    if [ -z "${KAFKA_BOOTSTRAP:-}" ] && docker info >/dev/null 2>&1 &&
       python3 -c 'import confluent_kafka' 2>/dev/null; then
        export COMPOSE_PROJECT_NAME=clink-sql-upgrade-check-$$
        export KAFKA_PORT=${KAFKA_PORT:-29292}
        trap 'compose down --volumes --remove-orphans >/dev/null 2>&1 || true' EXIT
        echo "==> Starting a Kafka broker on 127.0.0.1:$KAFKA_PORT"
        if compose up --detach --wait >"$WORK/kafka-up.log" 2>&1; then
            export KAFKA_BOOTSTRAP=127.0.0.1:$KAFKA_PORT
        else
            echo "run.sh: the broker did not start (see $WORK/kafka-up.log); its scenario will be reported as not run" >&2
        fi
    fi
else
    unset CLINK_SUC_PRIOR_DIR CLINK_SUC_PRIOR_COMMIT CLINK_SUC_OLDER_DIR KAFKA_BOOTSTRAP
fi

export CLINK_BIN_DIR=$bin
echo "==> Qualifying upgrade validation for SQL jobs; everything is kept under $WORK"
python3 "$here/sql_upgrade_scenarios.py"
