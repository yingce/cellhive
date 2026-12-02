#!/usr/bin/env bash
# Exercise checked-in example sources through the production CLI and runtimes.
set -euo pipefail
source "$(dirname "$0")/lib.sh"
export CELLHIVE_SERVICE_NATIVE=1
export CELLHIVE_AI_URL="http://127.0.0.1:$((E2E_PORT_BASE+9))"
export CELLHIVE_AI_KEY=example-fixture-key
export CELLHIVE_IMAGES_PUBLIC_URL="http://127.0.0.1:$E2E_RT_PORT"
export CELLHIVE_DO_RUNTIMES="http://127.0.0.1:$((E2E_PORT_BASE+6))"
python3 "$E2E_ROOT/scripts/e2e/examples.py" ai "$((E2E_PORT_BASE+9))" > "$E2E_BASE/ai.log" 2>&1 &
echo $! > "$E2E_BASE/ai.pid"
e2e_start_agent examples "$E2E_AGENT_PORT" "$E2E_ADMIN_PORT" "http://127.0.0.1:$E2E_RT_INTERNAL" "$E2E_BASE/agent"
e2e_start_runtime rt "http://127.0.0.1:$E2E_AGENT_PORT" "$E2E_RT_PORT" "$E2E_RT_INTERNAL"
e2e_cli app create demo >/dev/null
E2E_KV_ID=$(e2e_cli resource create demo kv KV | jq -er .id)
e2e_cli resource create demo r2 FILES >/dev/null
E2E_D1_ID=$(e2e_cli resource create demo d1 DB | jq -er .id)
E2E_QUEUE_ID=$(e2e_cli queue create demo JOBS | jq -er .id)
e2e_cli queue create demo DLQ >/dev/null
export E2E_KV_ID E2E_D1_ID E2E_QUEUE_ID
e2e_cli workflow create demo report-builder >/dev/null
e2e_cli vectorize create demo VEC --dimensions 3 --metric cosine >/dev/null
e2e_cli resource create demo hyperdrive HYDR --connection-string 'postgres://example:example@127.0.0.1:5432/example' >/dev/null
mkdir -p "$E2E_BASE/do"
env -u CELLHIVE_BUCKET -u CELLHIVE_BUCKET_DIR \
 CELLHIVE_CELL_URL="http://127.0.0.1:$E2E_AGENT_PORT" \
 CELLHIVE_DO_ADDR="127.0.0.1:$((E2E_PORT_BASE+6))" CELLHIVE_DO_NODE=examples-do \
 CELLHIVE_DO_ADVERTISE="http://127.0.0.1:$((E2E_PORT_BASE+6))" \
 CELLHIVE_LOG_DIR="$E2E_BASE/do/logs" CELLHIVE_DATA_DIR="$E2E_BASE/do" CELLHIVE_RUNTIME_DIR="$E2E_BASE/do/render" \
 CELLHIVE_DO_RUNTIME_JS="$E2E_ROOT/workerd/do-runtime" \
 CELLHIVE_DO_GATE_URL="http://127.0.0.1:$((E2E_PORT_BASE+8))" \
 E2E_GATE="$((E2E_PORT_BASE+8))" E2E_DO_PORT="$((E2E_PORT_BASE+6))" \
 setsid bash -c '

 exec "$E2E_BIN/do-runtime" \
 -scope-prefix demo/__do__ -listen "127.0.0.1:$E2E_GATE"
 ' > "$E2E_BASE/do.log" 2>&1 &
echo $! > "$E2E_BASE/do.pid"
e2e_wait_http "http://127.0.0.1:$((E2E_PORT_BASE+6))/ready" 120 || e2e_fail 'DO startup'
export E2E_BASE E2E_ROOT E2E_ADMIN_PORT E2E_RT_PORT
python3 "$E2E_ROOT/scripts/e2e/examples.py" run

if [[ ${E2E_RUN_DO_RPS:-0} == 1 ]]; then
  CELLHIVE_ADMIN_URL="http://127.0.0.1:$E2E_ADMIN_PORT" DO_RPS_URL="http://127.0.0.1:$E2E_RT_PORT" \
    bash "$E2E_ROOT/scripts/e2e/do-runtime-rps.sh"
fi
