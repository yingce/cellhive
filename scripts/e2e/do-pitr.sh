#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/lib.sh"
break_head=${E2E_PITR_BAD_HEAD:-0}
if [[ "$break_head" == 1 && -n "${CELLHIVE_BUCKET:-}" ]]; then
  e2e_fail 'PITR head fault injection needs a local file bucket'
fi

"$CELLHIVE_WORKERD" cellhive-build-info | grep -qx 'do-paging-lifecycle/1' || e2e_fail 'paging lifecycle fork required'
[[ -x "$E2E_BIN/do-runtime" ]] || e2e_fail 'build do-runtime first'

NS=e2epaging
DO_PORT=$((E2E_PORT_BASE + 6))
DO_GATE=$((E2E_PORT_BASE + 8))
AGENT="http://127.0.0.1:$E2E_AGENT_PORT"
ADMIN="http://127.0.0.1:$E2E_ADMIN_PORT"
export CELLHIVE_DO_RUNTIMES="http://127.0.0.1:$DO_PORT"
export CELLHIVE_DURABILITY=bucket CELLHIVE_UPLOAD_INTERVAL=250ms CELLHIVE_D1_PITR=1

start_do() {
  local name=$1 state="$E2E_BASE/$1-state"
  mkdir -p "$state"
  env CELLHIVE_CELL_URL="$AGENT" CELLHIVE_DO_ADDR="127.0.0.1:$DO_PORT" \
    CELLHIVE_DO_NODE="e2epaging-$name" CELLHIVE_DO_ADVERTISE="$CELLHIVE_DO_RUNTIMES" \
    CELLHIVE_DO_GATE_URL="http://127.0.0.1:$DO_GATE" CELLHIVE_DATA_DIR="$state" \
    CELLHIVE_LOG_DIR="$state/logs" CELLHIVE_RUNTIME_DIR="$state/render" \
    CELLHIVE_DO_RUNTIME_JS="$E2E_ROOT/workerd/do-runtime" \
    "$E2E_BIN/do-runtime" -scope-prefix "$NS/__do__" -listen "127.0.0.1:$DO_GATE" \
    >"$E2E_BASE/$name.log" 2>&1 &
  echo $! >"$E2E_BASE/$name.pid"
  e2e_wait_http "http://127.0.0.1:$DO_PORT/ready" 120 || e2e_fail "$name not ready"
}

stop_do() {
  local name=$1 pid
  pid=$(cat "$E2E_BASE/$name.pid")
  kill -TERM "$pid"
  wait "$pid"
  rm "$E2E_BASE/$name.pid"
}

invoke() {
  local body
  body=$(jq -cn --arg ns "$NS" --arg path "$1" \
    '{namespace:$ns,worker:"paging",class:"Bench",id:"single",request:{path:$path}}')
  curl --fail-with-body -sS --max-time 30 -H "Authorization: Bearer $(e2e_token scope "$NS" do BENCH)" \
    -H 'Content-Type: application/json' --data "$body" "$AGENT/v1/do/invoke"
}

archive() {
  local method=$1 route=$2
  shift 2
  curl --fail-with-body -sS --max-time 30 -X "$method" -H "Authorization: Bearer $(e2e_token admin)" \
    "$ADMIN/v1/control/do/pitr/$route" "$@"
}

owner() {
  curl --fail-with-body -sS --max-time 15 -H "Authorization: Bearer $(e2e_token internal)" \
    --get --data-urlencode "scope=$SHARD_SCOPE" "$AGENT/v1/internal/resolve" | jq -cer .owner
}

snapshot() {
  local point=$1 file=$2 bookmark
  bookmark=$(jq -er .bookmark <<<"$point")
  archive POST "restore?scope=$SCOPE" -H 'Content-Type: application/json' \
    --data "$(jq -cn --arg bookmark "$bookmark" '{bookmark:$bookmark}')" --output "$file"
}

e2e_log "$E2E_BASE"
e2e_start_agent agent "$E2E_AGENT_PORT" "$E2E_ADMIN_PORT" '' "$E2E_BASE/agent"
e2e_cli app create "$NS" >/dev/null
sha=$(e2e_upload "$E2E_ROOT/scripts/e2e/fixtures/do-paging-fleet.js")
jq -cn --arg ns "$NS" --arg sha "$sha" \
  '{namespace:$ns,worker:"paging",bundle_sha:$sha,compatibility_date:"2026-09-01",bindings:[{type:"do",name:"BENCH",id:"Bench"}]}' \
  >"$E2E_BASE/deploy.json"
e2e_deploy "$E2E_BASE/deploy.json" >"$E2E_BASE/deployed.json"
SCOPE=$(python3 - "$NS" "$(jq -er .storage_id "$E2E_BASE/deployed.json")" <<'PY'
import base64, sys
namespace, storage_id = sys.argv[1:]
encoded = base64.urlsafe_b64encode(f"{storage_id}/Bench/Bench/single".encode()).decode().rstrip("=")
print(f"{namespace}/Bench/{encoded}")
PY
)
SHARD_SCOPE=$(python3 - "$NS" <<'PY'
import sys
ns = sys.argv[1]
h = 2166136261
for b in f"{ns}/paging/Bench/single".encode():
    h = ((h ^ b) * 16777619) & 0xffffffff
print(f"{ns}/__do__/paging~Bench~shard{h % 16}")
PY
)

start_do rta
e2e_need "$(invoke '/seed?rows=3')" seeded
first_owner=$(owner)
old_epoch=$(jq -er .epoch <<<"$first_owner")
e2e_need "$(invoke /inc | jq -er .v)" 1
sleep 1
before=$(archive POST "enable?scope=$SCOPE") || e2e_fail "enable failed: $before"
echo "before: $(jq -c '{txid,time}' <<<"$before")"

e2e_need "$(invoke /inc | jq -er .v)" 2
before_txid=$(jq -er .txid <<<"$before")
automatic=
for i in $(seq 1 45); do
  points=$(archive GET "points?scope=$SCOPE&limit=1")
  if jq -e --argjson before "$before_txid" '.points[0].txid > $before' <<<"$points" >/dev/null; then
    automatic=$(jq -cer '.points[0]' <<<"$points")
    break
  fi
  sleep 1
done
[[ -n "$automatic" ]] || e2e_fail 'DO background archive did not publish the new L0'
echo "background: $(jq -c '{txid,time}' <<<"$automatic")"

stop_do rta
if [[ "$break_head" == 1 ]]; then e2e_pitr_break_head "$SCOPE"; fi
start_do rtb
e2e_need "$(invoke /read | jq -er .v)" 2
new_owner=$(owner)
jq -en --argjson a "$first_owner" --argjson b "$new_owner" '$b.epoch>$a.epoch and $a.node!=$b.node' >/dev/null
echo "shard owner: epoch $old_epoch -> $(jq -er .epoch <<<"$new_owner")"
e2e_need "$(invoke /inc | jq -er .v)" 3
if [[ "$break_head" == 1 ]]; then
  e2e_need "$(invoke /read | jq -er .v)" 3
  e2e_pitr_restore_head "$SCOPE" do
fi
sleep 1
after=$(archive POST "bookmark?scope=$SCOPE") || e2e_fail "post-takeover bookmark failed: $after"
echo "after: $(jq -c '{txid,time}' <<<"$after")"
jq -en --argjson a "$automatic" --argjson b "$after" '$b.txid>$a.txid' >/dev/null

snapshot "$before" "$E2E_BASE/before.sqlite"
snapshot "$automatic" "$E2E_BASE/automatic.sqlite"
snapshot "$after" "$E2E_BASE/after.sqlite"
python3 - "$E2E_BASE" <<'PY'
import hashlib, pathlib, sqlite3, sys
root = pathlib.Path(sys.argv[1])
payload = None
for filename, expected in (("before.sqlite", 1), ("automatic.sqlite", 2), ("after.sqlite", 3)):
    with sqlite3.connect(f"{(root / filename).as_uri()}?mode=ro", uri=True) as db:
        assert db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        rows = db.execute("SELECT b FROM payload ORDER BY id").fetchall()
        assert len(rows) == 3 and all(len(row[0]) == 65536 for row in rows)
        proof = hashlib.sha256(b"".join(row[0] for row in rows)).digest()
        if payload is None:
            payload = proof
        assert payload == proof, filename
        assert db.execute("SELECT v FROM counter").fetchone()[0] == expected, filename
    print(f"{filename}: counter={expected} integrity=ok payload=verified")
PY
e2e_need "$(invoke /read | jq -er .v)" 3
echo 'E2E-DO-PITR: PASS'
