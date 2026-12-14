#!/usr/bin/env bash
# RPO=0 fault injection (celld-style): write keys, SIGKILL the owner mid-stream,
# DELETE its local data directory, then take over on another node and require
# every bucket-confirmed key to come back exactly from the bucket replica.
#
# Usage: scripts/rpo-zero-fault.sh
# Env: N KILL_AT LEASE_TTL OUT
set -euo pipefail

ROOT=${ROOT:-$(cd "$(dirname "$0")/.." && pwd)}
cd "$ROOT"

BIN=${E2E_BIN:-$ROOT/bin}
# Derive the same role credentials as cell-agent (ADR-137); the dev root is
# enabled so no secret needs to be passed around.
export CELLHIVE_ALLOW_INSECURE_DEFAULTS=1
RUN=${RUN:-$(mktemp -d /tmp/cellhive-rpo-XXXXXX)}
BUCKET=$RUN/bucket
D1=$RUN/d1
D2=$RUN/d2
N=${N:-2000}
KILL_AT=${KILL_AT:-1200}
LEASE_TTL=${LEASE_TTL:-3s}
OUT=${OUT:-docs/archive/bench/rpo-zero-fault.txt}
A_PORT=${A_PORT:-17001}
A_ADMIN_PORT=${A_ADMIN_PORT:-17802}
B_PORT=${B_PORT:-17011}
B_ADMIN_PORT=${B_ADMIN_PORT:-17812}
A_URL="http://127.0.0.1:$A_PORT"
A_ADMIN="http://127.0.0.1:$A_ADMIN_PORT"
B_URL="http://127.0.0.1:$B_PORT"
B_ADMIN="http://127.0.0.1:$B_ADMIN_PORT"
# Root-derived credentials (ADR-137): the dev root is used when ALLOW_INSECURE
# is set, and the same derivation is applied by cell-agent.
export E2E_BIN="$BIN"
auth() { node "$ROOT/scripts/e2e/jwt.cjs" "$@"; }

# Never send the fault test to an unrelated service already using these ports.
python3 - <<PY || exit 1
import socket
for port in (int("$A_PORT"), int("$B_PORT"), int("$A_ADMIN_PORT"), int("$B_ADMIN_PORT")):
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError as exc:
            raise SystemExit(f"port {port} is unavailable: {exc}")
PY

A=""; B=""
cleanup() {
  for pid in "$A" "$B"; do
    if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; fi
  done
}
trap cleanup EXIT

mkdir -p "$(dirname "$OUT")" "$RUN"
mkdir "$BUCKET" "$D1" "$D2"
: > "$OUT"
echo "# RPO=0 fault injection: SIGKILL owner mid-write + delete local DB" | tee -a "$OUT"
echo "# date=$(date -Is) host=$(hostname) N=$N KILL_AT=$KILL_AT LEASE_TTL=$LEASE_TTL" | tee -a "$OUT"

start_node() { # name data_dir rest admin
  env CELLHIVE_NODE_ID="$1" CELLHIVE_REST_ADDR="127.0.0.1:$3" CELLHIVE_ADMIN_ADDR="127.0.0.1:$4" \
    CELLHIVE_ADVERTISE="127.0.0.1:$3" CELLHIVE_PEER_URL="http://127.0.0.1:$3" \
    CELLHIVE_LEASE_TTL="$LEASE_TTL" CELLHIVE_BUCKET_DIR="$BUCKET" CELLHIVE_DATA_DIR="$2" \
    CELLHIVE_DURABILITY=bucket CELLHIVE_ALLOW_INSECURE_DEFAULTS=1 \
    "$BIN/cell-agent" > "$RUN/$1.log" 2>&1 &
  node_pid=$!
}
claim() { curl -s -o /dev/null -w "%{http_code}" -H "Authorization: Bearer $(auth internal)" -X POST "$1/v1/internal/claim" -d "{\"scope\":\"$2\"}"; }
wait_claim() { for _ in $(seq 1 60); do [[ "$(claim "$1" __platform__/__control__/main)" == "200" ]] && return 0; sleep 0.25; done; return 1; }

start_node a "$D1" "$A_PORT" "$A_ADMIN_PORT"
A=$node_pid
wait_claim "$A_URL" || { echo "node A not ready"; exit 1; }
# Make the empty spool unavailable after startup so writes require bucket PUT.
# rmdir stops the test if the spool contains any startup data.
rmdir "$D1/upload-spool"
CELLHIVE_ADMIN_URL="$A_ADMIN" "$BIN/cellhive" app create capA > /dev/null
resource=$(CELLHIVE_ADMIN_URL="$A_ADMIN" "$BIN/cellhive" resource create capA kv KV)
KV_ID=$(jq -er '.id' <<< "$resource")
KV_SCOPE=$(jq -er '.scope' <<< "$resource")

bucket_commits() {
  curl -fsS -H "Authorization: Bearer $(auth internal)" "$A_URL/metrics" |
    awk '/^cellhive_commit_total\{mode="bucket(-batch)?"\}/ { total += $NF } END { print total+0 }'
}
bucket_commits_before=$(bucket_commits)

ACKED=$RUN/acked.txt
: > "$ACKED"
for i in $(seq 1 "$N"); do
  code=$(curl -sS -o "$RUN/put-response" -w "%{http_code}" -X POST "$A_URL/v1/kv/put?ns=capA&key=k$i" \
    -H "Authorization: Bearer $(auth scope capA kv "$KV_ID")" --data "v$i")
  if [[ "$code" != "200" ]]; then
    echo "PUT k$i failed (HTTP $code): $(cat "$RUN/put-response")" >&2
    exit 1
  fi
  echo "k$i v$i" >> "$ACKED"
  if [[ "$i" == "$KILL_AT" ]]; then
    bucket_commit_delta=$(($(bucket_commits) - bucket_commits_before))
    if (( bucket_commit_delta < i )); then
      echo "only $bucket_commit_delta object-store commits for $i acknowledged writes" | tee -a "$OUT"
      exit 1
    fi
    echo "object-store commits before fault: $bucket_commit_delta" | tee -a "$OUT"
    kill -KILL "$A"
    wait "$A" 2>/dev/null || [[ $? == 137 ]]
    A=""
    echo "killed node a at key $i" | tee -a "$OUT"
    break
  fi
done
[[ -z "$A" ]] || { echo "fault was not injected" >&2; exit 1; }
ACKN=$(wc -l < "$ACKED")
echo "acked keys before crash: $ACKN (SIGKILL at $KILL_AT)" | tee -a "$OUT"

# Destroy the dead owner's local state: recovery can only come from the bucket.
rm -rf "$D1"
sleep 4   # owner lease expires

start_node b "$D2" "$B_PORT" "$B_ADMIN_PORT"
B=$node_pid
wait_claim "$B_URL" || { echo "node B not ready"; exit 1; }
for sc in capA/__control__/main "$KV_SCOPE"; do
  status=$(claim "$B_URL" "$sc")
  echo "takeover $sc -> $status" | tee -a "$OUT"
  [[ "$status" == 200 ]] || exit 1
done

missing=0
wrong=0
read_errors=0
while read -r k v; do
  code=$(curl -sS -o "$RUN/get-response" -w "%{http_code}" "$B_URL/v1/kv/get?ns=capA&key=$k" \
    -H "Authorization: Bearer $(auth scope capA kv "$KV_ID")")
  case "$code" in
    200) if [[ "$(cat "$RUN/get-response")" != "$v" ]]; then wrong=$((wrong+1)); fi ;;
    404) missing=$((missing+1)) ;;
    *) read_errors=$((read_errors+1)) ;;
  esac
done < "$ACKED"
echo "verified acked keys on node B: missing=$missing wrong=$wrong read_errors=$read_errors (of $ACKN)" | tee -a "$OUT"

if ! restore_output=$("$BIN/restoreverify" -bucket "$BUCKET" -scope "$KV_SCOPE" -epoch 1 -out "$RUN/restored.db" 2>&1); then
  echo "restoreverify failed: $restore_output" | tee -a "$OUT"
  exit 1
fi
echo "$restore_output" | tee -a "$OUT"
if ! python3 -c 'import json,sys; d=json.loads(sys.argv[1]); sys.exit(0 if d["integrity"] == "ok" and d["keys"] == int(sys.argv[2]) else 1)' "$restore_output" "$ACKN"; then
  echo "restoreverify integrity/key count does not match acknowledgements" | tee -a "$OUT"
  exit 1
fi

if [[ "$missing" == "0" && "$wrong" == "0" && "$read_errors" == "0" && "$ACKN" -eq "$KILL_AT" && "$ACKN" -gt 100 ]]; then
  echo "RPO-ZERO: PASS ($ACKN acked keys all present and exact)" | tee -a "$OUT"
  exit 0
fi
echo "RPO-ZERO: FAIL (missing=$missing wrong=$wrong read_errors=$read_errors acked=$ACKN)" | tee -a "$OUT"
exit 1
