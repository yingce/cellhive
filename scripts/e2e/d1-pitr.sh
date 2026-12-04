#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/lib.sh"
break_head=${E2E_PITR_BAD_HEAD:-0}
if [[ "$break_head" == 1 && -n "${CELLHIVE_BUCKET:-}" ]]; then
  e2e_fail 'PITR head fault injection needs a local file bucket'
fi
export CELLHIVE_CONTROL_URL="http://127.0.0.1:$E2E_AGENT_PORT"
export CELLHIVE_DURABILITY=bucket CELLHIVE_UPLOAD_INTERVAL=2s
unset CELLHIVE_D1_PITR
ns=pitr-e2e
e2e_start_agent owner-a "$E2E_AGENT_PORT" "$E2E_ADMIN_PORT" '' "$E2E_BASE/agent-a"
admin() {
  local verb="$1" route="$2"
  shift 2
  curl --fail-with-body -sS --max-time 25 -X "$verb" -H "Authorization: Bearer $(e2e_token admin)" \
    "http://127.0.0.1:$E2E_ADMIN_PORT/v1/control/d1/pitr/$route" "$@"
}
owner() {
  curl --fail-with-body -sS --max-time 15 -H "Authorization: Bearer $(e2e_token internal)" \
    --get --data-urlencode "scope=$scope" "$CELLHIVE_CONTROL_URL/v1/internal/resolve" | jq -cer .owner
}
e2e_cli app create "$ns" >/dev/null
resource=$(e2e_cli resource create "$ns" d1 original)
id=$(jq -er .id <<<"$resource")
scope=$(jq -er .scope <<<"$resource")
e2e_cli d1 execute "$ns" "$id" --command "CREATE TABLE sales(value TEXT);" --command "INSERT INTO sales VALUES ('original')" >/dev/null
first_owner=$(owner)
if [[ "$break_head" == 1 ]]; then
  [[ ! -e "$(e2e_pitr_head "$scope")" ]] || e2e_fail 'unenrolled D1 created a PITR head'
fi
first=$(admin POST "enable?scope=$scope")
echo "enable: $(jq -c '{txid,time}' <<<"$first")"
e2e_cli d1 execute "$ns" "$id" --command "UPDATE sales SET value='changed'" >/dev/null
second=$(admin POST "bookmark?scope=$scope")
echo "bookmark: $(jq -c '{txid,time}' <<<"$second")"
jq -en --argjson a "$first" --argjson b "$second" '$a.txid < $b.txid' >/dev/null

e2e_cli d1 execute "$ns" "$id" --command "UPDATE sales SET value='automatic'" >/dev/null
old_txid=$(jq -er .txid <<<"$second")
automatic=
for i in $(seq 1 45); do
  points=$(admin GET "points?scope=$scope&limit=1")
  if jq -e --argjson prev "$old_txid" '.points[0].txid > $prev' <<<"$points" >/dev/null; then
    automatic=$(jq -cer '.points[0]' <<<"$points")
    break
  fi
  sleep 1
done
[[ -n "$automatic" ]] || e2e_fail 'background archive did not publish the new L0'
echo "background: $(jq -c '{txid,time}' <<<"$automatic")"

pid=$(cat "$E2E_BASE/owner-a.pid")
kill -TERM "$pid"
for i in $(seq 1 60); do
  kill -0 "$pid" 2>/dev/null || break
  sleep .25
done
if kill -0 "$pid" 2>/dev/null; then e2e_fail "owner A did not drain"; fi
if [[ "$break_head" == 1 ]]; then e2e_pitr_break_head "$scope"; fi
e2e_start_agent owner-b "$E2E_AGENT_PORT" "$E2E_ADMIN_PORT" '' "$E2E_BASE/agent-b"
e2e_cli d1 query "$ns" "$id" --command 'SELECT value FROM sales' |
  jq -e '.results[0].rows == [["automatic"]]' >/dev/null
e2e_cli d1 execute "$ns" "$id" --command "UPDATE sales SET value='owner-b'" >/dev/null
if [[ "$break_head" == 1 ]]; then
  e2e_cli d1 query "$ns" "$id" --command 'SELECT value FROM sales' |
    jq -e '.results[0].rows == [["owner-b"]]' >/dev/null
  e2e_pitr_restore_head "$scope" d1
fi
new_owner=$(owner)
jq -en --argjson a "$first_owner" --argjson b "$new_owner" '$b.epoch > $a.epoch and $b.node != $a.node' >/dev/null
echo "D1 owner epoch: $(jq -r .epoch <<<"$first_owner") -> $(jq -r .epoch <<<"$new_owner")"
third=$(admin POST "bookmark?scope=$scope")
echo "after takeover: $(jq -c '{txid,time}' <<<"$third")"
jq -en --argjson a "$automatic" --argjson b "$third" '$a.txid < $b.txid' >/dev/null
restore_check() {
  local point=$1 expected=$2 result target bookmark at payload
  bookmark=$(jq -er .bookmark <<<"$point")
  at=$(jq -er .time <<<"$point")
  result=$(admin GET "resolve?scope=$scope&at=$at")
  e2e_need "$(jq -er .bookmark <<<"$result")" "$bookmark" 'timestamp resolved to the wrong bookmark'
  payload=$(jq -cn --arg b "$bookmark" --arg name "restored-$expected" '{bookmark:$b,target_name:$name}')
  result=$(admin POST "restore?scope=$scope" -H 'Content-Type: application/json' --data "$payload")
  target=$(jq -er .id <<<"$result")
  [[ "$target" != "$id" ]]
  e2e_cli d1 query "$ns" "$target" --command 'SELECT value FROM sales' |
    jq -e --arg value "$expected" '.results[0].rows == [[$value]]' >/dev/null
  echo "restored TXID $(jq -r .txid <<<"$point"): value=$expected"
}
restore_check "$first" original
restore_check "$second" changed
restore_check "$automatic" automatic
restore_check "$third" owner-b
e2e_cli d1 query "$ns" "$id" --command 'SELECT value FROM sales' | jq -e '.results[0].rows == [["owner-b"]]' >/dev/null
echo 'PASS real cell-agent D1 manual bookmarks, automatic archive, owner takeover and historical clones'
