#!/usr/bin/env bash
# Smoke test for examples/sandbox-minimal after deployment with CellHive.
# Run this only against a sandbox development environment.
set -euo pipefail

if [[ $# -lt 2 || $# -gt 3 ]]; then
  echo "usage: $0 WORKER_URL HOST_HEADER [ISOLATED_COMPOSE_PROJECT]" >&2
  exit 2
fi

sandbox_name="smoke-$(openssl rand -hex 8)"
base="${1%/}/sandboxes/$sandbox_name"
host="$2"
project="${3:-}"
scratch="$(mktemp -d)"

request() {
  curl -fsS --max-time 60 -H "Host: $host" "$@"
}
cleanup() {
  request -X DELETE "$base" >/dev/null 2>&1 || true
  rm -f "$scratch/input" "$scratch/read"
  rmdir "$scratch"
}
trap cleanup EXIT

request -H 'Content-Type: application/json' -d '{"argv":["sh","-c","printf output; printf error >&2; exit 19"]}' "$base/exec" |
  jq -e '.exitCode == 19 and .stdout == "output" and .stderr == "error"' >/dev/null
printf '\x00\xff\x80\n\x01' > "$scratch/input"
request -H 'Content-Type: application/octet-stream' -T "$scratch/input" "$base/files/check.bin"
request -o "$scratch/read" "$base/files/check.bin"
cmp "$scratch/input" "$scratch/read"

if [[ -n "$project" ]]; then
  mapfile -t runtimes < <(docker ps -q     --filter "label=com.docker.compose.project=$project"     --filter "label=com.docker.compose.service=do-runtime")
  if [[ "${#runtimes[@]}" -ne 1 ]]; then
    echo "expected one DO runtime in Compose project $project" >&2
    exit 1
  fi
  runtime="${runtimes[0]}"
  docker restart -t 3 "$runtime" >/dev/null
  for _ in {1..30}; do
    if docker exec "$runtime" curl -fsS http://127.0.0.1:8788/ready >/dev/null 2>&1; then break; fi
    sleep 1
  done
  request -o "$scratch/read" "$base/files/check.bin"
  cmp "$scratch/input" "$scratch/read"
fi

status="$(request -X DELETE -w '%{http_code}' "$base")"
[[ "$status" == 204 ]]
trap - EXIT
rm -f "$scratch/input" "$scratch/read"
rmdir "$scratch"
echo "Sandbox minimal passed"
