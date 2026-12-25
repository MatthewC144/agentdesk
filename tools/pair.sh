#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
dest="${1:?Supply an unused results directory}"
mkdir "$dest"
export AD_PORT="${AD_PORT:-18732}" AD_ALT_PORT="${AD_ALT_PORT:-18733}" AD_DB_PORT="${AD_DB_PORT:-55479}"
export COMPOSE_PROJECT_NAME="adpair$$"
export AD_WRITE_GUARD=true
./agentdesk db
export AD_PASSWORD="$(cat .agentdesk/db.key)"
export AD_JDBC="jdbc:postgresql://127.0.0.1:$AD_DB_PORT/agentdesk"
pids=()
finish() {
  for p in "${pids[@]}"; do kill -TERM "$p" 2>/dev/null || true; wait "$p" || true; done
  ./agentdesk stop
}
trap finish EXIT
start() {
  local port=$1 mode=$2
  if curl -s "http://127.0.0.1:$port/health" >/dev/null; then echo "Port in use $port"; exit 1; fi
  AD_PORT="$port" AD_INCREMENTAL="$mode" java -jar target/agentdesk-0.5.1.jar > "$dest/jvm-$port.log" 2>&1 &
  local pid=$!
  pids+=("$pid")
  for i in {1..60}; do
    kill -0 "$pid"
    if curl -sf "http://127.0.0.1:$port/health" >/dev/null; then return; fi
    sleep .5
  done
  exit 1
}
start "$AD_PORT" false
start "$AD_ALT_PORT" true
for mode in full incremental; do
  port="$AD_PORT"
  if [[ $mode == incremental ]]; then port="$AD_ALT_PORT"; fi
  AD_PORT="$port" ./agentdesk check > "$dest/check-$mode.txt"
  AD_PORT="$port" python3 tools/sdk_check.py > "$dest/sdk-$mode.txt"
done
AD_PORT="$AD_ALT_PORT" python3 tools/delivery_check.py | tee "$dest/delivery.txt"
AD_PORT="$AD_ALT_PORT" python3 tools/sdk_import.py examples/retry.jsonl --plan examples/retry-plan.json --run verify_cli > "$dest/import.json"
AD_PORT="$AD_ALT_PORT" ./agentdesk verify verify_cli > "$dest/verify.json"
python3 tools/compare.py differential | tee "$dest/diff.txt"
if [[ ${AD_QUICK:-0} == 1 ]]; then exit; fi
uptime > "$dest/load.txt"
python3 tools/compare.py scale > "$dest/scale.jsonl"
for port in "$AD_PORT" "$AD_ALT_PORT"; do
  AD_PORT="$port" python3 tools/profile.py > "$dest/counters-$port.jsonl"
done
export AD_PORT="$AD_ALT_PORT"
python3 tools/load.py hot > "$dest/hot.jsonl"
python3 tools/load.py stream > "$dest/stream.jsonl"
python3 tools/load.py soak --pid "${pids[1]}" > "$dest/soak.jsonl"
uptime >> "$dest/load.txt"
