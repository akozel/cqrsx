#!/usr/bin/env bash
# The path of a reader: the databases with the history of release 1, the check of the journal, the server, the views.
# Run from anywhere; `COMPOSE` names the compose command (default `podman compose`, CI uses `docker compose`).
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
COMPOSE="${COMPOSE:-podman compose}"
BASE=http://127.0.0.1:8081
LOG_DIR="$(mktemp -d)"
SERVER_LOG="$LOG_DIR/server.log"
SERVER_PID=

cleanup() {
  status=$?
  if [ -n "$SERVER_PID" ]; then
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  if [ "$status" -ne 0 ] && [ -f "$SERVER_LOG" ]; then
    echo "smoke: the server log, last 50 lines:" >&2
    tail -n 50 "$SERVER_LOG" >&2
  fi
  $COMPOSE down >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

# Waits up to $1 seconds until the command that follows succeeds; says what it waited for when it does not.
wait_for() {
  local seconds=$1 what=$2
  shift 2
  for _ in $(seq "$seconds"); do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "smoke: gave up after ${seconds} s waiting for $what" >&2
  return 1
}

hall_is_sold() { curl -sf "$BASE/api/concerts/metallica" | jq -e '.view.sold == 2 and .view.revenue == 240'; }
wallet_is_complete() { curl -sf "$BASE/api/fans/dino/wallet" | jq -e '.view.active == 2 and .view.spent == 240'; }

$COMPOSE down >/dev/null 2>&1 || true
$COMPOSE up -d --wait

cargo build --locked
BINARY=target/debug/ticketing-example

report="$("$BINARY" check-journal)"
echo "$report"
for line in "Concert: 11 events" "Fan: 9 events"; do
  if ! grep -qxF "$line" <<<"$report"; then
    echo "smoke: the report lacks \"$line\"" >&2
    exit 1
  fi
done
if [ "$(grep -cxF '  unreadable: 0' <<<"$report")" -ne 2 ]; then
  echo "smoke: an aggregate type has unreadable events" >&2
  exit 1
fi

"$BINARY" >"$SERVER_LOG" 2>&1 &
SERVER_PID=$!

wait_for 60 "the server to answer" curl -sf "$BASE/api/concerts/metallica"
wait_for 30 "the concert hall of release 1 (2 sold, revenue 240)" hall_is_sold
# The server of release 1 runs the task left pending, which writes the ticket of A2 into the wallet.
wait_for 30 "the wallet of dino (2 active, spent 240)" wallet_is_complete

echo "smoke: ok"
