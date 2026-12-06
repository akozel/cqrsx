#!/usr/bin/env bash
# The path of a reader: the databases with the history of release 1, the check of the journal, the server of release 2,
# the views of release 1 that it reads, the first events of release 2 that move them to cents.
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

# A query on a view that answers its last document when it fails: `jq -e` prints the document, curl keeps it for the
# message of `wait_for`.
LAST_ANSWER="$LOG_DIR/last-answer.json"
check_view() {
  curl -sf "$1" >"$LAST_ANSWER" && jq -e "$2" "$LAST_ANSWER"
}
hall() { check_view "$BASE/api/concerts/metallica" "$1"; }
wallet() { check_view "$BASE/api/fans/dino/wallet" "$1"; }

# A command that must be accepted: the status of the answer is checked.
post_command() {
  local concert=$1 body=$2 code
  code="$(curl -s -o "$LOG_DIR/post-answer.json" -w '%{http_code}' -X POST "$BASE/api/concerts/$concert/commands" \
    -H 'Content-Type: application/json' -d "$body")"
  if [ "$code" != 201 ]; then
    echo "smoke: the command $body answered $code, not 201: $(cat "$LOG_DIR/post-answer.json")" >&2
    return 1
  fi
}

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

# The hall is the document of release 1: no event has touched it, the takings are still in whole euros.
if ! hall '.view.sold == 2 and .view.revenue == 240 and (.view | has("revenue_cents") | not)' >/dev/null; then
  echo "smoke: the hall of release 1 is not as it was left: $(cat "$LAST_ANSWER")" >&2
  exit 1
fi
# The server runs the task of version 1 left pending: it writes the ticket of A2, in cents, and the document of the
# wallet moves to cents.
wait_for 30 "the wallet of dino (2 active, 24000 cents spent, no field of release 1)" \
  wallet '.view.active == 2 and .view.spent_cents == 24000 and (.view | has("spent") | not)' \
  || { echo "smoke: the last answer: $(cat "$LAST_ANSWER")" >&2; exit 1; }

# A booking of release 2 touches the hall: the document moves to cents with the new seat, at 50.90.
post_command metallica '{"type": "BookSeat", "seat": "D1", "fan_id": "fox", "fan_name": "Fox"}'
wait_for 30 "the hall with three seats sold (29090 cents, no field of release 1)" \
  hall '.view.sold == 3 and .view.revenue_cents == 29090 and (.view | has("revenue") | not)' \
  || { echo "smoke: the last answer: $(cat "$LAST_ANSWER")" >&2; exit 1; }

# A cancellation of a seat booked in release 1 is refunded at the price that was paid.
post_command metallica '{"type": "CancelBooking", "seat": "A1", "fan_id": "dino"}'
wait_for 30 "the hall with two seats sold (17090 cents)" hall '.view.sold == 2 and .view.revenue_cents == 17090' \
  || { echo "smoke: the last answer: $(cat "$LAST_ANSWER")" >&2; exit 1; }

echo "smoke: ok"
