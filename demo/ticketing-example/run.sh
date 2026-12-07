#!/usr/bin/env bash
# The box office on one machine: the databases in containers with the history of release 1, the back-end and the UI.
#
#   ./run.sh start   clean databases with the history of release 1, then the back-end and the UI; what ran before is
#                    stopped first
#   ./run.sh reset   the databases again as `start` made them, and the back-end restarted on them; the UI goes on
#   ./run.sh stop    the UI and the back-end stopped, the containers removed
#   ./run.sh smoke   the path of a reader, checked (CI runs it): the databases, `check-journal`, the back-end, the
#                    requests of the README; then everything is stopped
#
# Needs Docker or Podman (`CONTAINER_ENGINE` names one, by default `docker` when it is installed), cargo, Node 22.12 or
# later for the UI, curl, and jq for `smoke`. The logs and the process ids are in `.run/`. Run from anywhere.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$ROOT/.run"
ENGINE="${CONTAINER_ENGINE:-$(command -v docker >/dev/null 2>&1 && echo docker || echo podman)}"

POSTGRES_IMAGE=docker.io/library/postgres:18.6-alpine # the same image as cqrsx/compose.yaml
MONGO_IMAGE=docker.io/library/mongo:8.2
POSTGRES_CONTAINER=ticketing-example-postgres
MONGO_CONTAINER=ticketing-example-mongo
# The addresses the back-end takes when no variable names others: `DEFAULTS` of back-end/src/lib.rs.
POSTGRES_PORT=5435 # 5433 belongs to cqrsx/compose.yaml
MONGO_PORT=27019
API=http://127.0.0.1:8081
# The port of front-end/vite.config.ts.
UI=http://127.0.0.1:5174
# The schemas of the journal and the outbox are the library's own SQL files.
SCHEMAS="$ROOT/../../cqrsx/cqrsx-framework/sql"

say() { echo "run.sh: $*"; }
fail() {
  echo "run.sh: $*" >&2
  exit 1
}

# Waits up to $1 seconds until the command after the description $2 succeeds.
wait_for() {
  local seconds=$1 what=$2
  shift 2
  for _ in $(seq "$seconds"); do
    if "$@" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  fail "gave up after $seconds s waiting for $what"
}

# --- The databases: two containers without volumes, so every start begins with clean databases. -------------------

databases_remove() {
  "$ENGINE" rm -f "$POSTGRES_CONTAINER" "$MONGO_CONTAINER" >/dev/null 2>&1 || true
}

# Clean databases with the history of release 1. The data live in the memory of the containers (tmpfs); the scripts of
# db/ are copied in before the first start, and the entrypoints of the images run them once, on the empty database.
databases_create() {
  databases_remove
  say "the databases with the history of release 1 ($ENGINE)"
  "$ENGINE" create --name "$POSTGRES_CONTAINER" \
    -e POSTGRES_USER=cqrsx -e POSTGRES_PASSWORD=cqrsx -e POSTGRES_DB=ticketing \
    -p "127.0.0.1:$POSTGRES_PORT:5432" --tmpfs /var/lib/postgresql "$POSTGRES_IMAGE" >/dev/null
  "$ENGINE" cp "$SCHEMAS" "$POSTGRES_CONTAINER:/schemas"
  "$ENGINE" cp "$ROOT/db/postgres/." "$POSTGRES_CONTAINER:/docker-entrypoint-initdb.d/"
  "$ENGINE" create --name "$MONGO_CONTAINER" \
    -p "127.0.0.1:$MONGO_PORT:27017" --tmpfs /data/db --tmpfs /data/configdb "$MONGO_IMAGE" >/dev/null
  "$ENGINE" cp "$ROOT/db/mongo/." "$MONGO_CONTAINER:/docker-entrypoint-initdb.d/"
  "$ENGINE" start "$POSTGRES_CONTAINER" "$MONGO_CONTAINER" >/dev/null
  # Over TCP: the temporary server of the init scripts listens on the socket only, so an answer means the history is
  # loaded. The same for MongoDB on the address of the container: its temporary server listens on localhost only.
  wait_for 90 "PostgreSQL" "$ENGINE" exec "$POSTGRES_CONTAINER" pg_isready -h 127.0.0.1 -U cqrsx -d ticketing
  wait_for 90 "MongoDB" "$ENGINE" exec "$MONGO_CONTAINER" \
    sh -c 'mongosh --quiet --host "$(hostname -i)" --eval "db.adminCommand(\"ping\").ok"'
}

# --- The two applications: background processes, their ids in .run/<name>.pid, their output in .run/<name>.log. ----

# Starts the command after the name $1 and the directory $2 in the background.
process_start() {
  local name=$1 directory=$2
  shift 2
  mkdir -p "$STATE"
  (cd "$directory" && exec nohup "$@") >"$STATE/$name.log" 2>&1 &
  echo $! >"$STATE/$name.pid"
}

process_running() {
  [ -f "$STATE/$1.pid" ] && kill -0 "$(cat "$STATE/$1.pid")" 2>/dev/null
}

process_stop() {
  local name=$1 pid
  if process_running "$name"; then
    pid="$(cat "$STATE/$name.pid")"
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 20); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.5
    done
    kill -9 "$pid" 2>/dev/null || true
    say "the $name stopped"
  fi
  rm -f "$STATE/$name.pid"
}

# Waits up to $3 seconds until $2 answers; a process that ends before shows the end of its log.
process_wait() {
  local name=$1 url=$2 seconds=$3
  for _ in $(seq "$seconds"); do
    if curl -sf -o /dev/null "$url"; then
      return 0
    fi
    if ! process_running "$name"; then
      echo "run.sh: the $name ended; the last lines of $STATE/$name.log:" >&2
      tail -n 30 "$STATE/$name.log" >&2
      exit 1
    fi
    sleep 1
  done
  fail "the $name does not answer at $url after $seconds s; see $STATE/$name.log"
}

backend_build() {
  say "building the back-end"
  cargo build --locked --quiet --manifest-path "$ROOT/back-end/Cargo.toml"
}

backend_start() {
  process_start back-end "$ROOT/back-end" "$ROOT/back-end/target/debug/ticketing-example"
  process_wait back-end "$API/api/concerts" 60
  say "the back-end answers at $API/api"
}

frontend_start() {
  command -v npm >/dev/null 2>&1 || fail "the UI needs Node 22.12 or later (npm is not installed)"
  local front="$ROOT/front-end"
  if [ ! -f "$front/node_modules/.package-lock.json" ] || [ "$front/package-lock.json" -nt "$front/node_modules/.package-lock.json" ]; then
    say "installing the packages of the UI"
    (cd "$front" && npm ci --no-audit --no-fund --loglevel=error)
  fi
  process_start front-end "$front" "$front/node_modules/.bin/vite" --host 127.0.0.1
  process_wait front-end "$UI" 60
  say "the UI answers at $UI"
}

# --- The commands. -------------------------------------------------------------------------------------------------

stop() {
  process_stop front-end
  process_stop back-end
  databases_remove
  say "the containers are removed"
}

start() {
  stop >/dev/null
  backend_build
  databases_create
  backend_start
  frontend_start
  say "open $UI; ./run.sh reset gives the databases of the start again, ./run.sh stop ends it all"
}

reset() {
  process_stop back-end
  backend_build
  databases_create
  backend_start
  if ! process_running front-end; then
    say "the UI is not running: ./run.sh start runs both"
  fi
}

# The path of a reader: the history of release 1, the check of the journal, the views of release 1 that the back-end
# reads, the first events of release 2 that move them to cents.
smoke() {
  if process_running back-end || process_running front-end; then
    fail "the box office is running: ./run.sh stop first"
  fi
  trap smoke_cleanup EXIT
  backend_build
  databases_create

  local report
  report="$("$ROOT/back-end/target/debug/ticketing-example" check-journal)"
  echo "$report"
  for line in "Concert: 11 events" "Fan: 9 events"; do
    grep -qxF "$line" <<<"$report" || fail "smoke: the report lacks \"$line\""
  done
  [ "$(grep -cxF '  unreadable: 0' <<<"$report")" -eq 2 ] || fail "smoke: an aggregate type has unreadable events"

  backend_start
  # The hall is the document of release 1: no event has touched it, the takings are still in whole euros.
  expect_view "$API/api/concerts/metallica" 1 "the hall of release 1 as it was left" \
    '.view.sold == 2 and .view.revenue == 240 and (.view | has("revenue_cents") | not)'
  # The back-end runs the task of version 1 left pending: it writes the ticket of A2, in cents, and the document of
  # the wallet moves to cents.
  expect_view "$API/api/fans/dino/wallet" 30 "the wallet of dino (2 active, 24000 cents spent, no field of release 1)" \
    '.view.active == 2 and .view.spent_cents == 24000 and (.view | has("spent") | not)'
  # A booking of release 2 touches the hall: the document moves to cents with the new seat, at 50.90.
  post_command '{"type": "BookSeat", "seat": "D1", "fan_id": "fox", "fan_name": "Fox"}'
  expect_view "$API/api/concerts/metallica" 30 "the hall with three seats sold (29090 cents, no field of release 1)" \
    '.view.sold == 3 and .view.revenue_cents == 29090 and (.view | has("revenue") | not)'
  # A cancellation of a seat booked in release 1 is refunded at the price that was paid.
  post_command '{"type": "CancelBooking", "seat": "A1", "fan_id": "dino"}'
  expect_view "$API/api/concerts/metallica" 30 "the hall with two seats sold (17090 cents)" \
    '.view.sold == 2 and .view.revenue_cents == 17090'
  say "smoke: ok"
}

smoke_cleanup() {
  local status=$?
  if [ "$status" -ne 0 ] && [ -f "$STATE/back-end.log" ]; then
    echo "run.sh: smoke: the last lines of the back-end's log:" >&2
    tail -n 50 "$STATE/back-end.log" >&2
  fi
  stop >/dev/null
  exit "$status"
}

# Waits up to $2 seconds until the document at $1 satisfies the jq filter $4; says what it saw last when it does not.
expect_view() {
  local url=$1 seconds=$2 what=$3 filter=$4 answer="$STATE/last-answer.json"
  for _ in $(seq "$seconds"); do
    if curl -sf "$url" >"$answer" && jq -e "$filter" "$answer" >/dev/null; then
      return 0
    fi
    sleep 1
  done
  fail "smoke: gave up after $seconds s waiting for $what; the last answer: $(cat "$answer")"
}

# A command to the concert metallica that must be accepted.
post_command() {
  local answer="$STATE/post-answer.json" code
  code="$(curl -s -o "$answer" -w '%{http_code}' -X POST "$API/api/concerts/metallica/commands" \
    -H 'Content-Type: application/json' -d "$1")"
  [ "$code" = 201 ] || fail "smoke: the command $1 answered $code, not 201: $(cat "$answer")"
}

case "${1:-}" in
  start | reset | stop | smoke) "$1" ;;
  *)
    echo "usage: $0 start | reset | stop | smoke" >&2
    exit 2
    ;;
esac
