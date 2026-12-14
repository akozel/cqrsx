# The box office on one machine: the databases in containers with the history of release 1, the back-end and the UI.
# Four commands, and what each runs, in order:
#
#   make start   stops what ran before; builds the back-end; clean databases with the history of release 1; the
#                back-end; the UI
#   make reset   stops the back-end; builds it; the databases again as `start` made them; the back-end. The UI goes on
#   make stop    stops the UI and the back-end; removes the containers
#   make smoke   the path of a reader, checked (CI runs it): `make reset`, the requests of the README, `make stop`
#
# Needs GNU Make, Docker or Podman (`CONTAINER_ENGINE` names one, by default `docker` when it is installed), cargo,
# Node 22.12 or later for the UI, curl, and jq for `smoke`. The logs and the process ids are in `.run/`. Run it in
# this directory, or from anywhere as `make -C demo/ticketing-example`.
#
# The file has no other target but `help`, which `make` alone runs. A step of a command is a named block below
# (`define`), and a command lists its steps.

SHELL := bash
.DEFAULT_GOAL := help
.PHONY: help start reset stop smoke

ENGINE := $(or $(CONTAINER_ENGINE),$(shell command -v docker >/dev/null 2>&1 && echo docker || echo podman))

# The same image of PostgreSQL as cqrsx/compose.yaml.
POSTGRES_IMAGE := docker.io/library/postgres:18.6-alpine
MONGO_IMAGE := docker.io/library/mongo:8.2
POSTGRES_CONTAINER := ticketing-example-postgres
MONGO_CONTAINER := ticketing-example-mongo
# The addresses the back-end takes when no variable names others: `DEFAULTS` of back-end/src/lib.rs. Port 5433
# belongs to cqrsx/compose.yaml.
POSTGRES_PORT := 5435
MONGO_PORT := 27019
API := http://127.0.0.1:8081
# The port of front-end/vite.config.ts.
UI := http://127.0.0.1:5174
# The schemas of the journal and the outbox are the library's own SQL files.
SCHEMAS := ../../cqrsx/cqrsx-framework/sql
# The logs and the process ids of the back-end and the UI.
STATE := .run
# The program cargo builds: under the directory `CARGO_TARGET_DIR` names, under back-end/target otherwise.
BACK_END := $(or $(CARGO_TARGET_DIR),back-end/target)/debug/ticketing-example

# --- The commands. -------------------------------------------------------------------------------------------------

help:
	@echo "make start   clean databases with the history of release 1, then the back-end and the UI"
	@echo "make reset   the databases again as start made them; the back-end restarts, the UI goes on"
	@echo "make stop    the UI and the back-end stopped, the containers removed"
	@echo "make smoke   the path of a reader, checked: make reset, the requests of the README, make stop"

start:
	@$(call stop_process,front-end)
	@$(call stop_process,back-end)
	@$(build_back_end)
	@$(start_databases)
	@$(start_back_end)
	@$(start_front_end)
	@echo "box office: open $(UI); make reset gives the databases of the start again, make stop ends it all"

reset:
	@$(call stop_process,back-end)
	@$(build_back_end)
	@$(start_databases)
	@$(start_back_end)
	@$(call running,front-end) || echo "box office: the UI is not running: make start runs both"

stop:
	@$(call stop_process,front-end)
	@$(call stop_process,back-end)
	@$(remove_databases)
	@echo "box office: the containers are removed"

# `make reset`, then the path of a reader in one shell, so that its end runs whatever the outcome: `make stop`, and
# after a failure the end of the back-end's log before it.
smoke:
	@if $(call running,back-end) || $(call running,front-end); then \
	  echo "box office: it is running: make stop first" >&2; exit 1; \
	fi
	@trap '$(end_of_smoke)' EXIT; \
	echo "box office: clean databases and the back-end, as make reset makes them"; \
	$(this_makefile) reset >/dev/null && \
	$(call expect_view,$(API)/api/concerts/metallica,1,$(HALL_AS_RELEASE_1_LEFT_IT)) && \
	$(call expect_view,$(API)/api/fans/dino/wallet,30,$(WALLET_OF_DINO_IN_CENTS)) && \
	$(call post_command,$(BOOK_D1_FOR_FOX)) && \
	$(call expect_view,$(API)/api/concerts/metallica,30,$(HALL_WITH_THREE_SEATS_IN_CENTS)) && \
	$(call post_command,$(CANCEL_E1_OF_DINO)) && \
	$(call expect_view,$(API)/api/concerts/metallica,30,$(HALL_AFTER_THE_REFUND)) && \
	echo "box office: smoke: ok"

# --- The path of a reader: the history of release 1, the views of release 1 that the back-end reads, the first -----
# --- events of release 2 that move them to cents. What a view must show is a jq filter over its document. ---------

# The hall is the document of release 1: no event has touched it, the takings are still in whole euros.
HALL_AS_RELEASE_1_LEFT_IT := .view.sold == 2 and .view.revenue == 100 and (.view | has("revenue_cents") | not)
# The back-end runs the task of version 1 left pending: it writes the ticket of E2, in cents, and the document of
# the wallet moves to cents.
WALLET_OF_DINO_IN_CENTS := .view.active == 2 and .view.spent_cents == 10000 and (.view | has("spent") | not)
# A booking of release 2 touches the hall: the document moves to cents with the new seat, at 50.90. The seats
# release 1 sold at 50 euros stay at 5000 cents each.
BOOK_D1_FOR_FOX := {"type": "BookSeat", "seat": "D1", "fan_id": "fox", "fan_name": "Fox"}
HALL_WITH_THREE_SEATS_IN_CENTS := .view.sold == 3 and .view.revenue_cents == 15090 \
  and .view.seats.E1.price_cents == 5000 and (.view | has("revenue") | not)
# A cancellation of a seat booked in release 1 is refunded at the price that was paid, 5000 cents, though its row
# costs 5090 today: the hall keeps 5000 + 5090.
CANCEL_E1_OF_DINO := {"type": "CancelBooking", "seat": "E1", "fan_id": "dino"}
HALL_AFTER_THE_REFUND := .view.sold == 2 and .view.revenue_cents == 10090

# Waits up to $(2) seconds until the document at $(1) satisfies the jq filter $(3); says what it saw last when it
# does not.
define expect_view
( for _ in $$(seq $(2)); do \
    if curl -sf $(1) >$(STATE)/last-answer.json && jq -e '$(3)' $(STATE)/last-answer.json >/dev/null; then \
      exit 0; \
    fi; \
    sleep 1; \
  done; \
  echo 'box office: smoke: gave up after $(2) s: $(1) does not show $(3)' >&2; \
  echo "box office: smoke: the last answer: $$(cat $(STATE)/last-answer.json)" >&2; \
  exit 1 )
endef

# A command to the concert metallica that must be accepted: $(1) is its JSON.
define post_command
( code="$$(curl -s -o $(STATE)/post-answer.json -w '%{http_code}' -X POST $(API)/api/concerts/metallica/commands \
    -H 'Content-Type: application/json' -d '$(1)')"; \
  if [ "$$code" != 201 ]; then \
    echo 'box office: smoke: the command $(1) is not accepted' >&2; \
    echo "box office: smoke: the answer $$code, not 201: $$(cat $(STATE)/post-answer.json)" >&2; \
    exit 1; \
  fi )
endef

# The end of `smoke`, whatever its outcome.
define end_of_smoke
status=$$?; \
if [ $$status -ne 0 ] && [ -f $(STATE)/back-end.log ]; then \
  echo "box office: smoke: the last lines of $(STATE)/back-end.log:" >&2; \
  tail -n 50 $(STATE)/back-end.log >&2; \
fi; \
$(this_makefile) stop >/dev/null; \
exit $$status
endef

# `make reset` and `make stop` inside `smoke`. Through a variable, so that `make -n smoke` prints the path and does
# not walk it: make runs a line that names `$(MAKE)` itself even then.
this_makefile := $(MAKE) --no-print-directory

# --- The databases: two containers without volumes, so every start begins with clean databases. -------------------

define remove_databases
$(ENGINE) rm -f $(POSTGRES_CONTAINER) $(MONGO_CONTAINER) >/dev/null 2>&1 || true
endef

# Clean databases with the history of release 1. The data live in the memory of the containers (tmpfs); the scripts of
# db/ are copied in before the first start, and the entrypoints of the images run them once, on the empty database.
define start_databases
$(remove_databases)
echo "box office: the databases with the history of release 1 ($(ENGINE))"
$(ENGINE) create --name $(POSTGRES_CONTAINER) \
  -e POSTGRES_USER=cqrsx -e POSTGRES_PASSWORD=cqrsx -e POSTGRES_DB=ticketing \
  -p 127.0.0.1:$(POSTGRES_PORT):5432 --tmpfs /var/lib/postgresql $(POSTGRES_IMAGE) >/dev/null
$(ENGINE) cp $(SCHEMAS) $(POSTGRES_CONTAINER):/schemas
$(ENGINE) cp db/postgres/. $(POSTGRES_CONTAINER):/docker-entrypoint-initdb.d/
$(ENGINE) create --name $(MONGO_CONTAINER) \
  -p 127.0.0.1:$(MONGO_PORT):27017 --tmpfs /data/db --tmpfs /data/configdb $(MONGO_IMAGE) >/dev/null
$(ENGINE) cp db/mongo/. $(MONGO_CONTAINER):/docker-entrypoint-initdb.d/
$(ENGINE) start $(POSTGRES_CONTAINER) $(MONGO_CONTAINER) >/dev/null
$(call wait_for,90,PostgreSQL,$(POSTGRES_READY))
$(call wait_for,90,MongoDB,$(MONGO_READY))
endef

# Over TCP: the temporary server of the init scripts listens on the socket only, so an answer means the history is
# loaded. The same for MongoDB on the address of the container: its temporary server listens on localhost only.
POSTGRES_READY = $(ENGINE) exec $(POSTGRES_CONTAINER) pg_isready -h 127.0.0.1 -U cqrsx -d ticketing
MONGO_READY = $(ENGINE) exec $(MONGO_CONTAINER) \
  sh -c 'mongosh --quiet --host "$$(hostname -i)" --eval "db.adminCommand(\"ping\").ok"'

# Waits up to $(1) seconds until the command $(3) succeeds; $(2) names what is awaited.
define wait_for
for _ in $$(seq $(1)); do \
  if $(3) >/dev/null 2>&1; then exit 0; fi; \
  sleep 1; \
done; \
echo "box office: gave up after $(1) s waiting for $(2)" >&2; \
exit 1
endef

# --- The two applications: background processes, their ids in .run/<name>.pid, their output in .run/<name>.log. ----

define build_back_end
echo "box office: building the back-end"
cargo build --locked --quiet --manifest-path back-end/Cargo.toml
endef

define start_back_end
$(call start_process,back-end,.,$(BACK_END),$(API)/api/concerts)
echo "box office: the back-end answers at $(API)/api"
endef

# The packages of the UI are installed when they are missing or older than the lock file.
define start_front_end
command -v npm >/dev/null 2>&1 || { \
  echo "box office: the UI needs Node 22.12 or later (npm is not installed)" >&2; exit 1; \
}
if [ ! -f front-end/node_modules/.package-lock.json ] || \
  [ front-end/package-lock.json -nt front-end/node_modules/.package-lock.json ]; then \
  echo "box office: installing the packages of the UI"; \
  (cd front-end && npm ci --no-audit --no-fund --loglevel=error); \
fi
$(call start_process,front-end,front-end,node_modules/.bin/vite --host 127.0.0.1,$(UI))
echo "box office: the UI answers at $(UI)"
endef

# Whether the process $(1) runs: a test of the shell.
running = { [ -f $(STATE)/$(1).pid ] && kill -0 "$$(cat $(STATE)/$(1).pid)" 2>/dev/null; }

# Starts the command $(3) in the directory $(2) as the background process $(1), then waits up to 60 seconds until
# $(4) answers. A process that ends before shows the end of its log.
define start_process
mkdir -p $(STATE)
(cd $(2) && exec nohup $(3)) >$(STATE)/$(1).log 2>&1 & echo $$! >$(STATE)/$(1).pid
for _ in $$(seq 60); do \
  if curl -sf -o /dev/null $(4); then exit 0; fi; \
  if ! $(call running,$(1)); then \
    echo "box office: the $(1) ended; the last lines of $(STATE)/$(1).log:" >&2; \
    tail -n 30 $(STATE)/$(1).log >&2; \
    exit 1; \
  fi; \
  sleep 1; \
done; \
echo "box office: the $(1) does not answer at $(4) after 60 s; see $(STATE)/$(1).log" >&2; \
exit 1
endef

# Stops the process $(1): asks it to end, waits up to 10 seconds, then kills it.
define stop_process
if $(call running,$(1)); then \
  pid="$$(cat $(STATE)/$(1).pid)"; \
  kill "$$pid" 2>/dev/null || true; \
  for _ in $$(seq 20); do kill -0 "$$pid" 2>/dev/null || break; sleep 0.5; done; \
  kill -9 "$$pid" 2>/dev/null || true; \
  echo "box office: the $(1) stopped"; \
fi; \
rm -f $(STATE)/$(1).pid
endef
