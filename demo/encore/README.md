# Encore 🎸 — a box-office demo for `cqrsx`

Encore is an online box office for a concert hall. You pick a persona (🦊 Fox, 🐼 Panda, 🦄 Unicorn,
🤖 Arbitrage Bot), click seats on a neon seat map, and watch every click travel through the architecture:

```
click → command → Concert aggregate rules → event + outbox task   (one PostgreSQL transaction)
      → a projection processor follows the journal → "seat map" in MongoDB → screen
      → worker sends a command to the Fan aggregate → event + outbox task (second transaction)
      → its processor follows the journal → "fan wallet" → screen
      → worker "sends the e-ticket" through a moody mail server (20 % failures → retry)
```

Five "aha" moments, one per topic: the **event store** (⏳ time machine), **commands and invariants**
(🧪 rule breakers, Δ events = 0), the **transactional outbox** (🎲 retries, exactly one e-mail),
**read models** (two event streams → two MongoDB documents) and the **rebuild** (🧨 wipe, ⏪ Encore!).
*Encore* ("once more!") is the pun: a rebuild plays the whole history again — while the box office
stays open.

## Documents

| Document | What it holds |
|---|---|
| this README | what the demo is, how to run it, the demo script, configuration, troubleshooting, tests |
| [`DESIGN.md`](DESIGN.md) | the design: domain, rules and tasks, read models and Encore!, the HTTP API and the activity feed, the sidecar, the UI, the decisions (D-xx) the code refers to, the words of the UI |
| [`load/README.md`](load/README.md) | the k6 load stand, its tests and chaos scenes, how to read the numbers |
| [`.env.example`](.env.example) | every variable with its default |
| [`../README.md`](../README.md) | the demo projects and what they share (the rules of an application, CI) |
| [`../../README.md`](../../README.md), [`../../doc/`](../../doc/) | the `cqrsx` library: overview, architecture and naming ([`components.md`](../../doc/components.md)), an application step by step ([`typical_scenario.md`](../../doc/typical_scenario.md)), guarantees ([`guarantees.md`](../../doc/guarantees.md)), the command, read and task paths explained ([`command-path.html`](../../doc/command-path.html), [`read-path.html`](../../doc/read-path.html), [`task-path.html`](../../doc/task-path.html)) |

## Layout

| Directory | What |
|---|---|
| `back-end/` | Rust, axum + `cqrsx`, one module per part of the box office, each a directory with its clean-architecture layers inside and its root file next to it: `concert/` (the `Concert` aggregate: `domain` with one file per command and per event, `application` with the use cases, the reactions to its facts, the tasks of a fan's ledger built from them, the concert halls and the time machine, `presentation/http` with one file (or, for an endpoint with a request to convert, a directory) per endpoint under the kind of framework entry it uses, see [DESIGN.md](DESIGN.md#21-routes)), `fan/` (the `Fan` ledger: its four tasks, each a contract with its handler, their policies, its reactions, the fan wallets), `operations/` (no aggregate: health, settings, the activity log, Encore!, status, verify) and `shared/` (ids and venue, the ports, the ticket limit the UI shows, the HTTP error shape, the HTTP client of the mail service); `tests/architecture.rs` checks who sees whom. The root file of each module registers what it plugs into the cqrsx framework (its aggregate and rules, its read models, its tasks with their policies, its dependencies, its HTTP routes, its variables under `ENCORE_*`); `main.rs` lists the modules for the framework with the demo's defaults (`DEMO_DEFAULTS` in `lib.rs`), and the framework does the rest: settings, connections, executors, processors, task runtime, HTTP server, start and stop |
| `sidecar/` | Rust, axum, no `cqrsx` dependency: read-only X-ray of PostgreSQL (`events`, `snapshots`, `transactional_outbox`) and MongoDB, SSE stream — plus everything DEMO ONLY: seed, 🧨 wipe, ⟲ reset, the fan's mailbox (`GET /inspect/mail/{fan_id}`) and the moody external mail service the back-end calls (`POST /mail`) |
| `front-end/` | Vue 3.5 + Vite 8 + Tailwind 4 + Pinia + vue-i18n (RU/EN) |
| `compose.yaml` | PostgreSQL 18 (schemas from `../../cqrsx/cqrsx-framework/sql`) and MongoDB; profile `app` builds the three images |
| `infra/` | read-only PostgreSQL role for the sidecar, nginx config for the `app` profile |
| `scripts/` | `dev.sh` (everything in one terminal), `wait-db.sh`, `compare-projections.sh` |
| `load/` | k6 load tests on an isolated stand (own compose project, no ports, mail stub instead of the sidecar): hot aggregate, new aggregates, spread bookings, outbox drain; chaos scenes (`chaos.sh`, `chaos/`); PostgreSQL measurements (`perf/`) — see `load/README.md` |

### How to read the code

Start at [`back-end/src/main.rs`](back-end/src/main.rs), then follow the module roots
[`concert.rs`](back-end/src/concert.rs) and [`fan.rs`](back-end/src/fan.rs). Domain commands decide events;
application reactions plan tasks; handlers in `fan/application/` continue the chain. The
[typical scenario](../../doc/typical_scenario.md) traces cancellation to refund.

| Layer | Responsibility |
|---|---|
| `domain` | Aggregate state, commands, decisions, events and business rules. |
| `application` | Reactions, task handlers, views and use cases for the module. |
| `presentation` | HTTP routes, by transport and kind of framework entry, and translation between API and application contracts. |
| `infrastructure` | Implementations of ports, such as the HTTP mail client. |

## Requirements

- Rust `1.98.1` through `rustup` (`../../rust-toolchain.toml` applies here too).
- Podman 5 with a compose provider (`podman-compose` or `docker-compose`; set `PODMAN_COMPOSE_PROVIDER`
  if `podman compose version` cannot find one), or Docker (`make up COMPOSE="docker compose"`).
  Rootless Podman publishes ports through `pasta`, which needs `/dev/net/tun`: if a container fails to
  start with `Failed to open() /dev/net/tun`, run `sudo modprobe tun` (or reboot after a kernel upgrade).
- Node.js 24 (`front-end/.nvmrc`), npm.
- Free ports: 5434 (PostgreSQL), 27018 (MongoDB), 8080 (back-end), 8090 (sidecar), 5173 (Vite).

## Run it as a box (profile `app`)

Everything from images: PostgreSQL, MongoDB, back-end, sidecar and the UI behind nginx. No Rust or
Node.js on the host is needed, only Podman (or Docker: prefix the commands with `COMPOSE="docker compose"`
and use `make`, or replace `podman compose` with `docker compose`).

```bash
cd demo/encore
podman compose --profile app down -v          # full reset: stop everything, erase both database volumes
podman compose --profile app up -d --build    # build the three images (≈ 5 min the first time) and start
podman compose --profile app ps               # all five containers Up, postgres and mongo (healthy)
```

`down -v` wipes the event journal, the snapshots, the outbox, both read models and the mail inbox: the next
start initialises the schemas from `../../cqrsx/cqrsx-framework/sql` again and the sidecar announces the three default
concerts anew through the back-end's public API (exactly three `ConcertAnnounced` rows in `events`).
Without a code change `--build` can be dropped.

| What | Where |
|---|---|
| **UI** | <http://localhost:8000> |
| Back-end API | <http://localhost:8080/api/health>, `/api/concerts`, `/api/activity` (SSE) |
| Sidecar (X-ray, demo, mail service) | <http://localhost:8090/inspect/health>, `/inspect/stats`, `/inspect/stream` (SSE), `/inspect/mail/{fan_id}`, `POST /mail` (the demo's mail service, called by the back-end) |
| PostgreSQL | `postgresql://cqrsx:cqrsx@localhost:5434/encore` (owner, read-write) |
| PostgreSQL, sidecar role | `postgresql://encore_inspector:inspector@localhost:5434/encore` (read-only) |
| MongoDB | `mongodb://localhost:27018` (no authentication), databases `encore_read` and `mail_service` |

All ports are bound to `127.0.0.1` only. Port 5173 (Vite) exists only in the development mode below; do
not run both modes at once, they share 8080 and 8090.

Connect to the databases directly:

```bash
podman compose exec postgres psql -U cqrsx -d encore          # or: psql postgresql://cqrsx:cqrsx@localhost:5434/encore
podman compose exec mongo mongosh                              # or: mongosh mongodb://localhost:27018
```

```sql
SELECT aggregate_type, aggregate_id, sequence, event_type, command_id, correlation_id, recorded_at FROM events ORDER BY aggregate_type, aggregate_id, sequence;
SELECT task_type, status, attempts, last_error FROM transactional_outbox ORDER BY created_at;
```

```js
use encore_read;  db.concert_halls.find().pretty();  db.fan_wallets.find().pretty()
use mail_service; db.inbox.find().pretty()
```

Stop and remove:

```bash
podman compose --profile app down             # stop and remove the five containers, keep the volumes (the journal survives)
podman compose --profile app down -v          # the same plus both volumes: nothing of the demo is left
podman compose --profile app down -v --rmi local   # ... and also delete the three built images
```

`--profile app` is required on `down` too: without it compose only sees `postgres` and `mongo` and leaves the
three application containers running.

## Local development (databases in containers, apps on the host)

The `frontend` container serves a static build, so every UI change there means `--build`. For day-to-day
work run only PostgreSQL and MongoDB in containers and the three apps on the host: Vite reloads the UI on
save, and a Rust change needs only a restart of its own process.

| Part | Runs as | Address | After a code change |
|---|---|---|---|
| PostgreSQL 18 | container `postgres` | `localhost:5434` | — |
| MongoDB 8 | container `mongo` | `localhost:27018` | — |
| Back-end | `cargo run -p encore-backend` | <http://localhost:8080> | restart the process |
| Sidecar | `cargo run -p encore-sidecar` | <http://localhost:8090> | restart the process |
| UI | Vite dev server | **<http://localhost:5173>** | nothing: hot reload on save |

Vite proxies `/api` to `:8080` and `/inspect` to `:8090`, so the UI on 5173 talks to the host processes.

### 1. One-time setup

```bash
cd demo/encore
cp .env.example .env                       # optional: every value has a default
(cd front-end && npm install)
```

### 2. Leave the box mode, if it is running

The `app` containers hold ports 8080, 8090 and 8000; the host processes cannot start next to them.
Stop and remove only those three containers. The databases and their volumes stay:

```bash
podman compose --profile app rm -sf backend sidecar frontend
```

### 3a. Everything in one terminal

```bash
make dev        # starts postgres + mongo, waits for them, then back-end, sidecar and Vite
```

The log lines carry a `[backend]`, `[sidecar]` or `[frontend]` prefix. Once `Open http://localhost:5173`
appears, open <http://localhost:5173>. One Ctrl+C stops the three apps, the databases keep running.
After a Rust change: Ctrl+C, then `make dev` again (cargo rebuilds only what changed).

### 3b. Or one terminal per app

More convenient when you iterate on one of them: restart just that one.

```bash
make up          # terminal 1: postgres + mongo in the background, waits until both are ready
make backend     # terminal 2: back-end on :8080   (Ctrl+C, make backend — after a change)
make sidecar     # terminal 3: sidecar on :8090
make frontend    # terminal 4: Vite on :5173, hot reload
```

On start the **sidecar** announces the three default concerts through the back-end's public API with
ordinary `AnnounceConcert` commands (it retries until the back-end is up); on a restart rule R2 rejects
them and nothing is written. The back-end itself carries no demo data and no demo switches.

### 4. Reset the data

```bash
# stop the apps first (Ctrl+C), then:
make reset       # ⚠️ podman compose down -v — erases the event journal and the read models
make up          # fresh databases (init scripts run again), then start the apps as in step 3
```

From the UI, DEMO ONLY: **⟲ Reset the demo** (Encore panel) asks the sidecar to `TRUNCATE` the journal, the
snapshots and the outbox (role `encore_demo_admin`, which may do nothing else), drop the read models and
the mail inbox, and announce the three default concerts again — the schemas and the containers stay.
Only the read models can also be dropped on their own: 🧨 wipe (the sidecar, `POST /inspect/projections/wipe`)
drops them together with their checkpoints, and the processors read the journal again from the start, so the
halls come back by themselves. ⏪ Encore! (the back-end) rebuilds every document in place without dropping
anything.

**A database of another schema needs `make reset`**: the project keeps no compatibility with old data (for
example, the journal must have its transaction position `events.tx`).

### 5. Stop

```bash
# Ctrl+C in the app terminal(s), then:
make down        # stop and remove the database containers, keep the volumes
```

### Other targets

```bash
make check       # fmt, clippy -D warnings, cargo test, vue-tsc, eslint, vitest
make full        # back to the box: podman compose --profile app up -d --build (UI on :8000)
```

Do not mix the modes: stop the host apps before `make full`, and remove the `app` containers before
`make dev` (step 2). Both modes use the same database volumes, so the data carries over.

## Architecture

```
┌──────────────────────────── front-end · Vue 3 + Vite ───────────────────────────────┐
│  APP: seat map, personas, wallet, Encore!          X-RAY: PostgreSQL rows, Mongo docs │
└───────────────┬────────────────────────────────────────────────┬──────────────────────┘
   /api/* — commands, queries, SSE /api/activity         /inspect/* — read only, SSE
┌───────────────▼──────────────────────┐           ┌─────────────▼─────────────────────┐
│ back-end · axum + cqrsx              │           │ sidecar · axum                    │
│ • write side: CommandExecutor        │           │ • does NOT depend on cqrsx        │
│ • task runtime (outbox workers)      │           │ • SELECT / find only              │
│ • projection processors              │           │ • read-only PostgreSQL role       │
│ • read API, time machine, activity   │           │ • polling 400 ms → SSE            │
│ • e-mail = POST /mail (HTTP client)  │           │ • DEMO: seed, wipe, reset         │
│ • NO demo-only code                  │           │ • DEMO: moody mail service /mail  │
└───┬────────────────────────┬─────────┘           └─────┬────────────────────┬────────┘
    │ events + snapshots     │ projections               │                    │ + inbox (mail service)
    │ + outbox (1 transaction)                           │                    │
┌───▼──────────────────┐ ┌───▼──────────────────────┐    │                    │
│ PostgreSQL 18        │ │ MongoDB                  │    │                    │
│ db `encore`          │◄┼──────────────────────────┼────┘                    │
│ events, snapshots,   │ │ encore_read.concert_halls│◄──────────────────────────┘
│ transactional_outbox │ │ encore_read.fan_wallets  │
└──────────────────────┘ │ …projection_checkpoints  │
                         │ mail_service.inbox       │
                         └──────────────────────────┘
```

Key points, each visible on screen; the details are in [`DESIGN.md`](DESIGN.md):

- **Two aggregates.** `Concert` owns the seats and the business rules R1–R8; a rejected click leaves no trace
  (`Δ events = 0`). `Fan`, a fan's ledger per concert (D-14), only receives commands from outbox tasks and guards
  against reordered deliveries (R9). See [§1.3](DESIGN.md#13-aggregates) and
  [§1.5](DESIGN.md#15-rules).
- **One command → exactly one event**, committed with its snapshot and the tasks its aggregate's reactions plan, in one
  statement ([§1.4](DESIGN.md#14-commands-events-tasks)).
- **Outbox chain.** `SeatBooked` → `encore_record_ticket` → `Fan.RecordTicket` → `TicketRecorded` →
  `encore_send_e_ticket` → 🎫 e-mail through the sidecar's moody mail service; a cancellation mirrors it with a 💸
  refund ([§1.6](DESIGN.md#16-tasks-and-handlers)).
- **Read models** follow the journal: a projection processor per read model, a document that takes only the next event
  of its aggregate, a command answered before its read models catch up ([§1.7](DESIGN.md#17-read-models)).
- **Rebuild** (⏪ Encore!) replaces every document in place from its history while the box office stays open; 🔍
  verify compares every document with the history it applied ([§1.8](DESIGN.md#18-rebuild-encore)).
- **The strip at the top of the page** draws all of this as a live diagram; click any block for its explanation
  ([§4.4](DESIGN.md#44-pipelinestrip-what-lights-up-when)).

## Demo script (≈ 7 minutes)

1. **Welcome (30 s).** Read the banner. Left: the command path with the live events and outbox under it. Right: the box office. Bottom row: the rest of the X-ray (MongoDB, mail, activity, snapshots).
   `events` already holds three `ConcertAnnounced` rows — even concerts were created by commands.
2. **Event sourcing (1 min).** As 🦊 Fox click B4. A new `SeatBooked` row appears (`sequence 2`), the
   `concert_halls` document changes. Drag the ⏳ slider: the hall is shown in the past — the state is
   computed from events 1…n and stored nowhere.
3. **Invariants (1 min).** Switch to 🐼 Panda and click B4: "seat taken", `Δ events = 0`. Run 🤖 Scalper:
   4 ✅ and 2 ❌ by rule R6. Press a couple of 🧪 buttons.
4. **Outbox (1.5 min).** Book another seat: the "1 transaction" bracket flashes — the `SeatBooked` row and
   the 🔁 task row appear together. The 🔁 task is delivered in a blink and a `TicketRecorded` event of
   the `Fan` aggregate appears together with a 🎫 task (second flash). The 🎫 task goes
   `in progress → (maybe) 🎲 retry in 2 s → delivered`; the e-mail lands in 📬; the wallet says
   "📬 delivered (attempt 2)".
5. **Projections (1 min).** 🌊 Crowd × 3–4 until SOLD OUT 🎉 (derived from `sold == capacity`). Two event
   streams (`Concert`, `Fan`) → two documents (hall and the fan's ledger for this concert, shown merged in
   the wallet); the wallet catches up one chain step later.
6. **Cancellation (30 s).** Fox cancels a ticket: `BookingCancelled` + 🔁 → `TicketCancelled` + 💸 → "Refund" e-mail.
7. **Encore! (1.5 min).** 🧨 Wipe → the hall shows "?" for a moment, click a seat that was taken (still
   rejected: rules read the journal) → the processors read the journal from the start and the halls come back
   by themselves. Then ⏪ Encore! in slow motion: seats light up one by one, you can still book a seat
   (the box office is open), 🔍 Verify says every document matches, the 📬 inbox does not change. The
   ⟲ button beside the zones rebuilds one hall only.
8. **Race (30 s).** ⚡ Race: "Fox won · Panda: seat_taken" with the optimistic-locking explanation.
9. **MongoDB outage (optional).** `podman compose pause mongo` → book a seat: it is accepted, the seat map
   does not change, the Encore panel shows the lag growing and the feed `projection.failed` →
   `podman compose unpause mongo` → the processors take their leases again and the hall catches up on its own.
   The same with two nodes (not in this compose, see `load/chaos/`): kill the owner and the other node takes
   the checkpoint after the lease.

## Configuration

Every variable has a default. `.env.example` lists them all, grouped by topic, each with a description and
its default on a commented line: copy it to `demo/encore/.env` and uncomment what you change. Both binaries read
`demo/encore/.env` through `dotenvy`; compose reads the published ports from it. The back-end's variables are
`ENCORE_*` plus the library's own `OUTBOX_*` keys (worker pool and storage timeouts, with demo defaults);
everything DEMO ONLY is the sidecar's `SIDECAR_*`. `RUST_LOG` is a single level (`info`), not a directive
list. A failed attempt waits by the policy of its task type: an e-mail 1, 2, 4, 8 s, a step of the chain 1 s;
the library's redelivery backoff (4–300 s) is the default policy's (no task type of the demo has it) and applies to the
abnormal paths (an expired lease, a handler timeout); `back-end/tests/golden/retry_pauses.txt` pins the pauses.

## Troubleshooting

- **`make up` hangs in `wait-db.sh`** — check `podman compose ps`; port 5434/27018 may be taken
  (`ENCORE_POSTGRES_PORT`, `ENCORE_MONGODB_PORT`).
- **Back-end exits at start** — it needs PostgreSQL immediately (`ENCORE_DATABASE_URL`); MongoDB may
  come later (commands are accepted; the read models catch up when it answers).
- **Mail tasks retry with `last_error = mail_unreachable`** — the sidecar, which hosts the demo's mail
  service, is not running, or `ENCORE_MAIL_SERVICE_URL` points elsewhere; they resume once it answers.
- **`cannot execute INSERT in a read-only transaction`** in the sidecar log — expected: the sidecar
  role is read-only on two levels.
- **The tabs show "?"** — the read models are empty (after 🧨 or on a fresh MongoDB): the processors are
  reading the journal from the start; the Encore panel shows each projection's state and lag. A database
  whose `events` has no `tx` column needs `make reset`.
- **`Failed to open() /dev/net/tun: No such device` on start** — rootless Podman needs the `tun` kernel
  module for port publishing: `sudo modprobe tun`; after a kernel upgrade on a rolling distribution a
  reboot is needed first.
- **<http://localhost:5173> is empty** — Vite runs only in `make dev`; the `app` profile serves the UI on
  <http://localhost:8000>.
- **Everything, including the journal, must go** — `make reset` (`podman compose down -v`) in development
  mode, `podman compose --profile app down -v` for the box.

## Tests

```bash
cd demo/encore
DOCKER_HOST=unix:///run/podman/podman.sock cargo test --workspace   # back-end and sidecar
cargo test -p encore-backend --test contracts                         # one test target
cd front-end && npm test                                              # vitest
```

`back-end/tests/write_side.rs` starts PostgreSQL in a container (`testcontainers`): `cargo test` needs a container
engine and `DOCKER_HOST` pointing at its socket (Docker's default socket works as is; with Podman, the socket of
`podman system service`, as above). Nothing else needs a database: the other tests run the framework in memory or
against databases nobody listens on.

| Back-end target | What it checks |
|---|---|
| unit tests next to the code | rules R1–R9 one by one, one event per command, the reactions and the task handlers (the table of answers of `DESIGN.md` §1.6), the folds of the read models, the wallet assembled from the fan's ledgers, the module scenarios on the framework in memory |
| `tests/architecture.rs` | the module and layer rules, read from the source text: who may name whom inside a module, across modules and of the framework; a file or directory never repeats a name its path already says (`concert/domain/aggregate.rs`, not `concert/domain/concert.rs`) |
| `tests/contracts.rs` | what the operator and the front-end rely on, against the golden files (below), plus the values of the activity entries and the task settlements on every outcome |
| `tests/http.rs` | the HTTP API on the framework in memory: validation, the error shape, the command answers (`201`, `200` for a repeated `Idempotency-Key`, `400` for a bad one), the read side |
| `tests/write_side.rs` | against a real PostgreSQL (the read models in memory): an accepted command writes one event and one task with one correlation id, a rejected one writes nothing, the event stores the command id, the correlation id and the instant, bookings racing for one concert wait for its lock; the concert halls follow the journal, are rebuilt in place, healed and restored after a wipe |

The sidecar's unit tests cover the X-ray (hash, whitelist, queries), the demo lifecycle and the moody mail
service. The front-end's vitest covers the pure functions (`seatState`, `outboxStatus`, `diff`, fan ledger ids), the
diagram's choreography, the components, the tour and the i18n parity of EN and RU.

**Golden files** (`back-end/tests/golden/`) are written by hand, not generated:
- `effective_config.txt` — the configuration without a single variable set: every variable the back-end reads with
  its default, and the derived values (pools, timeouts, the lease budget); a test also checks that `.env.example`
  documents every variable with the same default;
- `activity_feed.txt` — every kind of activity entry and the keys of its JSON;
- `retry_pauses.txt` — the pause after attempt `n` of an e-mail, of a step of the chain and of the default policy
  (the queue's redelivery backoff).

A change of the configuration, of the activity feed or of a retry policy updates its golden file by hand in the same
commit: the failing test prints the lines only the golden file has and the lines only the code has. An unexpected
diff of a golden file is a changed contract, not a file to refresh.

**CI** (`.github/workflows/ci.yml`) checks the formatting of the project in the job `Fmt` (`cargo fmt --all --check` in
`demo/encore/`) and runs clippy and `cargo test --locked --workspace` in the job `Demo: encore`. The front-end, the images and the
load stand are not in CI: `make check` runs everything on the host (fmt, clippy, cargo test, `vue-tsc`, eslint,
vitest).

The library's workspace (`cqrsx/`) knows nothing of the project, and its coverage threshold does not count it; the
images are built from the repository's root, whose `.dockerignore` keeps the build artifacts out.

### Load tests and chaos scenes

```bash
cd demo/encore
make load                              # the whole matrix, one fresh isolated stand per run (14 runs)
./load/run.sh hot-key VUS=20           # one run; results in load/results/<timestamp>-hot-key/
make load-report                       # one table over every run
./load/chaos.sh                        # every chaos scene (MongoDB paused, a node killed, PostgreSQL restarted,
                                       # Encore! and a wipe under load), each at most 5 minutes, with its criteria
```

The stand (`load/compose.yaml`, project `encore-load`) never touches the demo's containers or volumes. The scenes
live in `load/chaos/`, one script each, `load/chaos/check.mjs` holds a run to its criteria. What each test measures,
the parameters and how to read the numbers: [`load/README.md`](load/README.md).
