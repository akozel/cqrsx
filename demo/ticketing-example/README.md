# Ticketing example: a box office on `cqrsx`

The application the documentation walks through: a box office for a concert hall, as small as it gets. It is
[Encore](../encore/README.md) without everything that only shows the architecture at work (the UI, the activity feed,
the X-ray, the time machine, the operations): what is left is the business logic and the three things an application
gives the framework, an aggregate, a view and a task.

```
POST a command → Concert decides → event + task          (one commit)
                     ├─ a projection processor folds the events into the hall of the concert
                     └─ a task records the ticket in the fan's ledger → event + task
                            ├─ a projection processor folds the ledger into the fan's wallet
                            └─ a task mails the e-ticket, again after a pause when the mail service refuses
```

## Layout

| Path | What |
|---|---|
| `src/concert.rs`, `src/concert/` | the box office: the `Concert` aggregate (`AnnounceConcert`, `BookSeat`, `CancelBooking` and their rules), what follows each of its facts, the concert halls, its HTTP routes |
| `src/fan.rs`, `src/fan/` | a fan's ticket ledger: the `Fan` aggregate, the four tasks it runs (two steps between the aggregates, two e-mails) with their policies, the fan wallets, the route of a wallet |
| `src/shared/` | the ids and the venue, the mail service and its stand-in that logs, the HTTP error shape |
| `src/main.rs` | the process: the modules over PostgreSQL and MongoDB, served over HTTP |
| `tests/` | the application in memory, one file per step of the documentation, and its HTTP API |

A module is a directory with its layers (`domain`, `application`, `presentation`) and a root file next to it, which
registers what the module plugs into the framework. The tree reads as the business model: one file per command, event,
task, view and endpoint. The rules the code follows are
[the rules of an application on cqrsx](../../.claude/rules/cqrsx-application.md).

## The steps

Each step of the documentation adds one thing the application gives the framework, and has a test that runs the
application as far as that step, in memory:

| Step | Adds | Read | Run |
|---|---|---|---|
| 1. Aggregate | commands, rules, events | `src/concert/domain/` | `cargo test --test aggregate` |
| 2. View | a document folded from the events | `src/concert/application/views/concert_hall.rs` | `cargo test --test view` |
| 3. Tasks | what follows an event: a command to another aggregate, an e-mail with retries | `src/concert/application/reactions.rs`, `src/fan/` | `cargo test --test tasks` |
| 4. Real stores | PostgreSQL, MongoDB, HTTP | `src/main.rs` | below |

The rules of every command are tested next to it (`cargo test --lib`), given a history, when a command, then an event
or a rejection.

## Run it

The tests need no database:

```bash
cargo test
```

The process needs PostgreSQL and MongoDB; `compose.yaml` starts both and applies the library's schemas:

```bash
podman compose up -d        # or: docker compose up -d
cargo run
```

Then, in another terminal:

```bash
api=http://127.0.0.1:8081/api
json='Content-Type: application/json'

curl -X POST $api/concerts/radiohead/commands -H "$json" \
  -d '{"type": "AnnounceConcert", "artist": "Radiohead", "city": "Tbilisi", "date": "2026-11-21"}'
curl -X POST $api/concerts/radiohead/commands -H "$json" \
  -d '{"type": "BookSeat", "seat": "B4", "fan_id": "fox", "fan_name": "Fox"}'
curl -X POST $api/concerts/radiohead/commands -H "$json" \
  -d '{"type": "BookSeat", "seat": "B4", "fan_id": "panda", "fan_name": "Panda"}'       # 422 seat_taken

curl $api/concerts/radiohead        # the hall
curl $api/fans/fox/wallet           # the wallet; the e-ticket is a line in the log of the process
```

A command sent again under the same `Idempotency-Key` (a UUID) is applied once: the second answer is `200` with
`"outcome": "duplicate"`.

| Answer | Status | Meaning |
|---|---|---|
| `accepted` | 201 | the event and its tasks are in the journal |
| `duplicate` | 200 | this command id was applied before; nothing was written |
| `rejected` | 422 | a rule refused the command; nothing was written |
| `conflict` | 409 | another writer won every attempt; repeat later |
| `unavailable` | 503 | not run, or its outcome is unknown; repeat under the same id |

## Configuration

The framework reads its settings from the variables `TICKETING_*` (and the task runtime's `OUTBOX_*`); the
[framework's README](../../cqrsx/cqrsx-framework/README.md#configuration) lists them. `DEFAULTS` in `src/lib.rs` points
them at the databases of `compose.yaml` and serves the API on `127.0.0.1:8081`. The modules add two of their own:

| Variable | Default | Setting |
|---|---|---|
| `TICKETING_TICKET_LIMIT` | `4` | the tickets one fan may hold for a concert |
| `TICKETING_TASK_MAX_ATTEMPTS` | `6` | the attempts of a task before it fails |

## Checks

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace -- -D warnings   # lib and bin alone: no test-utils
cargo test --locked --workspace
```

`rustfmt.toml` narrows the lines to 100 columns: the documentation shows these files in a column of text.
