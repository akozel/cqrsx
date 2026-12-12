# Ticketing example: a box office on `cqrsx`

The application the documentation walks through: a box office for a concert hall, as small as it gets. It holds the
business logic and the three things an application gives the framework, an aggregate, a view and a task, with a small
UI over its HTTP API. The application has already lived through one release (the prices went from euros to cents), and
its databases start with the history of the release before.

```
POST a command → Concert decides → event + task          (one commit)
                     ├─ a projection processor folds the events into the hall of the concert
                     └─ a task records the ticket in the fan's ledger → event + task
                            ├─ a projection processor folds the ledger into the fan's wallet
                            └─ a task mails the e-ticket, again after a pause when the mail service refuses
```

## Layout

Two applications, each in a directory of its own, and what runs them:

| Path | What |
|---|---|
| `back-end/` | the application on cqrsx (Rust, a Cargo workspace of its own): the modules, the HTTP API, the tests |
| `front-end/` | the UI (Vue 3, Vite, Tailwind): the concerts, the hall of one, the wallet of Fox or Panda; `src/` has a directory per module of the back-end and `box-office.ts`, the state of the screen |
| `db/` | the clean databases and the operating history of the release before: the journal, the task queue, the views and the checkpoints that `run.sh` loads |
| `run.sh` | starts the databases, the back-end and the UI, resets the databases, stops it all; and the smoke check of CI |

The back-end, from `back-end/`:

| Path | What |
|---|---|
| `src/concert.rs`, `src/concert/` | the box office: the `Concert` aggregate (`AnnounceConcert`, `BookSeat`, `CancelBooking` and their rules), what follows each of its facts, the concert halls, its HTTP routes |
| `src/fan.rs`, `src/fan/` | a fan's ticket ledger: the `Fan` aggregate, the four tasks it runs (two steps between the aggregates, two e-mails) with their policies, the fan wallets, the route of a wallet |
| `src/shared/` | the ids and the venue, the mail service and its stand-in that logs, the HTTP error shape |
| `src/main.rs` | the process: the modules over PostgreSQL and MongoDB, served over HTTP, or the check of the journal (`check-journal`) |
| `src/journal_report.rs` | the report `check-journal` prints |
| `tests/` | the application in memory, one file per step of the documentation, and its HTTP API; `tests/release.rs` continues the history of release 1 in release 2 in memory, `tests/samples.rs` holds a sample of every stored format of an event, a task and a snapshot |

A module is a directory with its layers (`domain`, `application`, `presentation`) and a root file next to it, which
registers what the module plugs into the framework. The tree reads as the business model: one file per command, event,
task, view and endpoint. The rules the code follows are
[the rules of an application on cqrsx](../../.claude/rules/cqrsx-application.md).

## The steps

Each step of the documentation adds one thing the application gives the framework, and has a test that runs the
application as far as that step, in memory. The paths and the commands are those of `back-end/`:

| Step | Adds | Read | Run |
|---|---|---|---|
| 1. Aggregate | commands, rules, events | `src/concert/domain/` | `cargo test --test aggregate` |
| 2. An event changes | a second version of an event, the step from the first, the task of the version before, a sample of every stored format of an event and of a task | `src/concert/domain/events/seat_booked/`, `tests/samples.rs`, `tests/release.rs`, `../db/` | `cargo test --test samples`, `cargo test --test release` |
| 3. View | a document folded from the events | `src/concert/application/views/concert_hall.rs` | `cargo test --test view` |
| 4. Tasks | what follows an event: a command to another aggregate, an e-mail with retries | `src/concert/application/reactions.rs`, `src/fan/` | `cargo test --test tasks` |
| 5. Real stores | PostgreSQL, MongoDB, HTTP | `src/main.rs` | below |

The rules of every command are tested next to it (`cargo test --lib`), given a history, when a command, then an event
or a rejection.

## Run it

`run.sh` runs the whole box office on one machine. It needs Docker or Podman (`CONTAINER_ENGINE` names one; `docker`
when it is installed), cargo, Node 22.12 or later and curl:

```bash
./run.sh start              # clean databases with the history of release 1, then the back-end and the UI
./run.sh reset              # the databases again as start made them; the back-end restarts, the UI goes on
./run.sh stop               # the UI and the back-end stopped, the containers removed
```

`start` stops what an earlier `start` left running, builds the back-end, starts PostgreSQL and MongoDB in two
containers (`ticketing-example-postgres`, `ticketing-example-mongo`), applies the library's schemas, loads the history
of release 1 from `db/`, then starts the back-end on `http://127.0.0.1:8081` and the UI on `http://localhost:5174`.
The output of both goes to `.run/back-end.log` and `.run/front-end.log`.

The databases live in the memory of their containers: `start` and `reset` begin with clean databases in the state
release 1 left, and whatever a session did is gone. The state is the concert `metallica`; Dino booked the row E at 50
euros, cancelled it and took `A1` and `A2` at 120; the task that records the ticket of `A2` was still in the queue when
release 1 was stopped.

`./run.sh smoke` walks the path below on clean databases (the check of the journal, the back-end, the requests) and
stops everything at the end; CI runs it. It refuses while a `start` is running.

The tests need no database, from `back-end/`:

```bash
cargo test
```

### The UI

The page is the box office of the documentation: the concerts and the way to announce one more, the hall of the
chosen concert, and the wallet of the visitor. There is no sign-in: the visitor is Fox or Panda, by a click. A click on
a seat is a command: `BookSeat` for a seat that is free or somebody else's, `CancelBooking`, once confirmed, for the
visitor's own. The page checks no rule: the aggregate refuses, and the page shows its words (`Seat D1 is already
taken.`).

A view follows the journal a moment after the command: the page reads the hall again until its `last_sequence` reaches
the `sequence` of the command's answer, and the wallet until it moves. It reads everything again every 2.5 seconds,
so what a second tab, a `curl` request or a `reset` did shows up by itself. Money is read by the rule of the API below:
the field in cents where a document has it, the field in euros, times 100, otherwise.

The dev server of the UI proxies `/api` to the back-end, `http://127.0.0.1:8081`, so the box office needs no CORS;
`BOX_OFFICE_URL` names another address.

### Check the journal

Before the new build serves, it reads the whole journal and says whether it understands every stored event. With the
databases running, from `back-end/`:

```bash
cargo run -- check-journal
```

```
Concert: 11 events
  BookingCancelled v1: 4
  ConcertAnnounced v1: 1
  SeatBooked v1: 6
  longest history: metallica (11 events)
  unreadable: 0

Fan: 9 events
  TicketCancelled v1: 4
  TicketRecorded v1: 5
  longest history: dino (9 events)
  unreadable: 0
```

Exit code `0` means the build reads every event, `70` that some events it does not read are stored, `78` or `75` that
the check could not run, `2` that the arguments are wrong. The check reads every event, which takes time that follows the
journal; a plain start does not: it asks the journal only for the stored formats and refuses to start, with exit code `70`
and the aggregate type and the formats named, over a version or an event type its code does not list.

### Ask the API

Right after `./run.sh start` (or `reset`):

```bash
api=http://127.0.0.1:8081/api
json='Content-Type: application/json'

curl $api/concerts/metallica | jq -c .view
```

The hall is still the document of release 1, in whole euros: no event has touched it. A client of the API takes the
field in cents where a document has it and the field in euros, times 100, otherwise.

```
{"artist":"Metallica","date":"2027-06-12","capacity":40,"seats":{"A1":{"fan_id":"dino","price":120},"A2":{"fan_id":"dino","price":120}},"sold":2,"revenue":240}
```

At the start the back-end runs the task of version 1 that was left in the queue, and the wallet of Dino moves to cents:

```bash
curl $api/fans/dino/wallet | jq -c '.view | {active, spent_cents}'
```

```
{"active":2,"spent_cents":24000}
```

A seat of release 2 is booked at 50.90, and the hall moves to cents; a second fan asking for the same seat is refused:

```bash
curl -X POST $api/concerts/metallica/commands -H "$json" \
  -d '{"type": "BookSeat", "seat": "D1", "fan_id": "fox", "fan_name": "Fox"}'
curl $api/concerts/metallica | jq -c .view
curl -X POST $api/concerts/metallica/commands -H "$json" \
  -d '{"type": "BookSeat", "seat": "D1", "fan_id": "panda", "fan_name": "Panda"}'       # 422 seat_taken
```

```
{"outcome":"accepted","command_id":"01a2492c-e945-72cf-9b16-fd32c774a4d7","sequence":12}
{"artist":"Metallica","date":"2027-06-12","capacity":40,"seats":{"A1":{"fan_id":"dino","price_cents":12000},"A2":{"fan_id":"dino","price_cents":12000},"D1":{"fan_id":"fox","price_cents":5090}},"sold":3,"revenue_cents":29090}
{"outcome":"rejected","command_id":"01a2492c-f50e-774f-ad9d-b4e8d5252238","error":{"code":"seat_taken","params":{"seat":"D1"},"message":"seat D1 is already taken"}}
```

Dino cancels a seat booked in release 1, and the refund is the price paid then, 12000 cents; the e-mail is a line in
the log of the back-end (`.run/back-end.log`), `Refund of 120.00 EUR for metallica, seat A1`:

```bash
curl -X POST $api/concerts/metallica/commands -H "$json" \
  -d '{"type": "CancelBooking", "seat": "A1", "fan_id": "dino"}'
curl $api/concerts/metallica | jq -c .view
```

```
{"outcome":"accepted","command_id":"01a2492c-f518-7536-9b91-7588e7929897","sequence":13}
{"artist":"Metallica","date":"2027-06-12","capacity":40,"seats":{"A2":{"fan_id":"dino","price_cents":12000},"D1":{"fan_id":"fox","price_cents":5090}},"sold":2,"revenue_cents":17090}
```

A document that no event touched stays in euros until its view is rebuilt. The ids in your answers differ from these.

`GET $api/concerts` lists the announced concerts, ordered by their id: the id, the artist, the date, the capacity and
the seats sold of each.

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
[framework's README](../../cqrsx/cqrsx-framework/README.md#configuration) lists them. `DEFAULTS` in
`back-end/src/lib.rs` points them at the databases `run.sh` starts and serves the API on `127.0.0.1:8081`. The modules
add two of their own:

| Variable | Default | Setting |
|---|---|---|
| `TICKETING_TICKET_LIMIT` | `4` | the tickets one fan may hold for a concert |
| `TICKETING_TASK_MAX_ATTEMPTS` | `6` | the attempts of a task before it fails |

## Checks

The back-end, from `back-end/`:

```bash
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace -- -D warnings   # lib and bin alone: no test-utils
cargo test --locked --workspace
```

`rustfmt.toml` narrows the lines to 100 columns: the documentation shows these files in a column of text.

The UI, from `front-end/`:

```bash
npm run build               # the types (vue-tsc), then the bundle
npm test                    # vitest: the state of the screen, the prices of both releases, the id of a concert
```
