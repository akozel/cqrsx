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

| Path | What |
|---|---|
| `src/concert.rs`, `src/concert/` | the box office: the `Concert` aggregate (`AnnounceConcert`, `BookSeat`, `CancelBooking` and their rules), what follows each of its facts, the concert halls, its HTTP routes |
| `src/fan.rs`, `src/fan/` | a fan's ticket ledger: the `Fan` aggregate, the four tasks it runs (two steps between the aggregates, two e-mails) with their policies, the fan wallets, the route of a wallet |
| `src/shared/` | the ids and the venue, the mail service and its stand-in that logs, the HTTP error shape |
| `src/main.rs` | the process: the modules over PostgreSQL and MongoDB, served over HTTP, or the check of the journal (`check-journal`) |
| `src/journal_report.rs` | the report `check-journal` prints |
| `db/` | the clean databases and the operating history of the release before: the journal, the task queue, the views and the checkpoints that `compose.yaml` loads |
| `tests/` | the application in memory, one file per step of the documentation, and its HTTP API; `tests/release.rs` continues the history of release 1 in release 2 in memory, `tests/samples.rs` holds a sample of every stored format |
| `scripts/smoke.sh` | the path of a reader, checked: the databases, `check-journal`, the server and the requests below |
| `front-end/` | the UI (Vue 3, Vite, Tailwind): the concerts, the hall of one, the wallet of Fox or Panda; `src/` has a directory per module of the back-end and `box-office.ts`, the state of the screen |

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
| 2. An event changes | a second version of an event, the step from the first, the task of the version before, a sample of every stored format | `src/concert/domain/events/seat_booked/`, `tests/samples.rs`, `tests/release.rs`, `db/` | `cargo test --test samples`, `cargo test --test release` |
| 3. View | a document folded from the events | `src/concert/application/views/concert_hall.rs` | `cargo test --test view` |
| 4. Tasks | what follows an event: a command to another aggregate, an e-mail with retries | `src/concert/application/reactions.rs`, `src/fan/` | `cargo test --test tasks` |
| 5. Real stores | PostgreSQL, MongoDB, HTTP | `src/main.rs` | below |

The rules of every command are tested next to it (`cargo test --lib`), given a history, when a command, then an event
or a rejection.

## Run it

The tests need no database:

```bash
cargo test
```

`scripts/smoke.sh` walks the path below (`compose up`, `check-journal`, the server, the requests) and needs Podman, or
Docker with `COMPOSE="docker compose"`; CI runs it for this example.

The process needs PostgreSQL and MongoDB; `compose.yaml` starts both, applies the library's schemas and loads the
history of release 1:

```bash
podman compose up -d        # or: docker compose up -d
```

The databases live in memory: every start begins with clean databases in the state release 1 left, and stopping
erases whatever the session did. The state is the concert `metallica`; Dino booked the row E at 50 euros, cancelled it
and took `A1` and `A2` at 120; the task that records the ticket of `A2` was still in the queue when release 1 was
stopped.

### Check the journal

Before the new build serves, it reads the whole journal and says whether it understands every stored event:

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

Exit code `0` means the build reads every event, `70` that some events it does not read are stored, `2` that the
arguments are wrong.

### Serve and ask

```bash
cargo run
```

Then, in another terminal:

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

At the start the server runs the task of version 1 that was left in the queue, and the wallet of Dino moves to cents:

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
the log of the process, `Refund of 120.00 EUR for metallica, seat A1`:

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

### The UI

With the server running, in another terminal (Node 22.12 or later):

```bash
cd front-end
npm install
npm run dev                 # http://localhost:5174
```

The page is the box office of the documentation: the concerts and the way to announce one more, the hall of the
chosen concert, and the wallet of the visitor. There is no sign-in: the visitor is Fox or Panda, by a click. A click on
a seat is a command: `BookSeat` for a seat that is free or somebody else's, `CancelBooking`, once confirmed, for the
visitor's own. The page checks no rule: the aggregate refuses, and the page shows its words (`Seat D1 is already
taken.`).

A view follows the journal a moment after the command: the page reads the hall again until its `last_sequence` reaches
the `sequence` of the command's answer, and the wallet until it moves. It reads everything again every 2.5 seconds,
so what a second tab or a `curl` request did shows up by itself. Money is read by the rule above: the field in cents
where a document has it, the field in euros, times 100, otherwise.

The dev server proxies `/api` to `http://127.0.0.1:8081`, so the box office needs no CORS; `BOX_OFFICE_URL` names
another address.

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

The UI, from `front-end/`:

```bash
npm run build               # the types (vue-tsc), then the bundle
npm test                    # vitest: the state of the screen, the prices of both releases, the id of a concert
```
