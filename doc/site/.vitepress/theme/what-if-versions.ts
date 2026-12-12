// DRAFT: the scenes of the chapter "Event versions" of Under the hood, one per page of `under-the-hood/event-versions/`.
// The same form as the scenes of `what-if.ts`, which spreads them into its `SCENES`; kept apart while the chapter is a
// draft, so that it can be taken back as a whole.
import type { Kind, Scene, Step } from './what-if'

const act = (at: number, kind: Kind, label: string, note: string): Step => ({ at, kind, label, note })
const say = (from: number, to: number, kind: Kind, label: string, note: string): Step => ({ from, to, kind, label, note })

export const VERSION_SCENES = {
  // An old event read today: the chain of SeatBooked, version 2 over version 1.
  'old-event': {
    lanes: [{ name: 'Concert', part: 'aggregate' }, { name: 'SeatBooked', part: 'event' }, { name: 'SeatBookedV1', part: 'event' }],
    cases: [
      {
        name: 'CURRENT VERSION',
        outcome: '<strong>An event of the current version is parsed as it is</strong>: no upcast runs.',
        steps: [
          act(
            0,
            'read',
            'row: SeatBooked · 2',
            '<strong>A row of the journal names its format</strong> in two columns, <code>event_type</code> and <code>event_version</code>. The payload is the JSON of the struct, written by release 2: <code>{"seat":"A1","fan_id":"dino",…,"price_cents":12000}</code>.',
          ),
          say(
            0,
            1,
            'read',
            'decode',
            '<strong>The enum of the concert’s events, <code>ConcertEvent</code>, picks the variant by the format.</strong> The variant <code>SeatBooked</code> reads formats 1 and 2.',
          ),
          act(1, 'event', 'own version: parse', '<strong>Its own version</strong>: the JSON is parsed into the current struct.'),
          say(
            1,
            0,
            'event',
            'SeatBooked · 12 000 cents',
            '<strong>The current event</strong> goes to the aggregate, and <code>apply</code> folds it into the state. A view and the history get it the same way.',
          ),
        ],
      },
      {
        name: 'OLD VERSION',
        outcome:
          '<strong>An old event goes down the chain to the struct that reads it and comes back up by the upcasts.</strong> The aggregate gets the same event as for a row of version 2.',
        steps: [
          act(
            0,
            'read',
            'row: SeatBooked · 1',
            '<strong>A row written by release 1</strong>: <code>{"seat":"A1","fan_id":"dino",…,"price":120}</code>, the price in whole euros.',
          ),
          say(0, 1, 'read', 'decode', '<strong>The enum picks the variant</strong>: <code>SeatBooked</code> lists format 1 too.'),
          act(
            1,
            'read',
            'not v2: ask v1',
            '<strong>Not its own version</strong>: the current struct hands the row to the struct it names as <code>previous</code>.',
          ),
          say(1, 2, 'read', 'decode', '<strong>One version down.</strong> A chain of three versions would go down twice.'),
          act(
            2,
            'event',
            'parse · price 120',
            '<strong>The old struct parses the old JSON.</strong> It is the struct the journal holds, and it is never edited again.',
          ),
          say(2, 1, 'event', 'SeatBookedV1', '<strong>The event of version 1</strong>, typed.'),
          act(
            1,
            'decide',
            'upcast: 120 → 12 000',
            '<strong>The upcast</strong> <code>From&lt;SeatBookedV1&gt;</code> makes the current event: 120 euros × 100 = 12 000 cents. A full upcast, <code>Step</code>, may also read the envelope of the row: its instant, its aggregate, its metadata.',
          ),
          say(
            1,
            0,
            'event',
            'SeatBooked · 12 000 cents',
            '<strong>The current event</strong>: the aggregate never sees version 1.',
          ),
        ],
      },
      {
        name: 'UNKNOWN VERSION',
        outcome:
          '<strong>A format the build does not know is refused, never guessed</strong>: <code>unknown_format</code>, with the type and the version named.',
        steps: [
          act(
            0,
            'read',
            'row: SeatBooked · 3',
            '<strong>A row written by a newer release</strong>, whose code this build does not have: after a rollback, or by a node of that release that runs at the same time.',
          ),
          act(
            0,
            'rejected',
            'no variant lists v3',
            '<strong>The enum looks for a variant whose type lists the format.</strong> <code>SeatBooked</code> lists versions 1 and 2, so no struct is even asked.',
          ),
          act(
            0,
            'rejected',
            'unknown_format',
            '<strong>Refused</strong>: <code>DecodeError::UnknownFormat</code>, SeatBooked v3. The concert is not loaded, and its command fails with <code>Unavailable</code>.',
          ),
        ],
      },
    ],
  },

  // What a reader does with an event it cannot decode: a command, a view, a panic of a step.
  unreadable: {
    lanes: [{ name: 'Command executor', part: 'aggregate' }, { name: 'Event store', part: 'store' }, { name: 'Projection', part: 'projection' }],
    cases: [
      {
        name: 'A COMMAND',
        outcome:
          '<strong>The aggregate is unavailable to this build</strong>, and only that aggregate: the others load as before. Nothing is written.',
        steps: [
          act(0, 'command', 'BookSeat · concert X', '<strong>A command</strong> for a concert whose journal holds <code>SeatBooked</code> of version 3, a version this build does not read.'),
          say(0, 1, 'read', 'load', '<strong>The load</strong> reads the snapshot and the events after it.'),
          say(1, 0, 'read', '#1 … #3', '<strong>The events are decoded one by one</strong> and applied as they come.'),
          act(
            0,
            'rejected',
            '#3 does not decode',
            '<strong>Event #3 is refused</strong> (<code>unknown_format</code>). The state the events before it built is dropped: a partial state is never decided on.',
          ),
          act(
            0,
            'read',
            'log: decode, type, version',
            '<strong>The log line of the failed command</strong> carries <code>decode=unknown_format</code>, <code>event_type=SeatBooked</code>, <code>event_version=3</code>. Never the payload, never an id.',
          ),
          act(0, 'rejected', 'Unavailable', '<strong>The caller gets <code>CommandError::Unavailable</code></strong>, as for a database that does not answer.'),
        ],
      },
      {
        name: 'A VIEW',
        outcome:
          '<strong>The view stops on the event and says why</strong>: <code>journal: deserialization: SeatBooked v3 unknown_format</code> in its status.',
        steps: [
          say(1, 2, 'event', '#3 SeatBooked · 3', '<strong>The live feed</strong> brings the event to the projection of the view.'),
          act(2, 'rejected', 'does not decode', '<strong>Refused</strong> the same way as for a command: the one place that decodes is shared.'),
          act(
            2,
            'read',
            'checkpoint before #3',
            '<strong>The checkpoint stays before the event</strong>: nothing after it is applied, so the view never skips a fact.',
          ),
          act(
            2,
            'read',
            'records the failure',
            '<strong>The row of the checkpoint records it</strong>: <code>journal: deserialization: SeatBooked v3 unknown_format</code>. The observer of the processor gets it as <code>Failed::unread</code>.',
          ),
          act(
            2,
            'wait',
            'gives up the view',
            '<strong>The node gives up the view for a pause</strong>: one node feeds a view at a time, and the same code will not read the event later. A node of another release may (page Two releases at once).',
          ),
        ],
      },
      {
        name: 'A STEP PANICS',
        outcome:
          '<strong>The process lives</strong>: a panic fails the command of its aggregate and no other, and on the live feed it fails the view, not the processor.',
        steps: [
          act(0, 'command', 'CancelBooking', '<strong>A command</strong> for a concert with an old event whose step has a bug.'),
          say(0, 1, 'read', 'load', '<strong>The load</strong> reads the events.'),
          say(1, 0, 'read', '#1 … #4', '<strong>Event #2 is of version 1</strong>: its step runs.'),
          act(
            0,
            'rejected',
            'the step panics',
            '<strong>The application\'s code panicked</strong> while an event was decoded: a step, a <code>Deserialize</code> or a <code>decode</code> written by hand.',
          ),
          act(
            0,
            'read',
            'caught: kind panic',
            '<strong>The one place that decodes catches it</strong>: <code>DecodeError::Panicked</code>, kind <code>panic</code>, the same path as an unknown format.',
          ),
          act(0, 'rejected', 'Unavailable', '<strong>The command fails</strong> with <code>Unavailable</code>; the next command of another concert is served.'),
        ],
      },
    ],
  },

  // A snapshot written by other code: its format, two halves around `|`.
  'snapshot-format': {
    lanes: [{ name: 'Command executor · release 2', part: 'aggregate' }, { name: 'Event store', part: 'store' }],
    cases: [
      {
        name: 'ITS OWN',
        outcome: '<strong>The snapshot is used</strong>: its state, then only the events after it.',
        steps: [
          say(0, 1, 'read', 'read the snapshot', '<strong>The last snapshot</strong> of the concert, with its format.'),
          say(
            1,
            0,
            'read',
            'v2;BookingCancelled.2;SeatBooked.2 | …',
            '<strong>Written by release 2</strong>: <code>v2;BookingCancelled.2;SeatBooked.2|ConcertAnnounced.1;SeatBooked.1;BookingCancelled.1;BookingCancelled.2</code>.',
          ),
          act(
            0,
            'read',
            'first half: its own',
            '<strong>Before <code>|</code>: what the code means.</strong> The version of the state and the versions above 1 of the chains. Every snapshot of one build has the same first half; it must be equal.',
          ),
          act(
            0,
            'read',
            'reads every folded format',
            '<strong>After <code>|</code>: what the state folds.</strong> Every format listed there must be one this build decodes.',
          ),
          say(0, 1, 'read', 'events after #12', '<strong>Only the events after the snapshot.</strong>'),
          say(1, 0, 'read', '#13 … #14', '<strong>Two events</strong> bring the state up to date.'),
          act(0, 'decide', 'decides', '<strong>The concert decides</strong> on the loaded state.'),
        ],
      },
      {
        name: 'RELEASE 1’S',
        outcome:
          '<strong>One full replay per aggregate</strong>, at its first command that commits; the commit writes a snapshot of the new format at once.',
        steps: [
          say(0, 1, 'read', 'read the snapshot', '<strong>The last snapshot</strong> of the concert, with its format.'),
          say(
            1,
            0,
            'read',
            'v1 | ConcertAnnounced.1;SeatBooked.1;BookingCancelled.1',
            '<strong>Written by release 1</strong>, whose state keeps prices in whole euros: <code>"price":120</code>.',
          ),
          act(
            0,
            'rejected',
            'another first half',
            '<strong>Not decoded at all.</strong> <code>v1</code> is not <code>v2;BookingCancelled.2;SeatBooked.2</code>: the state of release 1 holds euros, and release 2 counts in cents.',
          ),
          say(0, 1, 'read', 'the whole history', '<strong>Every event from the first</strong>, each through its chain.'),
          say(1, 0, 'read', '#1 … #11', '<strong>The bookings of release 1</strong> come up through the step, in cents.'),
          act(0, 'decide', 'decides', '<strong>The concert decides</strong> on a state computed by this code alone.'),
          say(
            0,
            1,
            'event',
            'write #12 + snapshot',
            '<strong>The first commit after such a load writes a snapshot at once</strong>, whatever the interval of snapshots. The new snapshot replaces the old one under the next revision, which guards it against a concurrent writer. Later snapshots follow the interval.',
          ),
        ],
      },
      {
        name: 'NOTHING COMMITTED',
        outcome:
          '<strong>A command that commits nothing replays the whole history again next time</strong>: a load alone never writes.',
        steps: [
          say(0, 1, 'read', 'read the snapshot', '<strong>The last snapshot</strong> of the concert.'),
          say(1, 0, 'read', 'v1 | …', '<strong>Written by release 1.</strong>'),
          act(0, 'rejected', 'another first half', '<strong>Not decoded.</strong>'),
          say(0, 1, 'read', 'the whole history', '<strong>Every event from the first.</strong>'),
          say(1, 0, 'read', '#1 … #11', '<strong>Through the chain</strong>, as cents.'),
          act(0, 'rejected', 'rejects: SeatTaken', '<strong>The rules refuse</strong>: the seat is taken, and a refusal writes no event.'),
          act(
            0,
            'wait',
            'nothing written',
            '<strong>No event, no snapshot</strong>: the snapshot of release 1 stays as it was, and the next load replays again.',
          ),
        ],
      },
    ],
  },

  // A view that keeps its name and changes its shape.
  'view-shape': {
    lanes: [{ name: 'Event store', part: 'store' }, { name: 'Projection', part: 'projection' }, { name: 'View store', part: 'view' }],
    cases: [
      {
        name: 'MIGRATION',
        outcome:
          '<strong>A document of release 1 reads, and an event moves it to cents</strong>: the new field beside the old one, the old one gone from that document. The other documents wait for a rebuild.',
        steps: [
          say(0, 1, 'event', 'SeatBooked · D1', '<strong>A new event</strong> of concert metallica on the live feed: a booking of seat D1 at 50.90.'),
          say(1, 2, 'read', 'load the document', '<strong>The document of metallica</strong> is loaded to fold the event into it.'),
          say(
            2,
            1,
            'read',
            '{ "revenue": 240 }',
            '<strong>A document of release 1</strong>: <code>revenue</code> in whole euros, 120 + 120 for two seats. The type of the view in release 2 has <code>revenue_cents</code> beside it.',
          ),
          act(
            1,
            'read',
            'reads: default',
            '<strong>The document reads</strong>: <code>revenue_cents</code> is missing, and its default is empty. Nothing fails, and the view does not stop.',
          ),
          act(
            1,
            'decide',
            'moves to cents',
            '<strong>The fold moves the document</strong>: each price in whole euros becomes cents, 120 → 12 000, and the booking of D1 adds 5 090.',
          ),
          say(
            1,
            2,
            'view',
            'revenue_cents: 29090',
            '<strong>The document is written in cents</strong>: <code>revenue_cents</code> is 29 090, and the fields <code>revenue</code> and <code>price</code> are gone from it.',
          ),
        ],
      },
      {
        name: 'ANOTHER SHAPE',
        outcome:
          '<strong>The view stands with a <code>deserialization</code> failure</strong> until its rebuild is asked for. No document is overwritten by guess.',
        steps: [
          say(0, 1, 'event', '#5 SeatBooked', '<strong>A new event</strong> of concert X on the live feed.'),
          say(1, 2, 'read', 'load the document', '<strong>The document of X</strong> is loaded to fold the event into it.'),
          say(
            2,
            1,
            'read',
            '{ "revenue": 240 }',
            '<strong>A document of release 1</strong>: <code>revenue</code> in whole euros, 120 + 120 for two seats. A type of the view with <code>revenue_cents</code> instead, and no default for it, cannot read it.',
          ),
          act(1, 'rejected', 'does not decode', '<strong>The document does not decode</strong> into the type of the view: the field <code>revenue_cents</code> is required and missing.'),
          act(
            1,
            'wait',
            'not rewritten',
            '<strong>Left as it is</strong>: the failure is recorded in the status of the view, and the node gives up the view for a pause, as for an event it cannot read. A query of that document fails too.',
          ),
        ],
      },
      {
        name: 'THE REBUILD',
        outcome:
          '<strong>The document is replaced, not read</strong>: the fold of the history, under the next revision.',
        steps: [
          act(
            1,
            'answer',
            'request_rebuild',
            '<strong>The rebuild is asked for</strong> after the release: <code>views().request_rebuild("concert_halls", …)</code>, then <code>verify</code> when it ends.',
          ),
          say(
            1,
            2,
            'read',
            'load_meta',
            '<strong>Only the revision and the last applied event</strong> of the document are read, never its payload: a document of another shape still has both.',
          ),
          say(1, 0, 'read', 'history of X', '<strong>The history of the key</strong>, every event through its chain.'),
          say(0, 1, 'read', '#1 … #5', '<strong>Five events</strong>; the bookings of release 1 come up through the step, in cents.'),
          act(
            1,
            'decide',
            'fold, read back',
            '<strong>The fold is written only if the view reads it back</strong>: a view whose serde is not symmetric fails its rebuild instead of rewriting its document at every event.',
          ),
          say(1, 2, 'view', 'replace · revision + 1', '<strong>Replaced under the next revision</strong>: a writer that raced it conflicts and repeats.'),
        ],
      },
      {
        name: 'LIVE, DURING IT',
        outcome:
          '<strong>A key the live feed touches is rebuilt at once</strong>, out of the rebuild’s order. Outside a rebuild the same document is a failure.',
        steps: [
          say(0, 1, 'event', '#6 for concert Y', '<strong>A live event</strong> for a key the rebuild has not reached.'),
          say(1, 2, 'read', 'load Y', '<strong>The document of Y</strong> is loaded.'),
          say(2, 1, 'read', 'release 1 shape', '<strong>A document of release 1</strong>: it does not decode.'),
          act(
            1,
            'read',
            'rebuild is on: heal',
            '<strong>While the view is rebuilt</strong>, a document that does not decode is one the rebuild has not reached yet: its key is rebuilt now.',
          ),
          say(1, 0, 'read', 'history of Y', '<strong>The history of Y</strong>, up to #6.'),
          say(0, 1, 'read', '#1 … #6', '<strong>Six events.</strong>'),
          say(1, 2, 'view', 'replace Y', '<strong>The document of Y in the new shape</strong>, with event #6 folded in. The live feed waited for it and goes on.'),
        ],
      },
    ],
  },

  // A node of the old release and a node of the new one over one database.
  'two-releases': {
    lanes: [{ name: 'Node · release 1' }, { name: 'Database', part: 'store' }, { name: 'Node · release 2' }],
    cases: [
      {
        name: 'A COMMAND',
        outcome:
          '<strong>The old release refuses the aggregates that hold a new event</strong> and serves the rest. It never folds an event it cannot read.',
        steps: [
          say(2, 1, 'event', 'X: SeatBooked · 2', '<strong>Release 2 books a seat</strong> of concert X: the first event of version 2 in its journal.'),
          act(0, 'command', 'BookSeat · X', '<strong>A command of concert X</strong> reaches a node of release 1.'),
          say(0, 1, 'read', 'load X', '<strong>The load</strong> of the concert.'),
          say(1, 0, 'read', '#1 … #3', '<strong>Event #3 is of version 2.</strong>'),
          act(0, 'rejected', 'unknown_format', '<strong>Release 1 does not read version 2</strong>: no compatibility forward.'),
          act(0, 'rejected', 'Unavailable', '<strong>Concert X is closed to release 1</strong> for good: every command of X gets <code>Unavailable</code>.'),
          act(
            0,
            'decide',
            'Y: served',
            '<strong>Concert Y holds no event of version 2</strong>: both releases serve it. Each takes the other’s snapshot as foreign, so every switch between them replays Y’s history once.',
          ),
        ],
      },
      {
        name: 'A VIEW',
        outcome:
          '<strong>The view passes to the node that reads the event.</strong> A rebuild in progress is finished first, then the node gives up the view.',
        steps: [
          act(0, 'read', 'feeds the view', '<strong>Release 1 feeds the view</strong>: it holds the row of the view’s checkpoint, and one node feeds a view at a time.'),
          say(1, 0, 'event', '#3 SeatBooked · 2', '<strong>The live feed</strong> brings the event of version 2.'),
          act(0, 'rejected', 'unknown_format', '<strong>Refused</strong>: the checkpoint stays before the event.'),
          say(
            0,
            1,
            'answer',
            'gives up the view',
            '<strong>After a failure to decode, the node gives up the view</strong>: the same code would fail again. It waits a pause before it claims the view again, 0.5 s doubling up to 10 s. After any other failure the node keeps the view.',
          ),
          say(2, 1, 'read', 'claims the view', '<strong>Release 2 claims the free view</strong> meanwhile.'),
          say(1, 2, 'event', '#3 SeatBooked · 2', '<strong>The same event</strong>, from the same checkpoint.'),
          act(2, 'view', 'applied', '<strong>Release 2 reads it</strong>, and the view moves on.'),
        ],
      },
      {
        name: 'A TASK',
        outcome:
          '<strong>Each version of a task waits for a node with its handler.</strong> A node warns in its log about the tasks that wait for a handler it does not have.',
        steps: [
          say(2, 1, 'task', 'record_ticket · 2', '<strong>The task is written with the event</strong>, in its own version 2: it carries cents.'),
          say(0, 1, 'task', 'claim record_ticket · 1', '<strong>A worker claims only the formats it has handlers for</strong>: release 1 has version 1.'),
          act(1, 'wait', 'v2 stays pending', '<strong>The task of version 2 waits</strong>, pending, for as long as only release 1 runs. After a minute release 1 warns about it in its log.'),
          say(2, 1, 'task', 'claim · 1 and 2', '<strong>Release 2 keeps the handler of version 1</strong> while the queue may hold such a task.'),
          act(2, 'task', 'ticket: 12 000 cents', '<strong>Release 2 runs both versions</strong>, each by its handler. A task of version 1 for seat A2 carries 120 euros; its handler records a ticket of 12 000 cents.'),
        ],
      },
    ],
  },

  // The check of a journal before a deploy, and before a rollback.
  'journal-check': {
    lanes: [{ name: 'Release 1 build' }, { name: 'Database', part: 'store' }, { name: 'Release 2 build' }],
    cases: [
      {
        name: 'BEFORE THE RELEASE',
        outcome:
          '<strong>The report says whether the build reads the journal</strong>, which formats it holds and the longest history a first load will replay.',
        steps: [
          act(
            2,
            'read',
            'check_journals()',
            '<strong>The new build asks before it serves</strong>: every aggregate type its modules name, each once. Nothing is written.',
          ),
          say(
            2,
            1,
            'read',
            'head, then pages',
            '<strong>Up to the end of the journal as it stood when the check began</strong>, page by page, over the connections kept for reads of whole histories, which have no time limit on a statement.',
          ),
          say(1, 2, 'read', '11 events', '<strong>Every row of the type</strong>, in the order of the journal.'),
          act(
            2,
            'decide',
            'decode each',
            '<strong>By the call every reader uses</strong>: the check and a load cannot disagree. An event that fails is counted, and the check goes on.',
          ),
          act(
            2,
            'answer',
            'unreadable: 0',
            '<strong>The report</strong>, as the example prints it: <code>Concert: 11 events</code>, <code>BookingCancelled v1: 4</code>, <code>ConcertAnnounced v1: 1</code>, <code>SeatBooked v1: 6</code>, <code>longest history: metallica (11 events)</code>, <code>unreadable: 0</code>, then the same for <code>Fan: 9 events</code>. Release 1 announced the concert <code>metallica</code>, sold seats in it and cancelled four of them.',
          ),
        ],
      },
      {
        name: 'ROLLBACK, OPEN',
        outcome:
          '<strong>The rollback is open</strong> while the new release has written no event of a new version or of a new type.',
        steps: [
          say(
            2,
            1,
            'event',
            'ConcertAnnounced · 1',
            '<strong>Release 2 only announced a new concert.</strong> <code>ConcertAnnounced</code> did not change, so its version 1 is one release 1 reads. Release 2 also left a snapshot of its own format: <code>v2;…|ConcertAnnounced.1</code>.',
          ),
          act(0, 'read', 'check_journals()', '<strong>The old build checks the journal</strong> before it is started again.'),
          say(0, 1, 'read', 'head, then pages', '<strong>The whole journal of the type.</strong>'),
          say(1, 0, 'read', 'unreadable: 0', '<strong>Every row is of a format release 1 reads.</strong>'),
          act(
            0,
            'rejected',
            'snapshot: not its own',
            '<strong>The snapshot of release 2 is not used</strong>: its first half is <code>v2;…</code>, and release 1 writes <code>v1</code>. Release 1 replays the history and writes its own snapshot over it.',
          ),
          act(0, 'decide', 'serves, in euros', '<strong>Release 1 goes on</strong> as before the release.'),
        ],
      },
      {
        name: 'ROLLBACK, CLOSED',
        outcome:
          '<strong>The rollback is closed for the aggregates that hold a new event</strong>: the check of the old build names each of them.',
        steps: [
          say(2, 1, 'event', 'BookingCancelled · 2', '<strong>Release 2 cancelled the booking of A1 in the concert metallica</strong>: event #12 of metallica is <code>BookingCancelled</code> of version 2.'),
          act(0, 'read', 'check_journals()', '<strong>The old build checks the journal.</strong>'),
          say(0, 1, 'read', 'head, then pages', '<strong>The whole journal of the type.</strong>'),
          say(1, 0, 'read', 'unreadable: 1', '<strong>One row release 1 cannot read.</strong>'),
          act(
            0,
            'rejected',
            'metallica #12 · v2',
            '<strong>The report names it</strong>: <code>metallica #12 BookingCancelled v2: unknown_format</code>. All are counted, the first 20 shown.',
          ),
          act(0, 'rejected', 'metallica: Unavailable', '<strong>Started anyway</strong>, release 1 answers <code>Unavailable</code> to every command of concert metallica.'),
        ],
      },
    ],
  },
} satisfies Record<string, Scene>
