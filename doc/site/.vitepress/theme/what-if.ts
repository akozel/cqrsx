// The scenes of the `WhatIf` figure: one per page of an `advanced` directory. A scene has its lanes, the participants,
// and its cases, a button each; a case is the steps in the order they happen and the outcome the line under the figure
// gives. A step is a message from one lane to another (`from`, `to`) or an action on one lane (`at`), counted from the
// left from 0. Its `kind` gives its colour, the colour of the part it carries on the map of the engine; its note says
// what the step does, the first words in bold, as inline HTML.
import type { PartId } from './parts'
import { VERSION_SCENES } from './what-if-versions'

export type Kind = 'command' | 'event' | 'read' | 'answer' | 'rejected' | 'failed' | 'task' | 'decide' | 'wait' | 'view'

// A command is amber, an event green, a read of the journal slate, a task plum, a decision of the aggregate indigo, as
// on the map; an answer to the caller is neutral, a rejection red, a message that fails (a refused write, a lost
// answer) red and broken, a wait dashed grey; a document of a view sky, as the read side on the map.
export const KINDS: Record<Kind, { tone: string; broken?: boolean; dashed?: boolean }> = {
  command: { tone: '#d97706' },
  event: { tone: '#16a34a' },
  read: { tone: '#64748b' },
  answer: { tone: 'var(--vp-c-text-2)' },
  rejected: { tone: '#dc2626' },
  failed: { tone: '#dc2626', broken: true },
  task: { tone: '#a3366f' },
  decide: { tone: '#6366f1' },
  wait: { tone: 'var(--vp-c-text-3)', dashed: true },
  view: { tone: '#0284c7' },
}

type Said = { kind: Kind; label: string; note: string }
export type Step = (Said & { from: number; to: number }) | (Said & { at: number })
export type Case = { name: string; outcome: string; steps: Step[] }
export type Scene = { lanes: { name: string; part?: PartId }[]; cases: Case[] }

// The steps that open more than one case of a scene.
const load = (from: number, to: number, label: string, note: string): Step => ({ from, to, kind: 'read', label, note })

export const SCENES = {
  'same-command-twice': {
    lanes: [{ name: 'Caller' }, { name: 'Command executor', part: 'aggregate' }, { name: 'Event store', part: 'store' }],
    cases: [
      {
        name: 'FIRST TIME',
        outcome: '<strong>The seat is booked</strong> as event #8, but the answer never reaches the caller.',
        steps: [
          {
            from: 0,
            to: 1,
            kind: 'command',
            label: 'BookSeat · id K',
            note: '<strong>A command and its id.</strong> The caller sends the id K in the header <code>Idempotency-Key</code>.',
          },
          load(1, 2, 'load', '<strong>The load</strong> reads the events of the concert since its last snapshot.'),
          load(2, 1, '#1 … #7', '<strong>No loaded event carries the id K</strong>: the command is new.'),
          {
            at: 1,
            kind: 'decide',
            label: 'decides SeatBooked',
            note: '<strong>The concert decides</strong>: seat B4 is free, the rules accept.',
          },
          {
            from: 1,
            to: 2,
            kind: 'event',
            label: 'write #8 · id K',
            note: '<strong>The event keeps the command id</strong> as a field of its own.',
          },
          {
            from: 1,
            to: 0,
            kind: 'failed',
            label: '201 accepted',
            note: '<strong>The answer is lost</strong> on the way: the caller cannot tell whether the seat is booked.',
          },
        ],
      },
      {
        name: 'AGAIN',
        outcome:
          '<strong>The repeat is recognised at the load</strong>: nothing is decided or written, and the caller learns that the command is applied.',
        steps: [
          {
            from: 0,
            to: 1,
            kind: 'command',
            label: 'BookSeat · id K',
            note: '<strong>The same command again</strong>, under the same id.',
          },
          load(1, 2, 'load', '<strong>The load</strong> reads the events of the concert since its last snapshot.'),
          load(2, 1, '#1 … #8', '<strong>Event #8 carries the id K.</strong>'),
          {
            at: 1,
            kind: 'read',
            label: 'K is in #8',
            note: '<strong>Recognised at the load</strong>: no decision, no write, no tasks.',
          },
          {
            from: 1,
            to: 0,
            kind: 'answer',
            label: '200 duplicate · #8',
            note: '<strong>The command is applied</strong>: the answer names the event of the first execution.',
          },
        ],
      },
      {
        name: 'MUCH LATER',
        outcome:
          '<strong>The repeat is decided again</strong> and refused; an attempt that wrote nothing looks its id up and still answers the duplicate.',
        steps: [
          {
            from: 0,
            to: 1,
            kind: 'command',
            label: 'BookSeat · id K',
            note: '<strong>The same repeat, much later.</strong> A snapshot of the concert, taken at #10, covers event #8 by now.',
          },
          load(1, 2, 'load', '<strong>The load</strong> reads the snapshot and the events after it.'),
          load(
            2,
            1,
            'snapshot #10, #11 … #12',
            '<strong>Event #8 is inside the snapshot</strong>: no loaded event shows the id K.',
          ),
          {
            at: 1,
            kind: 'decide',
            label: 'decides SeatTaken',
            note: '<strong>Decided like a new command.</strong> Seat B4 is taken, by this very command, so the rules refuse.',
          },
          load(
            1,
            2,
            'look up id K',
            '<strong>An attempt that wrote nothing looks its id up</strong> in the journal. An accepted command never does.',
          ),
          load(2, 1, 'found in #8', '<strong>The id K is in the journal</strong>, at event #8.'),
          {
            from: 1,
            to: 0,
            kind: 'answer',
            label: '200 duplicate · #8',
            note: '<strong>The same answer</strong> as for a recent repeat: the id decides, not the rules.',
          },
        ],
      },
    ],
  },

  'one-attempt': {
    lanes: [{ name: 'Command executor', part: 'aggregate' }, { name: 'Event store', part: 'store' }],
    cases: [
      {
        name: 'EVENT #14',
        outcome: '<strong>Three calls to the journal</strong>: the snapshot, the events after it, one write.',
        steps: [
          load(0, 1, 'read the snapshot', '<strong>The last snapshot</strong> of the concert is read first.'),
          load(
            1,
            0,
            'snapshot as of #10',
            '<strong>The state of the concert as of event #10</strong>: the ten events before it are not read.',
          ),
          load(0, 1, 'read the events after #10', '<strong>Only the events after the snapshot</strong> are read.'),
          load(1, 0, '#11 … #13', '<strong>Three events</strong> bring the state up to date.'),
          {
            at: 0,
            kind: 'read',
            label: 'id K is new',
            note: '<strong>The command id is compared</strong> with the loaded events: a repeat would stop here.',
          },
          {
            at: 0,
            kind: 'decide',
            label: 'decides SeatBooked',
            note: '<strong>The concert decides</strong> from the loaded state: one event or a rejection.',
          },
          {
            at: 0,
            kind: 'task',
            label: 'plans record_ticket',
            note: '<strong>The reaction plans the task</strong> that follows the event: put the ticket into the ledger of the fan.',
          },
          {
            from: 0,
            to: 1,
            kind: 'event',
            label: 'write #14 + task',
            note: '<strong>One statement</strong>: the event and its task land together, or neither does.',
          },
        ],
      },
      {
        name: 'EVENT #20',
        outcome: '<strong>Every tenth event</strong> the write carries a snapshot as well.',
        steps: [
          load(0, 1, 'read the snapshot', '<strong>The last snapshot</strong> of the concert is read first.'),
          load(1, 0, 'snapshot as of #10', '<strong>The state of the concert as of event #10.</strong>'),
          load(0, 1, 'read the events after #10', '<strong>Only the events after the snapshot</strong> are read.'),
          load(1, 0, '#11 … #19', '<strong>Nine events</strong>: the most a load reads after a snapshot.'),
          {
            at: 0,
            kind: 'read',
            label: 'id K is new',
            note: '<strong>The command id is compared</strong> with the loaded events: a repeat would stop here.',
          },
          {
            at: 0,
            kind: 'decide',
            label: 'decides SeatBooked',
            note: '<strong>The concert decides</strong> from the loaded state: one event or a rejection.',
          },
          {
            at: 0,
            kind: 'task',
            label: 'plans record_ticket',
            note: '<strong>The reaction plans the task</strong> that follows the event.',
          },
          {
            from: 0,
            to: 1,
            kind: 'event',
            label: 'write #20 + snapshot + task',
            note: '<strong>The snapshot goes with the tenth event</strong>, in the same statement: the next load starts from #20.',
          },
        ],
      },
    ],
  },

  'one-key': {
    lanes: [
      { name: '🦊 Fox' },
      { name: '🐼 Panda' },
      { name: 'Command executor', part: 'aggregate' },
      { name: 'Event store', part: 'store' },
    ],
    cases: [
      {
        name: 'ONE AT A TIME',
        outcome:
          '<strong>Panda’s command waits for Fox’s</strong>, sees Fox’s booking and is refused: no conflict, a plain rejection.',
        steps: [
          { from: 0, to: 2, kind: 'command', label: 'BookSeat B4', note: '<strong>Fox asks for seat B4.</strong>' },
          {
            from: 1,
            to: 2,
            kind: 'command',
            label: 'BookSeat B4',
            note: '<strong>Panda asks for the same seat</strong> a moment later.',
          },
          {
            at: 2,
            kind: 'decide',
            label: 'Fox’s turn',
            note: '<strong>Fox’s command holds the lock</strong> of the concert: it loads, decides and writes. Panda’s command waits in line; the commands of other concerts do not.',
          },
          { from: 2, to: 3, kind: 'event', label: 'write #8', note: '<strong>Fox’s booking</strong> is written.' },
          { from: 2, to: 0, kind: 'answer', label: '201 · #8', note: '<strong>Fox has the seat.</strong>' },
          {
            at: 2,
            kind: 'decide',
            label: 'Panda’s turn',
            note: '<strong>Panda’s command takes the lock</strong> and loads the state with Fox’s booking in it.',
          },
          {
            from: 2,
            to: 1,
            kind: 'rejected',
            label: '422 SeatTaken',
            note: '<strong>A rejection</strong>: the rules refuse, nothing is written and nothing is retried.',
          },
        ],
      },
      {
        name: 'TOO LONG A WAIT',
        outcome:
          '<strong>Panda’s command gives up after one second</strong>, with nothing loaded or written; a repeat under the same id is safe.',
        steps: [
          { from: 0, to: 2, kind: 'command', label: 'BookSeat B4', note: '<strong>Fox asks for seat B4.</strong>' },
          {
            from: 1,
            to: 2,
            kind: 'command',
            label: 'BookSeat B5',
            note: '<strong>Panda asks for another seat</strong> of the same concert, and waits for the lock.',
          },
          {
            at: 2,
            kind: 'decide',
            label: 'Fox’s turn',
            note: '<strong>Fox’s command holds the lock</strong> of the concert.',
          },
          {
            from: 2,
            to: 3,
            kind: 'wait',
            label: 'write #8 …',
            note: '<strong>The database is slow</strong>: the write of Fox’s booking takes seconds.',
          },
          {
            at: 2,
            kind: 'wait',
            label: 'Panda waits 1 s',
            note: '<strong>The limit of a wait</strong>: one second.',
          },
          {
            from: 2,
            to: 1,
            kind: 'answer',
            label: '503 unavailable',
            note: '<strong>Nothing was loaded or written.</strong> Panda repeats later, under the same command id.',
          },
        ],
      },
    ],
  },

  'two-processes': {
    lanes: [
      { name: 'Node A', part: 'aggregate' },
      { name: 'Node B', part: 'aggregate' },
      { name: 'Event store', part: 'store' },
    ],
    cases: [
      {
        name: 'ANOTHER SEAT',
        outcome: '<strong>Panda’s second attempt decides on the fresh state</strong>: both bookings stand, #8 and #9.',
        steps: [
          load(2, 0, 'load #1 … #7', '<strong>Node A</strong> runs Fox’s command for seat B4 and loads the concert.'),
          load(2, 1, 'load #1 … #7', '<strong>Node B</strong> runs Panda’s command for seat B5 and loads the same state.'),
          { from: 0, to: 2, kind: 'event', label: 'write #8 · B4', note: '<strong>Node A writes first.</strong>' },
          {
            from: 1,
            to: 2,
            kind: 'failed',
            label: 'write #8 · B5',
            note: '<strong>A conflict</strong>: #8 is taken. The statement writes nothing.',
          },
          { at: 1, kind: 'wait', label: 'pause 5 ms', note: '<strong>A short pause</strong> before the next attempt.' },
          load(2, 1, 'load #1 … #8', '<strong>The attempt starts over</strong>: Fox’s booking is in the state now.'),
          {
            from: 1,
            to: 2,
            kind: 'event',
            label: 'write #9 · B5',
            note: '<strong>Seat B5 is still free</strong>: the second attempt is accepted.',
          },
        ],
      },
      {
        name: 'THE SAME SEAT',
        outcome: '<strong>Panda’s second attempt sees Fox’s booking</strong>: the rules refuse, and nothing is written.',
        steps: [
          load(2, 0, 'load #1 … #7', '<strong>Node A</strong> runs Fox’s command for seat B4 and loads the concert.'),
          load(2, 1, 'load #1 … #7', '<strong>Node B</strong> runs Panda’s command for the same seat and loads the same state.'),
          { from: 0, to: 2, kind: 'event', label: 'write #8 · B4', note: '<strong>Node A writes first.</strong>' },
          {
            from: 1,
            to: 2,
            kind: 'failed',
            label: 'write #8 · B4',
            note: '<strong>A conflict</strong>: #8 is taken. The statement writes nothing.',
          },
          { at: 1, kind: 'wait', label: 'pause 5 ms', note: '<strong>A short pause</strong> before the next attempt.' },
          load(2, 1, 'load #1 … #8', '<strong>The attempt starts over</strong>: Fox’s booking is in the state now.'),
          {
            at: 1,
            kind: 'decide',
            label: 'decides SeatTaken',
            note: '<strong>The rules decide again</strong>, on the fresh state: seat B4 is Fox’s. Panda gets <code>422</code>.',
          },
        ],
      },
    ],
  },

  'crash-in-commit': {
    lanes: [{ name: 'Caller' }, { name: 'Command executor', part: 'aggregate' }, { name: 'Event store', part: 'store' }],
    cases: [
      {
        name: 'IT LANDED',
        outcome: '<strong>The repeat finds event #8</strong>: the seat is booked once, and the caller learns it.',
        steps: [
          { from: 0, to: 1, kind: 'command', label: 'BookSeat · id K', note: '<strong>A command and its id.</strong>' },
          { from: 1, to: 2, kind: 'event', label: 'write #8 · id K', note: '<strong>The write</strong> of the booking.' },
          { at: 2, kind: 'event', label: 'commits #8', note: '<strong>The database commits</strong> the event.' },
          {
            from: 2,
            to: 1,
            kind: 'failed',
            label: 'connection lost',
            note: '<strong>The answer is lost</strong> with the connection: nobody in the process knows whether #8 is in the journal.',
          },
          {
            from: 1,
            to: 0,
            kind: 'answer',
            label: '503 unavailable',
            note: '<strong>No retry, no guess.</strong> The executor answers unavailable and leaves the repeat to the caller.',
          },
          {
            from: 0,
            to: 1,
            kind: 'command',
            label: 'BookSeat · id K',
            note: '<strong>The caller repeats</strong>, under the same command id.',
          },
          load(2, 1, 'load #1 … #8', '<strong>Event #8 carries the id K.</strong>'),
          {
            from: 1,
            to: 0,
            kind: 'answer',
            label: '200 duplicate · #8',
            note: '<strong>The command was applied</strong> by the first write.',
          },
        ],
      },
      {
        name: 'IT DID NOT',
        outcome: '<strong>The repeat finds no trace</strong> of the first write: the booking is decided and written now.',
        steps: [
          { from: 0, to: 1, kind: 'command', label: 'BookSeat · id K', note: '<strong>A command and its id.</strong>' },
          { from: 1, to: 2, kind: 'event', label: 'write #8 · id K', note: '<strong>The write</strong> of the booking.' },
          {
            from: 2,
            to: 1,
            kind: 'failed',
            label: 'connection lost',
            note: '<strong>The answer is lost</strong> with the connection; this time the write rolled back with it.',
          },
          {
            from: 1,
            to: 0,
            kind: 'answer',
            label: '503 unavailable',
            note: '<strong>The same answer</strong>: the executor cannot tell the two cases apart.',
          },
          {
            from: 0,
            to: 1,
            kind: 'command',
            label: 'BookSeat · id K',
            note: '<strong>The caller repeats</strong>, under the same command id.',
          },
          load(2, 1, 'load #1 … #7', '<strong>No loaded event carries the id K</strong>: the command is new.'),
          { from: 1, to: 2, kind: 'event', label: 'write #8 · id K', note: '<strong>The booking is written</strong> now.' },
          { from: 1, to: 0, kind: 'answer', label: '201 accepted · #8', note: '<strong>The seat is booked.</strong>' },
        ],
      },
    ],
  },

  causation: {
    lanes: [
      { name: 'Caller' },
      { name: 'Concert', part: 'aggregate' },
      { name: 'Fan', part: 'aggregate' },
      { name: 'Event store', part: 'store' },
    ],
    cases: [
      {
        name: 'A BOOKING',
        outcome:
          '<strong>Both events name the chain K</strong>: the booking and the ticket in the ledger of the fan read back as one story.',
        steps: [
          {
            from: 0,
            to: 1,
            kind: 'command',
            label: 'BookSeat · id K',
            note: '<strong>A command from outside starts a chain</strong>: the id of its chain is its own id, K.',
          },
          {
            from: 1,
            to: 3,
            kind: 'event',
            label: 'SeatBooked · command K',
            note: '<strong>The event names its command and its chain</strong>, K and K, and the time of its commit.',
          },
          {
            from: 1,
            to: 3,
            kind: 'task',
            label: 'task T',
            note: '<strong>The task is written with the event.</strong> Its id T is derived from K, so every attempt plans the same T.',
          },
          {
            from: 3,
            to: 2,
            kind: 'command',
            label: 'RecordTicket · id T',
            note: '<strong>The command of the task</strong>, sent by its task handler, has the id of the task and continues the chain K.',
          },
          {
            from: 2,
            to: 3,
            kind: 'event',
            label: 'TicketRecorded · command T',
            note: '<strong>The event of the fan</strong> names its command T and the chain K.',
          },
        ],
      },
    ],
  },
  // DRAFT: the chapter Event versions.
  ...VERSION_SCENES,
} satisfies Record<string, Scene>
