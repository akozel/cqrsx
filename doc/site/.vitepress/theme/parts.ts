// The parts of the engine as the figures name them: the term, an example from the box office, what the part is in one
// sentence, and its colour. The colour of a part is its role on the map of the engine: the write side in the colours of
// command, aggregate and event, the read side sky, the tasks plum, the journal and the query neutral. Every figure that
// names a part takes it from here, so a part reads the same on every page.
export type PartId =
  | 'command'
  | 'aggregate'
  | 'event'
  | 'store'
  | 'projection'
  | 'view'
  | 'query'
  | 'reaction'
  | 'task'
  | 'handler'

export type Part = { term: string; example: string; essence: string; tone: string }

export const PARTS: Record<PartId, Part> = {
  command: {
    term: 'Command',
    example: 'BookSeat',
    essence: 'asks one aggregate for a change, in the words of the business; the aggregate may refuse it.',
    tone: '#d97706',
  },
  aggregate: {
    term: 'Aggregate',
    example: 'Concert',
    essence: 'the only judge of its changes: the aggregate checks its rules and answers one event or a refusal.',
    tone: '#6366f1',
  },
  event: {
    term: 'Event',
    example: 'SeatBooked',
    essence: 'a fact the aggregate accepted: written once and never changed.',
    tone: '#16a34a',
  },
  store: {
    term: 'Event store',
    example: 'the journal',
    essence: 'the journal of all events, in order: the source of truth.',
    tone: '#64748b',
  },
  projection: {
    term: 'Projection',
    example: 'concert_halls',
    essence: 'follows the journal and applies every new event to its view.',
    tone: '#0284c7',
  },
  view: {
    term: 'View',
    example: 'ConcertHallView',
    essence: 'a document in the shape one screen wants, folded from the events of one aggregate.',
    tone: '#0284c7',
  },
  query: {
    term: 'Query',
    example: 'the hall',
    essence: 'reads a view and changes nothing.',
    tone: '#64748b',
  },
  reaction: {
    term: 'Reaction',
    example: 'Concert',
    essence: 'names the tasks that follow an event; the tasks are written together with the event.',
    tone: '#a3366f',
  },
  task: {
    term: 'Task',
    example: 'record_ticket',
    essence: 'work that must happen after an event, stored with the event and tried again until the work is done.',
    tone: '#a3366f',
  },
  handler: {
    term: 'Task handler',
    example: 'record_ticket',
    essence: 'does the work of one type of task, one command or one effect, and answers done, retry or fail.',
    tone: '#a3366f',
  },
}
