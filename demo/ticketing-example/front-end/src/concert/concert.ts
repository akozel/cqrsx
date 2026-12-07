// The box office over HTTP: the three commands of a concert, the list of the concerts and the hall
// of each.
import { getJson, postJson } from '@/shared/http'
import { cents } from '@/shared/money'

/** A line of `GET /api/concerts`. */
export interface ConcertSummary {
  concert_id: string
  artist: string
  date: string | null
  capacity: number
  sold: number
}

export interface SeatEntry {
  fan_id: string
  /** Whole euros: a seat of release 1 that no event has touched since. */
  price?: number
  price_cents?: number
}

/** The hall of a concert: the document `GET /api/concerts/{concert_id}` answers. */
export interface HallDoc {
  concert_id: string
  /** The number of the last event of the concert the hall holds. */
  last_sequence: number
  view: {
    artist: string
    date: string | null
    capacity: number
    /** Only the seats somebody holds. */
    seats: Record<string, SeatEntry>
    sold: number
    revenue?: number
    revenue_cents?: number
  }
}

/** The body of `POST /api/concerts/{concert_id}/commands`. */
export type ConcertCommand =
  | { type: 'AnnounceConcert'; artist: string; city: string; date: string }
  | { type: 'BookSeat'; seat: string; fan_id: string; fan_name: string }
  | { type: 'CancelBooking'; seat: string; fan_id: string }

/** What became of a command: `accepted` (201) and `duplicate` (200) mean it is applied, `rejected` (422) that a
 * rule refused it; after `conflict` (409), `unavailable` (503) and `invalid` (400) nothing is known to be written. */
export interface CommandAnswer {
  status: number
  outcome: string
  command_id?: string
  /** The number of the command's event in the history of its concert. */
  sequence?: number | null
  error?: { code: string; params: Record<string, unknown>; message: string }
}

export function listConcerts(): Promise<ConcertSummary[]> {
  return getJson<ConcertSummary[]>('/api/concerts').then((concerts) => concerts ?? [])
}

/** The hall of `concertId`, or `null` while the concert is not announced or its hall is not written yet. */
export function getHall(concertId: string): Promise<HallDoc | null> {
  return getJson<HallDoc>(`/api/concerts/${encodeURIComponent(concertId)}`)
}

/** One command under the id `commandId` (a UUID): the same id again is the same command, applied once. */
export async function sendCommand(
  concertId: string,
  command: ConcertCommand,
  commandId: string,
): Promise<CommandAnswer> {
  const url = `/api/concerts/${encodeURIComponent(concertId)}/commands`
  const { status, body } = await postJson<Partial<CommandAnswer>>(url, command, {
    'Idempotency-Key': commandId,
  })
  return { outcome: 'unavailable', ...body, status }
}

/** A version 4 UUID: `crypto.randomUUID()` exists only in a secure context (HTTPS, localhost), `getRandomValues`
 * everywhere. */
export function newCommandId(): string {
  if (typeof crypto.randomUUID === 'function') return crypto.randomUUID()
  const bytes = crypto.getRandomValues(new Uint8Array(16))
  bytes[6] = (bytes[6]! & 0x0f) | 0x40
  bytes[8] = (bytes[8]! & 0x3f) | 0x80
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('')
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

/** The id a concert is announced under, `<artist>-<date>` in the letters an id allows (`[a-z0-9-]{1,64}`):
 * `Arctic Monkeys` on `2027-03-14` → `arctic-monkeys-2027-03-14`. */
export function concertIdOf(artist: string, date: string): string {
  const slug = artist
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
  const name = (slug || 'concert').slice(0, 64 - date.length - 1).replace(/-+$/, '')
  return `${name}-${date}`
}

/** How a seat looks to `fanId`: `free`, `mine`, or `taken` by somebody else. */
export type SeatState = 'free' | 'mine' | 'taken'

export function seatState(hall: HallDoc | null, seat: string, fanId: string): SeatState {
  const entry = hall?.view.seats[seat]
  if (!entry) return 'free'
  return entry.fan_id === fanId ? 'mine' : 'taken'
}

/** The price paid for a taken seat, in cents. */
export function paidCents(entry: SeatEntry): number {
  return cents(entry.price_cents, entry.price)
}

/** The takings of a hall, in cents. */
export function revenueCents(hall: HallDoc): number {
  return cents(hall.view.revenue_cents, hall.view.revenue)
}

const DAY = new Intl.DateTimeFormat('en-GB', {
  day: 'numeric',
  month: 'short',
  year: 'numeric',
  timeZone: 'UTC',
})

/** `2027-06-12` → `12 Jun 2027`; an empty text without a date. */
export function formatDate(date: string | null): string {
  if (!date) return ''
  const day = new Date(`${date}T00:00:00Z`)
  return Number.isNaN(day.getTime()) ? date : DAY.format(day)
}
