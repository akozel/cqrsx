// A fan's wallet: the document `GET /api/fans/{fan_id}/wallet` answers.
import { getJson } from '@/shared/http'
import { cents } from '@/shared/money'

export interface TicketEntry {
  concert_id: string
  seat: string
  /** Whole euros: a ticket of release 1 that no event has touched since. */
  price?: number
  price_cents?: number
  state: 'active' | 'cancelled'
}

export interface WalletDoc {
  fan_id: string
  /** The number of the last event of the fan's ledger the wallet holds. */
  last_sequence: number
  view: {
    /** By booking id. */
    tickets: Record<string, TicketEntry>
    active: number
    spent?: number
    spent_cents?: number
  }
}

/** The wallet of `fanId`, or `null` while the fan has no ticket. */
export function getWallet(fanId: string): Promise<WalletDoc | null> {
  return getJson<WalletDoc>(`/api/fans/${encodeURIComponent(fanId)}/wallet`)
}

export interface Ticket {
  bookingId: string
  concertId: string
  seat: string
  priceCents: number
  active: boolean
}

/** The tickets of a wallet: the active ones first, the newest booking first within each kind (a booking id is a
 * UUID of version 7, so its text sorts by time). */
export function ticketsOf(wallet: WalletDoc | null): Ticket[] {
  const tickets = Object.entries(wallet?.view.tickets ?? {}).map(([bookingId, entry]) => ({
    bookingId,
    concertId: entry.concert_id,
    seat: entry.seat,
    priceCents: cents(entry.price_cents, entry.price),
    active: entry.state === 'active',
  }))
  return tickets.sort((a, b) => Number(b.active) - Number(a.active) || b.bookingId.localeCompare(a.bookingId))
}

/** The sum spent on the active tickets, in cents. */
export function spentCents(wallet: WalletDoc | null): number {
  return cents(wallet?.view.spent_cents, wallet?.view.spent)
}
