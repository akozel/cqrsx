import { describe, expect, it } from 'vitest'
import { concertIdOf, formatDate, paidCents, revenueCents, seatState, type HallDoc } from './concert'

/** The hall release 1 left, in whole euros, after one booking of release 2 touched nothing of it. */
const RELEASE_1: HallDoc = {
  concert_id: 'metallica',
  last_sequence: 11,
  view: {
    artist: 'Metallica',
    date: '2027-06-12',
    capacity: 40,
    seats: { A1: { fan_id: 'dino', price: 120 }, D1: { fan_id: 'fox', price_cents: 5_090 } },
    sold: 2,
    revenue: 240,
  },
}

describe('a concert', () => {
  it('is announced under an id made of its artist and its date', () => {
    expect(concertIdOf('Arctic Monkeys', '2027-03-14')).toBe('arctic-monkeys-2027-03-14')
    expect(concertIdOf('  AC/DC!  ', '2027-03-14')).toBe('ac-dc-2027-03-14')
    expect(concertIdOf('Кино', '2027-03-14')).toBe('concert-2027-03-14')
    const long = concertIdOf('a'.repeat(50) + ' ' + 'b'.repeat(50), '2027-03-14')
    expect(long).toMatch(/^[a-z0-9-]{1,64}$/)
    expect(long.endsWith('-2027-03-14')).toBe(true)
  })

  it('shows a seat as free, mine or taken', () => {
    expect(seatState(RELEASE_1, 'B4', 'fox')).toBe('free')
    expect(seatState(RELEASE_1, 'D1', 'fox')).toBe('mine')
    expect(seatState(RELEASE_1, 'D1', 'panda')).toBe('taken')
    expect(seatState(null, 'D1', 'fox')).toBe('free')
  })

  it('reads the prices of both releases in cents', () => {
    expect(paidCents(RELEASE_1.view.seats.A1!)).toBe(12_000)
    expect(paidCents(RELEASE_1.view.seats.D1!)).toBe(5_090)
    expect(revenueCents(RELEASE_1)).toBe(24_000)
    expect(revenueCents({ ...RELEASE_1, view: { ...RELEASE_1.view, revenue_cents: 29_090 } })).toBe(29_090)
  })

  it('writes its date for a reader', () => {
    expect(formatDate('2027-06-12')).toBe('12 Jun 2027')
    expect(formatDate(null)).toBe('')
  })
})
