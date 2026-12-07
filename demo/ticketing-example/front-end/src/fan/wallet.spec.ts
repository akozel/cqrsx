import { describe, expect, it } from 'vitest'
import { spentCents, ticketsOf, type WalletDoc } from './wallet'

const WALLET: WalletDoc = {
  fan_id: 'dino',
  last_sequence: 4,
  view: {
    tickets: {
      '01a2491d-19e2-751d-93d7-bcea9913edf2': {
        concert_id: 'metallica',
        seat: 'E5',
        price: 50,
        state: 'cancelled',
      },
      '01a2491d-19e2-751d-93d7-bcebca934666': {
        concert_id: 'metallica',
        seat: 'A1',
        price: 120,
        state: 'active',
      },
      '01a2491d-19e2-751d-93d7-bcecf0000000': {
        concert_id: 'metallica',
        seat: 'D1',
        price_cents: 5_090,
        state: 'active',
      },
    },
    active: 2,
    spent: 170,
  },
}

describe('a wallet', () => {
  it('lists the active tickets first, the newest booking first, with prices in cents', () => {
    expect(ticketsOf(WALLET).map((ticket) => [ticket.seat, ticket.priceCents, ticket.active])).toEqual([
      ['D1', 5_090, true],
      ['A1', 12_000, true],
      ['E5', 5_000, false],
    ])
    expect(ticketsOf(null)).toEqual([])
  })

  it('reads the sum spent of both releases in cents', () => {
    expect(spentCents(WALLET)).toBe(17_000)
    expect(spentCents({ ...WALLET, view: { ...WALLET.view, spent_cents: 17_090 } })).toBe(17_090)
    expect(spentCents(null)).toBe(0)
  })
})
