import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createBoxOffice, type BoxOfficeApi } from './box-office'
import type { CommandAnswer, ConcertCommand, HallDoc } from './concert/concert'
import type { WalletDoc } from './fan/wallet'

const CONCERT = 'radiohead-2026-11-21'

/** A box office in memory. Its hall follows a command `lag` readings later, as a view follows the journal. */
function fakeApi(lag = 0) {
  const seats: Record<string, { fan_id: string; price_cents: number }> = {}
  let sequence = 1
  let shown: HallDoc = hall()
  let behind = 0
  const sent: { command: ConcertCommand; commandId: string }[] = []
  /** The id of every request of a command, the ones lost on the network too. */
  const attempts: string[] = []
  let failures = 0

  function hall(): HallDoc {
    const view = { artist: 'Radiohead', date: '2026-11-21', capacity: 40, seats: { ...seats }, sold: 0 }
    return {
      concert_id: CONCERT,
      last_sequence: sequence,
      view: { ...view, sold: Object.keys(seats).length },
    }
  }

  const api: BoxOfficeApi = {
    concerts: async () => [
      { concert_id: CONCERT, artist: 'Radiohead', date: '2026-11-21', capacity: 40, sold: 0 },
    ],
    hall: async (id) => {
      if (id !== CONCERT) return null
      if (behind > 0) behind -= 1
      else shown = hall()
      return shown
    },
    wallet: async (): Promise<WalletDoc | null> => null,
    command: async (_, command, commandId): Promise<CommandAnswer> => {
      attempts.push(commandId)
      if (failures > 0) {
        failures -= 1
        throw new TypeError('network')
      }
      sent.push({ command, commandId })
      if (command.type !== 'BookSeat') return { status: 400, outcome: 'invalid' }
      if (seats[command.seat]) {
        const message = `seat ${command.seat} is already taken`
        return { status: 422, outcome: 'rejected', error: { code: 'seat_taken', params: {}, message } }
      }
      seats[command.seat] = { fan_id: command.fan_id, price_cents: 8_000 }
      sequence += 1
      behind = lag
      return { status: 201, outcome: 'accepted', command_id: commandId, sequence }
    },
  }
  return { api, sent, attempts, failNext: (times: number) => (failures = times) }
}

describe('the screen of the box office', () => {
  beforeEach(() => vi.useFakeTimers())
  afterEach(() => vi.useRealTimers())

  it('opens the first concert when none is chosen or the chosen one does not exist', async () => {
    for (const concertId of [null, 'gone-2020-01-01']) {
      const office = createBoxOffice(fakeApi().api, { concertId })
      await office.refresh()
      expect(office.concertId).toBe(CONCERT)
      expect(office.hall?.view.artist).toBe('Radiohead')
      expect(office.online).toBe(true)
    }
  })

  it('keeps a booked seat waiting until the hall holds the event of the command', async () => {
    const { api } = fakeApi(3)
    const office = createBoxOffice(api, { concertId: CONCERT, fanId: 'panda' })
    await office.refresh()

    const booked = office.bookSeat('B4')
    await vi.advanceTimersByTimeAsync(200)
    expect(office.isPending(CONCERT, 'B4')).toBe(true)
    expect(office.hall?.view.seats.B4).toBeUndefined()

    await vi.advanceTimersByTimeAsync(1_000)
    expect(await booked).toBe(true)
    expect(office.isPending(CONCERT, 'B4')).toBe(false)
    expect(office.hall?.view.seats.B4?.fan_id).toBe('panda')
    expect(office.notices.map((notice) => [notice.kind, notice.text])).toEqual([
      ['done', "Seat B4 is Panda's."],
    ])
  })

  it('says in the words of the box office why a rule refused a command', async () => {
    const { api } = fakeApi()
    const office = createBoxOffice(api, { concertId: CONCERT })
    await office.refresh()
    await office.bookSeat('B4')

    office.become({ id: 'panda', name: 'Panda', avatar: '🐼' })
    expect(await office.bookSeat('B4')).toBe(false)
    expect(office.notices.at(-1)).toMatchObject({ kind: 'refused', text: 'Seat B4 is already taken.' })
    expect(office.hall?.view.seats.B4?.fan_id).toBe('fox')
    expect(office.isPending(CONCERT, 'B4')).toBe(false)
  })

  it('repeats a command once under the same id when the network fails', async () => {
    const { api, sent, attempts, failNext } = fakeApi()
    const office = createBoxOffice(api, { concertId: CONCERT })
    await office.refresh()

    failNext(1)
    const booked = office.bookSeat('B4')
    await vi.advanceTimersByTimeAsync(1_000)
    expect(await booked).toBe(true)
    expect(sent).toHaveLength(1)
    expect(attempts).toEqual([sent[0]?.commandId, sent[0]?.commandId])

    failNext(2)
    const lost = office.bookSeat('C1')
    await vi.advanceTimersByTimeAsync(1_000)
    expect(await lost).toBe(false)
    expect(office.notices.at(-1)?.kind).toBe('failed')
    expect(sent).toHaveLength(1)
    expect(attempts).toHaveLength(4)
  })

  it('goes offline when a reading fails and back online with the next', async () => {
    const { api } = fakeApi()
    const concerts = api.concerts
    const office = createBoxOffice(api, { concertId: CONCERT })
    api.concerts = async () => {
      throw new TypeError('network')
    }
    await office.refresh()
    expect(office.online).toBe(false)
    api.concerts = concerts
    await office.refresh()
    expect(office.online).toBe(true)
  })
})
