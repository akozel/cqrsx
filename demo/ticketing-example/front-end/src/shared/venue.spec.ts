import { describe, expect, it } from 'vitest'
import { HALL } from './venue'

describe('the hall', () => {
  it('has five rows of eight seats at the prices of the rows', () => {
    expect(HALL.map((row) => row.row).join('')).toBe('ABCDE')
    expect(HALL.every((row) => row.seats.length === 8)).toBe(true)
    expect(HALL.map((row) => row.priceCents)).toEqual([12_000, 8_000, 8_000, 5_090, 5_090])
    expect(HALL[1]?.seats[3]).toEqual({ id: 'B4', number: 4, priceCents: 8_000 })
  })
})
