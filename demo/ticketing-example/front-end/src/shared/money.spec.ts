import { describe, expect, it } from 'vitest'
import { cents, formatCents } from './money'

describe('money', () => {
  it('takes the field in cents where a document has it and the field in euros otherwise', () => {
    expect(cents(5_090, undefined)).toBe(5_090)
    expect(cents(undefined, 120)).toBe(12_000)
    expect(cents(0, 120)).toBe(0)
    expect(cents(undefined, undefined)).toBe(0)
  })

  it('writes cents as euros', () => {
    expect(formatCents(5_090)).toBe('€50.90')
    expect(formatCents(12_000)).toBe('€120.00')
  })
})
