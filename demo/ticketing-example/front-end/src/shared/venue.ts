// The hall every concert plays in, as `src/shared/domain/venue.rs` has it: rows A–E, 8 seats each, and
// a seat costs what its row costs today. The price a fan paid comes from the documents, never from
// here.

export interface Seat {
  /** `B4`. */
  id: string
  number: number
  priceCents: number
}

export interface Row {
  row: string
  priceCents: number
  seats: Seat[]
}

const SEATS_PER_ROW = 8
const ROW_PRICES: [row: string, priceCents: number][] = [
  ['A', 12_000],
  ['B', 8_000],
  ['C', 8_000],
  ['D', 5_090],
  ['E', 5_090],
]

export const HALL: Row[] = ROW_PRICES.map(([row, priceCents]) => ({
  row,
  priceCents,
  seats: Array.from({ length: SEATS_PER_ROW }, (_, index) => ({
    id: `${row}${index + 1}`,
    number: index + 1,
    priceCents,
  })),
}))
