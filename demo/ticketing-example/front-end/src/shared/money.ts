// Money is cents. A document of release 1 that no event has touched since still holds whole euros.

/** The amount in cents: the field in cents where the document has it, the field in euros otherwise. */
export function cents(inCents: number | undefined, inEuros: number | undefined): number {
  return inCents ?? (inEuros ?? 0) * 100
}

const EUROS = new Intl.NumberFormat('en-IE', { style: 'currency', currency: 'EUR' })

/** `5090` → `€50.90`. */
export function formatCents(amount: number): string {
  return EUROS.format(amount / 100)
}
