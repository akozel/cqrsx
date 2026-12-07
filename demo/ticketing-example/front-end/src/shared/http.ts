// JSON over the origin of the page: the dev server proxies `/api` to the box office.

/** An answer that is neither a success nor "no such document". */
export class HttpError extends Error {
  constructor(
    public status: number,
    public body: unknown,
  ) {
    super(`HTTP ${status}`)
  }
}

/** The document at `url`, or `null` when there is none (`404`). */
export async function getJson<T>(url: string): Promise<T | null> {
  const response = await fetch(url, { headers: { accept: 'application/json' } })
  if (response.status === 404) return null
  const body = await response.json().catch(() => null)
  if (!response.ok) throw new HttpError(response.status, body)
  return body as T
}

/** The status and the body of the answer, whatever the status: the caller reads the outcome from both. */
export async function postJson<T>(
  url: string,
  payload: unknown,
  headers: Record<string, string>,
): Promise<{ status: number; body: T | null }> {
  const response = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', accept: 'application/json', ...headers },
    body: JSON.stringify(payload),
  })
  const body = (await response.json().catch(() => null)) as T | null
  return { status: response.status, body }
}
