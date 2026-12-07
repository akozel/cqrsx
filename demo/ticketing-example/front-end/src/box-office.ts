// The screen of the box office: who the visitor is, the concerts, the hall on the screen and the
// visitor's wallet. The screen checks no rule of the box office: every click becomes a command, the
// aggregate is the judge, and what the screen shows is read back from the views.
import { computed, reactive, ref } from 'vue'
import {
  concertIdOf,
  getHall,
  listConcerts,
  newCommandId,
  sendCommand,
  type CommandAnswer,
  type ConcertCommand,
  type ConcertSummary,
  type HallDoc,
} from '@/concert/concert'
import { actorOf, type Fan } from '@/fan/fans'
import { getWallet, type WalletDoc } from '@/fan/wallet'

/** The four requests of the screen. */
export interface BoxOfficeApi {
  concerts(): Promise<ConcertSummary[]>
  hall(concertId: string): Promise<HallDoc | null>
  wallet(fanId: string): Promise<WalletDoc | null>
  command(concertId: string, command: ConcertCommand, commandId: string): Promise<CommandAnswer>
}

const HTTP: BoxOfficeApi = { concerts: listConcerts, hall: getHall, wallet: getWallet, command: sendCommand }

/** What the visitor chose before the page was loaded. */
export interface Session {
  fanId?: string | null
  concertId?: string | null
}

export interface Notice {
  id: number
  /** `done`: the command is applied; `refused`: a rule of the box office said no; `failed`: nobody answered. */
  kind: 'done' | 'refused' | 'failed'
  text: string
}

// A view follows the journal a moment after the command is accepted. The hall is read again until it holds the event
// of the command; the wallet follows two tasks later and is read until it moves.
const HALL_STEP_MS = 150
const HALL_WAIT_MS = 5_000
const WALLET_STEP_MS = 250
const WALLET_WAIT_MS = 3_000
/** The pause before the one repeat of a command whose request failed on the network. */
const RETRY_PAUSE_MS = 300
const NOTICE_MS = { done: 3_500, refused: 6_000, failed: 6_000 }
const SHAKE_MS = 500

const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms))

/** `seat D1 is already taken` → `Seat D1 is already taken.` */
function sentence(text: string): string {
  const capitalised = text.charAt(0).toUpperCase() + text.slice(1)
  return /[.!?]$/.test(capitalised) ? capitalised : `${capitalised}.`
}

export function seatKey(concertId: string, seat: string): string {
  return `${concertId}:${seat}`
}

export function createBoxOffice(api: BoxOfficeApi, session: Session = {}) {
  const fan = ref<Fan>(actorOf(session.fanId ?? null))
  const concertId = ref<string | null>(session.concertId || null)
  const concerts = ref<ConcertSummary[]>([])
  const halls = ref<Record<string, HallDoc | null>>({})
  const wallets = ref<Record<string, WalletDoc | null>>({})
  /** Whether the last reading was answered. */
  const online = ref(true)
  const loaded = ref(false)
  /** The seats (`seatKey`) with a command on its way or not yet in the hall. */
  const pending = ref<string[]>([])
  /** The seat (`seatKey`) of the command a rule has just refused. */
  const refused = ref<string | null>(null)
  const notices = ref<Notice[]>([])
  let lastReading = 0
  let shownReading = 0
  let commandsInFlight = 0
  let lastNotice = 0

  const hall = computed(() => (concertId.value ? (halls.value[concertId.value] ?? null) : null))
  const wallet = computed(() => wallets.value[fan.value.id] ?? null)

  /** Reads the concerts, the hall of `id` and the wallet of `fanId`. A reading older than the one on the screen is
   * dropped, so two overlapping readings never move the screen back. */
  async function read(id: string | null, fanId: string): Promise<void> {
    const reading = ++lastReading
    try {
      const [list, hallDoc, walletDoc] = await Promise.all([
        api.concerts(),
        id ? api.hall(id) : null,
        api.wallet(fanId),
      ])
      online.value = true
      if (reading < shownReading) return
      shownReading = reading
      concerts.value = list
      if (id) halls.value = { ...halls.value, [id]: hallDoc }
      wallets.value = { ...wallets.value, [fanId]: walletDoc }
      // No concert is chosen, or the chosen one does not exist (a stale link, databases started anew): the first
      // concert takes the screen. A concert being announced is not in the list yet, so a command in flight waits.
      const missing = !list.some((concert) => concert.concert_id === id)
      if (missing && commandsInFlight === 0 && concertId.value === id) {
        const first = list[0]?.concert_id ?? null
        concertId.value = first
        if (first) await read(first, fanId)
      }
    } catch {
      online.value = false
    } finally {
      loaded.value = true
    }
  }

  function refresh(): Promise<void> {
    return read(concertId.value, fan.value.id)
  }

  function notify(kind: Notice['kind'], text: string) {
    const id = ++lastNotice
    notices.value = [...notices.value.slice(-3), { id, kind, text }]
    void pause(NOTICE_MS[kind]).then(() => dismiss(id))
  }

  function dismiss(id: number) {
    notices.value = notices.value.filter((notice) => notice.id !== id)
  }

  /** The command under a new id; after a network error once more under the same id, so that a command that did
   * reach the box office is not applied twice. */
  async function deliver(id: string, command: ConcertCommand): Promise<CommandAnswer> {
    const commandId = newCommandId()
    try {
      return await api.command(id, command, commandId)
    } catch {
      await pause(RETRY_PAUSE_MS)
      try {
        return await api.command(id, command, commandId)
      } catch {
        return { status: 0, outcome: 'unavailable' }
      }
    }
  }

  /** Reads until the hall of `id` holds the event number `sequence`, or gives up: the next reading shows it. */
  async function untilHallHolds(id: string, sequence: number, fanId: string) {
    for (let waited = 0; ; waited += HALL_STEP_MS) {
      await read(id, fanId)
      if ((halls.value[id]?.last_sequence ?? 0) >= sequence || waited >= HALL_WAIT_MS) return
      await pause(HALL_STEP_MS)
    }
  }

  /** Reads until the wallet of `fanId` is no longer at the event number `before`, or gives up. */
  async function untilWalletMoves(fanId: string, before: number) {
    for (let waited = 0; waited < WALLET_WAIT_MS; waited += WALLET_STEP_MS) {
      await pause(WALLET_STEP_MS)
      await read(concertId.value, fanId)
      if ((wallets.value[fanId]?.last_sequence ?? 0) !== before) return
    }
  }

  /** Sends one command and waits until the screen shows what became of it. `seat` is the seat it is about, `done`
   * what to say when it is applied. Answers whether it is applied. */
  async function send(
    id: string,
    command: ConcertCommand,
    seat: string | null,
    done: string,
  ): Promise<boolean> {
    const key = seat ? seatKey(id, seat) : null
    if (key && pending.value.includes(key)) return false
    if (key) pending.value = [...pending.value, key]
    const fanId = fan.value.id
    const ledger = wallets.value[fanId]?.last_sequence ?? 0
    commandsInFlight += 1
    try {
      const answer = await deliver(id, command)
      // A duplicate is a command that was applied: the same id reached the box office before.
      if (answer.outcome === 'accepted' || answer.outcome === 'duplicate') {
        await untilHallHolds(id, answer.sequence ?? 0, fanId)
        notify('done', done)
        if (seat) void untilWalletMoves(fanId, ledger)
        return true
      }
      if (answer.outcome === 'rejected') {
        refused.value = key
        void pause(SHAKE_MS).then(() => {
          if (refused.value === key) refused.value = null
        })
        notify('refused', sentence(answer.error?.message ?? 'the box office refused'))
      } else if (answer.status === 0 || answer.status >= 500) {
        notify('failed', 'The box office did not answer. Try again.')
      } else {
        notify('failed', sentence(answer.error?.message ?? `the command was not applied: ${answer.outcome}`))
      }
      // Nothing was written, but the screen may be behind the journal the aggregate judged by.
      await read(concertId.value, fanId)
      return false
    } finally {
      commandsInFlight -= 1
      if (key) pending.value = pending.value.filter((other) => other !== key)
    }
  }

  /** The visitor becomes `actor`. */
  function become(actor: Fan) {
    fan.value = actor
    void refresh()
  }

  /** The concert `id` takes the screen. */
  function open(id: string) {
    concertId.value = id
    void refresh()
  }

  /** `AnnounceConcert`: the organiser opens a concert for booking; once announced, it takes the screen. */
  async function announceConcert(artist: string, city: string, date: string): Promise<boolean> {
    const id = concertIdOf(artist, date)
    const command: ConcertCommand = { type: 'AnnounceConcert', artist, city, date }
    const announced = await send(id, command, null, `${artist.trim()} is announced.`)
    if (announced) open(id)
    return announced
  }

  /** `BookSeat`: the visitor asks for `seat` of the concert on the screen, free or not. */
  async function bookSeat(seat: string): Promise<boolean> {
    if (!concertId.value) return false
    const { id, name } = fan.value
    const command: ConcertCommand = { type: 'BookSeat', seat, fan_id: id, fan_name: name }
    return send(concertId.value, command, seat, `Seat ${seat} is ${name}'s.`)
  }

  /** `CancelBooking`: the visitor gives `seat` of the concert `id` back. */
  async function cancelBooking(id: string, seat: string): Promise<boolean> {
    const command: ConcertCommand = { type: 'CancelBooking', seat, fan_id: fan.value.id }
    return send(id, command, seat, `${fan.value.name} gave seat ${seat} back.`)
  }

  function isPending(id: string, seat: string): boolean {
    return pending.value.includes(seatKey(id, seat))
  }

  return reactive({
    fan,
    concertId,
    concerts,
    hall,
    wallet,
    online,
    loaded,
    refused,
    notices,
    refresh,
    become,
    open,
    announceConcert,
    bookSeat,
    cancelBooking,
    isPending,
    dismiss,
  })
}

export type BoxOffice = ReturnType<typeof createBoxOffice>

const FAN_KEY = 'box-office.fan'
let office: BoxOffice | undefined

/** The one box office of the page. It starts with the fan of the last visit and the concert of the link
 * (`#metallica`). */
export function useBoxOffice(): BoxOffice {
  office ??= createBoxOffice(HTTP, {
    fanId: localStorage.getItem(FAN_KEY),
    concertId: decodeURIComponent(location.hash.slice(1)),
  })
  return office
}

/** Keeps the fan for the next visit. */
export function rememberFan(fanId: string) {
  localStorage.setItem(FAN_KEY, fanId)
}
