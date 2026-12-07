// The fans. Fox and Panda are the two a visitor can be; any other fan (Dino of release 1, a fan of
// a curl request) only shows up in a seat.

export interface Fan {
  id: string
  name: string
  avatar: string
}

export const ACTORS: [Fan, ...Fan[]] = [
  { id: 'fox', name: 'Fox', avatar: '🦊' },
  { id: 'panda', name: 'Panda', avatar: '🐼' },
]

const KNOWN: Fan[] = [...ACTORS, { id: 'dino', name: 'Dino', avatar: '🦖' }]

/** The fan `id`: one of the known, or a stranger named by the id. */
export function fanOf(id: string): Fan {
  return KNOWN.find((fan) => fan.id === id) ?? { id, name: id, avatar: '👤' }
}

/** The actor `id`, or the first actor for any other id. */
export function actorOf(id: string | null): Fan {
  return ACTORS.find((fan) => fan.id === id) ?? ACTORS[0]
}
