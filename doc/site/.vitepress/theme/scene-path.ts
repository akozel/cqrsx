// The path shown over the code of a scene. A file of the example is named from the example's own root, the sources
// from `src`: `/concert/domain/events/seat_booked.rs`, `/tests/samples.rs`; a file of the library keeps its path in the
// repository.
const EXAMPLE = 'demo/ticketing-example/back-end'

export function shownPath(file: string): string {
  if (file.startsWith(`${EXAMPLE}/src/`)) return file.slice(`${EXAMPLE}/src`.length)
  if (file.startsWith(`${EXAMPLE}/`)) return file.slice(EXAMPLE.length)
  return file
}
