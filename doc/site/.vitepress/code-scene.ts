// Code scenes: a fragment of a real source file with its important blocks marked, each with a note.
//
//     ```scene demo/ticketing-example/back-end/src/concert/domain/commands/book_seat.rs
//     @show impl Decide<Concert> for BookSeat
//
//     @line fn decide(
//     The note of the first block: why it is marked, inline markdown.
//
//     @block if concert.info().is_none() .. if concert.tickets_of(
//     The note of the second block.
//     ```
//
// The path starts at the repository's root. A fragment and a block are addressed by a text of the source, never by line
// numbers or by markers in it. A text the source no longer has fails the build, so a scene cannot point at code that
// has changed under it.
//
// What the scene shows, each directive by the line with its text: `@show` takes the item or statement that starts
// there, with the attributes above it; `@lines` takes that line alone; `@fold` takes the statement that starts there
// without its body. A text under one of these directives is a comment the scene adds to the code: above the fragment
// for `@show` and `@lines` (where the fragment stands), in the place of the body for `@fold` (what the body is about).
// Several of them follow one another in the order of the file, and none shows the whole file.
//
// How it shows it. Doc comments are left out: the page explains. A derive list keeps the derives of cqrsx and folds
// the rest: `#[derive(Events, …)]`; a list without one of them is left out. What is skipped inside a body is shown as
// a break: an empty line the theme draws hatched, not a comment of the code (a fold is the one cut with words: its
// comment stays a comment). What is skipped between two whole items of the file is a blank line. A statement is never
// left open: a shown line that begins one brings the lines that end it, `}` for `impl … {`, `) -> T {` and `}` for
// `fn f(`, the last call for the first line of a chain; a fragment that still leaves a bracket without its pair (the
// middle of a statement, shown without its first line) fails the build.
//
// What is marked, inside what is shown: `@block` takes the statement that starts on the line, with its body; `@line`
// takes that line alone; either may name its colour, `@block:green` (light blue and light orange in turn otherwise).
// In `@lines`, `@line` and `@block`, `a .. b` runs from the line of `a` through `b`.
//
// The fragment goes through the page's own highlighter as a `rust` block; `sceneTransformer` marks every line with the
// blocks it belongs to and every break as one, and the `CodeScene` component of the theme marks the blocks and shows
// their notes.
//
// A diff scene shows one fragment twice, side by side: what the release before had, and what the file has now.
//
//     ```scene-diff demo/ticketing-example/back-end/src/concert/domain/aggregate.rs
//     @show pub struct Booking
//     @lines #[aggregate(name = "Concert", version = 2)]
//
//     @was pub price_cents: u64,
//     pub price: u32,
//
//     @was #[aggregate(name = "Concert", version = 2)]
//     #[aggregate(name = "Concert", version = 1)]
//     ```
//
// `@show`, `@lines` and `@fold` say what is shown, as in a scene. `@added` names a line of the file (or `a .. b`)
// that the release before did not have. `@was` names a line that took the place of other code: the lines under the
// directive are that code. They are the only code of the site that no file holds, because the tree keeps one release;
// the new side still comes from the file, and fails the build when the file changes under it. The two sides have the
// same number of lines: where one side has a line of its own, the other has an empty one, drawn as a break is. The
// `CodeDiff` component of the theme puts the sides next to each other, the code that is gone in grey and the new code
// in green.
import { readFileSync } from 'node:fs'
import path from 'node:path'
import type { ShikiTransformer } from 'shiki'
import type { MarkdownRenderer } from 'vitepress'

type Directive = { kind: 'show' | 'lines' | 'fold' | 'line' | 'block'; tone?: string; from: string; to?: string; note: string[] }

// The colours a marked block may name: `@block:green …`. A block without one takes light blue and light orange in turn.
const TONES = ['blue', 'orange', 'darkorange', 'indigo', 'green', 'amber', 'plum', 'grey']
type Range = { start: number; end: number } // line indexes, both inclusive
// A comment the scene adds before a line: above a fragment, or in the place of a folded body.
type Comment = { text: string; above: boolean }

const indentOf = (line: string) => line.length - line.trimStart().length
const isBlank = (line: string) => line.trim() === ''
const closes = (line: string) => /^[)\]}]/.test(line.trimStart())
// The last line of an item of the file: at its margin, it closes a bracket or ends a statement.
const completes = (line: string) => indentOf(line) === 0 && (closes(line) || /[;}]\s*$/.test(line))
const decorates = (line: string) => /^(#\[|\/\/\/)/.test(line.trimStart())
const documents = (line: string) => /^\/\/[/!]/.test(line.trimStart())

// The derives of the framework: a scene keeps them and folds the rest of a derive list into `…`.
const FRAMEWORK_DERIVES = new Set(['Events', 'Command', 'Decide', 'Rejection'])

/** A derive list as a scene shows it: `#[derive(Debug, Clone, Events)]` becomes `#[derive(Events, …)]`, the derives of
 *  the framework first; a list without one is left out (`undefined`); any other line is shown as it is. */
function foldDerives(line: string): string | undefined {
  const derive = /^(\s*)#\[derive\((.*)\)\]\s*$/.exec(line)
  if (!derive) return line
  const [, indent, list] = derive
  const names = list.split(',').map((name) => name.trim()).filter(Boolean)
  // `cqrsx::Events` counts as `Events`: the last segment of the path names the derive.
  const kept = names.filter((name) => FRAMEWORK_DERIVES.has(name.split('::').pop() ?? ''))
  if (kept.length === 0) return undefined
  return `${indent}#[derive(${kept.join(', ')}${kept.length < names.length ? ', …' : ''})]`
}
const range = (from: number, to: number) => Array.from({ length: Math.max(to - from, 0) }, (_, i) => from + i)
const shows = (directive: Directive) => ['show', 'lines', 'fold'].includes(directive.kind)

function parse(body: string): Directive[] {
  const directives: Directive[] = []
  for (const line of body.split('\n')) {
    const directive = /^@(show|lines|fold|line|block)(?::(\w+))?\s+(.+?)\s*$/.exec(line)
    if (directive) {
      const [, kind, tone, text] = directive
      if (tone !== undefined && (!TONES.includes(tone) || ['show', 'lines', 'fold'].includes(kind))) {
        throw new Error(`scene: "${line.trim()}" names a colour a marked block does not have (${TONES.join(', ')})`)
      }
      const [from, to] = text.split(/\s+\.\.\s+/)
      directives.push({ kind: kind as Directive['kind'], tone, from, to, note: [] })
    } else if (directives.length) {
      directives[directives.length - 1].note.push(line.trim())
    } else if (!isBlank(line)) {
      throw new Error(`scene: "${line.trim()}" stands before the first directive`)
    }
  }
  return directives
}

function lineWith(lines: string[], text: string, from: number, where: string): number {
  const at = lines.findIndex((line, i) => i >= from && line.includes(text))
  if (at < 0) throw new Error(`scene: no line with "${text}" in ${where}`)
  return at
}

/** The last line of the statement that starts on `start`: the deeper lines after it and the line that closes them. */
function blockEnd(lines: string[], start: number): number {
  const indent = indentOf(lines[start])
  let end = start
  for (let i = start + 1; i < lines.length; i++) {
    if (isBlank(lines[i])) continue
    const inside = indentOf(lines[i]) > indent || (indentOf(lines[i]) === indent && closes(lines[i]))
    if (!inside) break
    end = i
  }
  return end
}

/** The lines that end the statement starting on `start`, when it runs over several lines: the lines at its own indent
 *  that close a bracket (`) -> T {`, `} else {`, `}`), and its last line when it ends deeper (a chain of calls). */
function endsOf(lines: string[], start: number): number[] {
  const end = blockEnd(lines, start)
  const indent = indentOf(lines[start])
  const ends: number[] = []
  for (let i = start + 1; i <= end; i++) {
    if (!isBlank(lines[i]) && indentOf(lines[i]) === indent) ends.push(i)
  }
  if (end > start && indentOf(lines[end]) > indent) ends.push(end)
  return ends
}

function rangeOf(lines: string[], directive: Directive, where: string): Range {
  let start = lineWith(lines, directive.from, 0, where)
  const last = directive.to === undefined ? start : lineWith(lines, directive.to, start, where)
  if (directive.kind === 'show') {
    while (start > 0 && indentOf(lines[start - 1]) === indentOf(lines[start]) && decorates(lines[start - 1])) start--
  }
  const exact = directive.kind !== 'show' && directive.kind !== 'block'
  return { start, end: exact ? last : blockEnd(lines, last) }
}

/** The shown parts in the order of the file, each open statement with the lines that end it, without doc comments,
 *  dedented as one. What is skipped inside a body is a line `// …`, named in `gaps` so that it is shown as a break;
 *  what is skipped between two items of the file is a blank line. A comment of the scene stands before its line
 *  (`comments`, by that line): above a fragment, at the depth of the fragment, or before the line that closes a
 *  fold, at the depth of the body. */
function excerpt(all: string[], ranges: Range[], comments: Map<number, Comment>): { lines: string[]; gaps: number[] } {
  const shown = new Set<number>()
  for (const { start, end } of ranges) {
    for (let at = start; at <= end; at++) {
      shown.add(at)
      for (const closing of endsOf(all, at)) shown.add(closing)
    }
  }
  // What a reader sees of a line: nothing of a doc comment or of a derive list without a derive of the framework.
  const seen = (at: number) => (documents(all[at]) ? undefined : foldDerives(all[at]))
  const kept = [...shown].sort((a, b) => a - b).filter((at) => seen(at) !== undefined)
  const lines: string[] = []
  const gaps: number[] = []
  kept.forEach((at, i) => {
    const line = seen(at) as string
    const between = i > 0 ? range(kept[i - 1] + 1, at) : []
    const skipped = between.filter((each) => !isBlank(all[each]) && seen(each) !== undefined)
    // The mark of a gap stands as deep as what it skips: before a closing line, that is the body.
    const depth = skipped.length ? Math.max(indentOf(line), Math.min(...skipped.map((each) => indentOf(all[each])))) : 0
    // Between two whole items of the file nothing is cut in two, and a blank line is enough.
    const betweenItems = depth === 0 && i > 0 && completes(all[kept[i - 1]])
    const comment = comments.get(at)
    if (comment?.above) lines.push(`${' '.repeat(indentOf(line))}// ${comment.text}`)
    else if (skipped.length && !betweenItems) {
      // A cut without words is a break of the scene; the comment of a fold says what its body is about.
      if (!comment) gaps.push(lines.length)
      lines.push(`${' '.repeat(depth)}// ${comment?.text ?? '…'}`)
    }
    else if (between.some((each) => isBlank(all[each]))) lines.push('')
    lines.push(line)
  })
  const indent = Math.min(...lines.filter((line) => !isBlank(line)).map(indentOf))
  return { lines: lines.map((line) => line.slice(indent)), gaps }
}

// What holds no bracket of the code: a raw string, a string, a character, a comment.
const QUIET = /r(#+)"[\s\S]*?"\1|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])'|\/\/.*$/gm
const PAIRS: Record<string, string> = { ')': '(', ']': '[', '}': '{' }

/** The first bracket of a fragment without its pair, with its line (from 1), if there is one. */
function unpaired(lines: string[]): { bracket: string; line: number } | undefined {
  // A quiet part keeps its line breaks, so that the lines still count.
  const code = lines.join('\n').replace(QUIET, (quiet) => quiet.replace(/[^\n]/g, ' '))
  const open: { bracket: string; line: number }[] = []
  let line = 1
  for (const char of code) {
    if (char === '\n') line++
    else if ('([{'.includes(char)) open.push({ bracket: char, line })
    else if (char in PAIRS && open.pop()?.bracket !== PAIRS[char]) return { bracket: char, line }
  }
  return open[0]
}

/** The code a scene shows, the lines of that code that are breaks (empty, where the scene skips a part of a body)
 *  and, for every step, its lines in the code and its note. */
export function buildScene(source: string, body: string, file: string) {
  const all = source.trimEnd().split('\n')
  const directives = parse(body)
  const showing = directives.filter(shows)
  const shown = showing.map((directive) => rangeOf(all, directive, file))
  // The comment of a fragment stands above its first line, the comment of a fold before the line that closes it.
  const comments = new Map<number, Comment>()
  showing.forEach((directive, i) => {
    const comment = directive.note.join(' ').trim()
    if (directive.kind !== 'fold') {
      // Above the first line a reader sees: a doc comment of the fragment is left out.
      let first = shown[i].start
      while (first < shown[i].end && documents(all[first])) first++
      if (comment) comments.set(first, { text: comment, above: true })
      return
    }
    const closing = endsOf(all, shown[i].start).pop()
    if (closing === undefined || closing === shown[i].start + 1 || !comment) {
      throw new Error(
        `scene: "@fold ${directive.from}" needs a statement with a body in ${file} and, under it, ` +
          'the comment that stands for the body',
      )
    }
    comments.set(closing, { text: comment, above: false })
  })
  const { lines, gaps } = shown.length ? excerpt(all, shown, comments) : { lines: all, gaps: [] }
  const loose = unpaired(lines)
  if (loose) {
    throw new Error(
      `scene: "${loose.bracket}" has no pair in the shown part of ${file} ` +
        `(line ${loose.line}: "${lines[loose.line - 1].trim()}"): show the statement from its first line`,
    )
  }
  const steps = directives
    .filter((directive) => !shows(directive))
    .map((directive) => ({
      ...rangeOf(lines, directive, `the shown part of ${file}`),
      tone: directive.tone,
      note: directive.note.join(' ').trim(),
    }))
  // The blocks were found on the lines as `excerpt` made them; only what is shown has an empty line at a break.
  const cut = new Set(gaps)
  return { code: lines.map((line, at) => (cut.has(at) ? '' : line)).join('\n'), steps, gaps }
}

// What a diff says of a line: it is gone, it is new, or it is the empty place of a line of the other side (`void`).
type DiffMark = 'gone' | 'new' | 'void'
// A side of a diff: its lines, what the diff says of each, and the lines that are breaks of the scene.
type DiffSide = { lines: string[]; marks: (DiffMark | undefined)[]; gaps: number[] }

/** The two sides of a diff scene: the fragment as the release before had it and as the file has it now, line by line
 *  at the same height, each changed line with its mark. */
export function buildDiff(source: string, body: string, file: string): { before: DiffSide; after: DiffSide } {
  // A change is a marked line of the scene behind the diff; the code under `@was` is kept aside, with its indents.
  const changes: { kind: 'was' | 'added'; text: string; old: string[] }[] = []
  const scene: string[] = []
  let open: (typeof changes)[number] | undefined
  for (const line of body.split('\n')) {
    const change = /^@(was|added)\s+(.+?)\s*$/.exec(line)
    if (change) {
      open = { kind: change[1] as 'was' | 'added', text: change[2], old: [] }
      changes.push(open)
      scene.push(`@line ${change[2]}`)
    } else if (line.startsWith('@')) {
      open = undefined
      scene.push(line)
    } else if (open && !isBlank(line)) {
      if (open.kind === 'added') throw new Error(`scene-diff: "@added ${open.text}" takes no text under it in ${file}`)
      open.old.push(line)
    } else if (!open) {
      scene.push(line)
    }
  }
  const { code, steps, gaps } = buildScene(source, scene.join('\n'), file)
  const lines = code.split('\n')
  const cut = new Set(gaps)
  const before: DiffSide = { lines: [], marks: [], gaps: [] }
  const after: DiffSide = { lines: [], marks: [], gaps: [] }
  // A line both sides have, at one height on both.
  const same = (at: number) => {
    for (const side of [before, after]) {
      if (cut.has(at)) side.gaps.push(side.lines.length)
      side.lines.push(lines[at])
      side.marks.push(undefined)
    }
  }
  let at = 0
  const ordered = steps.map((step, i) => ({ ...step, change: changes[i] })).sort((a, b) => a.start - b.start)
  for (const { start, end, change } of ordered) {
    if (start < at) throw new Error(`scene-diff: "${change.text}" overlaps the change before it in ${file}`)
    if (change.kind === 'was' && change.old.length === 0) {
      throw new Error(`scene-diff: "@was ${change.text}" needs, under it, the code that stood there, in ${file}`)
    }
    while (at < start) same(at++)
    const fresh = lines.slice(start, end + 1)
    // The old code stands as deep as the line that took its place, and keeps the indents between its own lines.
    const margin = Math.min(...change.old.map(indentOf))
    const old = change.old.map((line) => ' '.repeat(indentOf(fresh[0])) + line.slice(margin).trimEnd())
    for (let row = 0; row < Math.max(fresh.length, old.length); row++) {
      before.lines.push(old[row] ?? '')
      before.marks.push(row < old.length ? 'gone' : 'void')
      after.lines.push(fresh[row] ?? '')
      after.marks.push(row < fresh.length ? 'new' : 'void')
    }
    at = end + 1
  }
  while (at < lines.length) same(at++)
  return { before, after }
}

const escapeAttribute = (text: string) =>
  text.replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/>/g, '&gt;')

/** Renders a `scene` block as the `CodeScene` component around the highlighted fragment, and a `scene-diff` block as
 *  the `CodeDiff` component around its two sides. */
export function codeScene(md: MarkdownRenderer, repositoryRoot: string) {
  const fence = md.renderer.rules.fence!
  md.renderer.rules.fence = (tokens, idx, options, env, self) => {
    const token = tokens[idx]
    const [, kind, file] = /^(scene|scene-diff)\s+(\S+)$/.exec(token.info.trim()) ?? []
    if (!file) return fence(tokens, idx, options, env, self)

    const source = path.resolve(repositoryRoot, file)
    // The page is rendered again when the source file changes.
    env?.includes?.push(source)
    // The code as a `rust` block of the page, with what the transformer needs to mark its lines: the marks of the
    // scene (`steps:…` or `diff:…`) and its breaks, by their lines from 1 (`gap:3,7`).
    const highlighted = (content: string, marks: string, gaps: number[]) => {
      const meta = [marks, gaps.length ? `gap:${gaps.map((at) => at + 1).join(',')}` : ''].filter(Boolean)
      const block = Object.assign(Object.create(Object.getPrototypeOf(token)), token, {
        info: ['rust', ...meta].join(' '),
        content,
      })
      const patched = tokens.slice()
      patched[idx] = block
      return fence(patched, idx, options, env, self)
    }

    if (kind === 'scene-diff') {
      const { before, after } = buildDiff(readFileSync(source, 'utf8'), token.content, file)
      const side = ({ lines, marks, gaps }: DiffSide) => {
        const spec = marks.flatMap((mark, i) => (mark ? [`${mark}@${i + 1}`] : [])).join(';')
        return highlighted(lines.join('\n'), spec ? `diff:${spec}` : '', gaps)
      }
      return (
        `<CodeDiff file="${escapeAttribute(file)}">` +
        `<template #before>${side(before)}</template><template #after>${side(after)}</template></CodeDiff>\n`
      )
    }

    const scene = buildScene(readFileSync(source, 'utf8'), token.content, file)
    const spec = scene.steps.map((step, i) => `${i + 1}@${step.start + 1}-${step.end + 1}`).join(';')
    const steps = scene.steps.map((step) => ({ tone: step.tone, note: md.renderInline(step.note, env) }))
    const code = highlighted(scene.code, spec ? `steps:${spec}` : '', scene.gaps)
    return `<CodeScene file="${escapeAttribute(file)}" :steps="${escapeAttribute(JSON.stringify(steps))}">${code}</CodeScene>\n`
  }
}

/** Marks a line of a scene's code with the numbers of the steps it belongs to (`data-steps="1 3"`), a line of a side
 *  of a diff scene with what the diff says of it (`data-diff="gone"`, `"new"` or `"void"`), and a break of either
 *  (`data-gap`). */
export const sceneTransformer: ShikiTransformer = {
  name: 'cqrsx:scene-steps',
  line(node, line) {
    const meta = (this.options.meta as { __raw?: string } | undefined)?.__raw ?? ''
    const diff = /(?:^|\s)diff:(\S+)/.exec(meta)?.[1]
    const mark = diff?.split(';').find((part) => part.endsWith(`@${line}`))
    if (mark) node.properties['data-diff'] = mark.slice(0, mark.indexOf('@'))
    const gaps = /(?:^|\s)gap:(\S+)/.exec(meta)?.[1]
    if (gaps?.split(',').includes(String(line))) node.properties['data-gap'] = ''
    const spec = /(?:^|\s)steps:(\S+)/.exec(meta)?.[1]
    if (!spec) return
    const own = spec
      .split(';')
      .map((part) => /^(\d+)@(\d+)-(\d+)$/.exec(part))
      .filter((part) => part && Number(part[2]) <= line && line <= Number(part[3]))
      .map((part) => part![1])
    if (own.length) node.properties['data-steps'] = own.join(' ')
  },
}
