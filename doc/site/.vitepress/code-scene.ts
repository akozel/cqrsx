// Code scenes: a fragment of a real source file with its important blocks marked, each with a note.
//
//     ```scene demo/encore/back-end/src/concert/domain/commands/book_seat.rs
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
// `// …`; what is skipped between two whole items of the file is a blank line. A statement is never left open: a
// shown line that begins one brings the lines that end it, `}` for `impl … {`, `) -> T {` and `}` for `fn f(`, the
// last call for the first line of a chain; a fragment that still leaves a bracket without its pair (the middle of a
// statement, shown without its first line) fails the build.
//
// What is marked, inside what is shown: `@block` takes the statement that starts on the line, with its body; `@line`
// takes that line alone; either may name its colour, `@block:green` (light blue and light orange in turn otherwise).
// In `@lines`, `@line` and `@block`, `a .. b` runs from the line of `a` through `b`.
//
// The fragment goes through the page's own highlighter as a `rust` block; `sceneTransformer` marks every line with the
// blocks it belongs to, and the `CodeScene` component of the theme marks them and shows their notes.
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
const FRAMEWORK_DERIVES = new Set(['Event', 'Events', 'Command', 'Decide', 'Task', 'Rejection'])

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
 *  dedented as one. What is skipped inside a body is marked `// …`; what is skipped between two items of the file is
 *  a blank line. A comment of the scene stands before its line (`comments`, by that line): above a fragment, at the
 *  depth of the fragment, or before the line that closes a fold, at the depth of the body. */
function excerpt(all: string[], ranges: Range[], comments: Map<number, Comment>): string[] {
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
    else if (skipped.length && !betweenItems) lines.push(`${' '.repeat(depth)}// ${comment?.text ?? '…'}`)
    else if (between.some((each) => isBlank(all[each]))) lines.push('')
    lines.push(line)
  })
  const indent = Math.min(...lines.filter((line) => !isBlank(line)).map(indentOf))
  return lines.map((line) => line.slice(indent))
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

/** The code a scene shows and, for every step, its lines in that code and its note. */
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
  const lines = shown.length ? excerpt(all, shown, comments) : all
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
  return { code: lines.join('\n'), steps }
}

const escapeAttribute = (text: string) =>
  text.replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/>/g, '&gt;')

/** Renders a `scene` block as the `CodeScene` component around the highlighted fragment. */
export function codeScene(md: MarkdownRenderer, repositoryRoot: string) {
  const fence = md.renderer.rules.fence!
  md.renderer.rules.fence = (tokens, idx, options, env, self) => {
    const token = tokens[idx]
    const file = /^scene\s+(\S+)$/.exec(token.info.trim())?.[1]
    if (!file) return fence(tokens, idx, options, env, self)

    const source = path.resolve(repositoryRoot, file)
    // The page is rendered again when the source file changes.
    env?.includes?.push(source)
    const scene = buildScene(readFileSync(source, 'utf8'), token.content, file)

    const spec = scene.steps.map((step, i) => `${i + 1}@${step.start + 1}-${step.end + 1}`).join(';')
    const block = Object.assign(Object.create(Object.getPrototypeOf(token)), token, {
      info: spec ? `rust steps:${spec}` : 'rust',
      content: scene.code,
    })
    const patched = tokens.slice()
    patched[idx] = block

    const steps = scene.steps.map((step) => ({ tone: step.tone, note: md.renderInline(step.note, env) }))
    const code = fence(patched, idx, options, env, self)
    return `<CodeScene file="${escapeAttribute(file)}" :steps="${escapeAttribute(JSON.stringify(steps))}">${code}</CodeScene>\n`
  }
}

/** Marks a line of a scene's code with the numbers of the steps it belongs to (`data-steps="1 3"`). */
export const sceneTransformer: ShikiTransformer = {
  name: 'cqrsx:scene-steps',
  line(node, line) {
    const meta = (this.options.meta as { __raw?: string } | undefined)?.__raw ?? ''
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
