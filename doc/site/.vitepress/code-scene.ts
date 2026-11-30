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
// numbers or by markers in it. What the scene shows: `@show` takes the item or statement that starts on the line with
// the text, with the attributes above it; `@lines` takes that line alone. Several of them follow one another in the
// order of the file; a gap between two is shown as `// …`, and none shows the whole file. Doc comments are left out:
// the page explains. A derive list keeps the derives of cqrsx and folds the rest: `#[derive(Events, …)]`; a list without
// one of them is left out. What is marked, inside what is shown: `@block` takes the statement that starts on the line, with
// its body; `@line` takes that line alone; either may name its colour, `@block:green` (light blue and light orange
// in turn otherwise). In all of them `a .. b` runs from the line of `a` through `b`. A text the
// source no longer has fails the build, so a scene cannot point at code that has changed under it.
//
// The fragment goes through the page's own highlighter as a `rust` block; `sceneTransformer` marks every line with the
// blocks it belongs to, and the `CodeScene` component of the theme marks them and shows their notes.
import { readFileSync } from 'node:fs'
import path from 'node:path'
import type { ShikiTransformer } from 'shiki'
import type { MarkdownRenderer } from 'vitepress'

type Directive = { kind: 'show' | 'lines' | 'line' | 'block'; tone?: string; from: string; to?: string; note: string[] }

// The colours a marked block may name: `@block:green …`. A block without one takes light blue and light orange in turn.
const TONES = ['blue', 'orange', 'indigo', 'green', 'amber', 'plum', 'grey']
type Range = { start: number; end: number } // line indexes, both inclusive

const indentOf = (line: string) => line.length - line.trimStart().length
const isBlank = (line: string) => line.trim() === ''
const closes = (line: string) => /^[)\]}]/.test(line.trimStart())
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
const shows = (directive: Directive) => directive.kind === 'show' || directive.kind === 'lines'

function parse(body: string): Directive[] {
  const directives: Directive[] = []
  for (const line of body.split('\n')) {
    const directive = /^@(show|lines|line|block)(?::(\w+))?\s+(.+?)\s*$/.exec(line)
    if (directive) {
      const [, kind, tone, text] = directive
      if (tone !== undefined && (!TONES.includes(tone) || kind === 'show' || kind === 'lines')) {
        throw new Error(`scene: "${line.trim()}" names a colour a marked block does not have (${TONES.join(', ')})`)
      }
      const [from, to] = text.split(/\s+\.\.\s+/)
      directives.push({ kind: kind as Directive['kind'], tone, from, to, note: [] })
    } else if (directives.length) {
      directives[directives.length - 1].note.push(line.trim())
    } else if (!isBlank(line)) {
      throw new Error(`scene: "${line.trim()}" stands before the first @show, @line or @block`)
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

function rangeOf(lines: string[], directive: Directive, where: string): Range {
  let start = lineWith(lines, directive.from, 0, where)
  const last = directive.to === undefined ? start : lineWith(lines, directive.to, start, where)
  if (directive.kind === 'show') {
    while (start > 0 && indentOf(lines[start - 1]) === indentOf(lines[start]) && decorates(lines[start - 1])) start--
  }
  const exact = directive.kind === 'line' || directive.kind === 'lines'
  return { start, end: exact ? last : blockEnd(lines, last) }
}

/** The shown parts in the order of the file, without doc comments, a gap between two marked `// …`, dedented as one. */
function excerpt(all: string[], ranges: Range[]): string[] {
  const kept: { line: string; at: number }[] = []
  for (const { start, end } of [...ranges].sort((a, b) => a.start - b.start)) {
    for (let at = start; at <= end; at++) {
      if (kept.length && at <= kept[kept.length - 1].at) continue
      if (documents(all[at])) continue
      const line = foldDerives(all[at])
      if (line !== undefined) kept.push({ line, at })
    }
  }
  const lines: string[] = []
  kept.forEach(({ line, at }, i) => {
    const skipped = i > 0 ? all.slice(kept[i - 1].at + 1, at) : []
    if (skipped.some((each) => !isBlank(each) && !documents(each))) lines.push(`${' '.repeat(indentOf(line))}// …`)
    else if (skipped.some(isBlank)) lines.push('')
    lines.push(line)
  })
  const indent = Math.min(...lines.filter((line) => !isBlank(line)).map(indentOf))
  return lines.map((line) => line.slice(indent))
}

/** The code a scene shows and, for every step, its lines in that code and its note. */
export function buildScene(source: string, body: string, file: string) {
  const all = source.trimEnd().split('\n')
  const directives = parse(body)
  const shown = directives.filter(shows).map((directive) => rangeOf(all, directive, file))
  const lines = shown.length ? excerpt(all, shown) : all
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
