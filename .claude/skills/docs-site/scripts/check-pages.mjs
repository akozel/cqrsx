// Drives the built documentation site in headless Chromium and reports what a reader would trip over.
//
//   cd doc/site
//   node_modules/.bin/vitepress build --outDir <dist>
//   node ../../.claude/skills/docs-site/scripts/check-pages.mjs <dist> <screenshots> [route ...]
//
// Without routes it visits every page of <dist>. Each page is opened three times: a desktop, a phone, a desktop in
// the dark theme. It reports
//   - errors of the page and of its console;
//   - a page that scrolls sideways;
//   - inside a figure, for every slide (a button of the bar over it): texts that overlap each other or leave the
//     figure. Only absolutely placed texts are compared: that is how the figures put their words;
//   - a walk through every step bar, so that a step that throws is caught.
// It saves a screenshot of every page and of every slide of every figure: read them, a clean report does not say
// that a figure looks right. The exit code is 1 when anything was reported.
import { createServer } from 'node:http'
import { readFile, readdir, mkdir } from 'node:fs/promises'
import path from 'node:path'
import { createRequire } from 'node:module'

const [dist, out, ...asked] = process.argv.slice(2)
if (!dist || !out) {
  console.error('usage: check-pages.mjs <dist> <screenshots> [route ...]   (run from doc/site)')
  process.exit(2)
}
// The browser driver comes with the site's own dependencies (LikeC4 brings playwright-core).
const { chromium } = createRequire(path.join(process.cwd(), 'package.json'))('playwright-core')

async function pagesOf(dir, prefix = '') {
  const routes = []
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    if (entry.isDirectory()) {
      if (entry.name !== 'assets') routes.push(...(await pagesOf(path.join(dir, entry.name), `${prefix}/${entry.name}`)))
    } else if (entry.name.endsWith('.html') && entry.name !== '404.html') {
      routes.push(entry.name === 'index.html' ? `${prefix}/` : `${prefix}/${entry.name.slice(0, -5)}`)
    }
  }
  return routes
}
const routes = asked.length ? asked : (await pagesOf(dist)).sort()

const types = { '.html': 'text/html', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json', '.woff2': 'font/woff2', '.svg': 'image/svg+xml', '.png': 'image/png' }
const server = createServer(async (req, res) => {
  let file = decodeURIComponent(new URL(req.url, 'http://site').pathname)
  if (file.endsWith('/')) file += 'index.html'
  if (!path.extname(file)) file += '.html'
  try {
    res.writeHead(200, { 'content-type': types[path.extname(file)] ?? 'application/octet-stream' }).end(await readFile(path.join(dist, file)))
  } catch {
    res.writeHead(404).end()
  }
})
await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
const base = `http://127.0.0.1:${server.address().port}`
await mkdir(out, { recursive: true })

const PROFILES = [
  { name: 'desktop', viewport: { width: 1440, height: 1000 }, colorScheme: 'light' },
  { name: 'phone', viewport: { width: 390, height: 844 }, colorScheme: 'light' },
  { name: 'dark', viewport: { width: 1440, height: 1000 }, colorScheme: 'dark' },
]
const slug = (text) => text.replace(/^\/|\/$/g, '').replace(/[^a-z0-9]+/gi, '-').toLowerCase() || 'index'

// Runs in the page: the absolutely placed texts of a figure that are seen right now, and what is wrong with them.
function layoutOf(figure) {
  const seen = (element) => {
    for (let e = element; e && e !== figure.parentElement; e = e.parentElement) {
      const style = getComputedStyle(e)
      if (style.display === 'none' || style.visibility === 'hidden' || Number(style.opacity) < 0.05) return false
    }
    return true
  }
  const texts = [...figure.querySelectorAll('*')].filter((e) => {
    if (e instanceof SVGElement || !e.textContent.trim() || getComputedStyle(e).position !== 'absolute') return false
    const box = e.getBoundingClientRect()
    return box.width > 0 && box.height > 0 && seen(e)
  })
  const name = (e) => e.textContent.replace(/\s+/g, ' ').trim().slice(0, 40)
  // A turned text has a box larger than itself: it is listed, not compared.
  const turned = (e) => {
    const matrix = getComputedStyle(e).transform.match(/matrix\(([^)]+)\)/)
    return matrix ? Math.abs(Number(matrix[1].split(',')[1])) > 0.01 : false
  }
  const upright = texts.filter((e) => !turned(e))
  const overlaps = []
  for (let i = 0; i < upright.length; i++) {
    for (let j = i + 1; j < upright.length; j++) {
      if (upright[i].contains(upright[j]) || upright[j].contains(upright[i])) continue
      const a = upright[i].getBoundingClientRect()
      const b = upright[j].getBoundingClientRect()
      if (a.left < b.right - 1 && b.left < a.right - 1 && a.top < b.bottom - 1 && b.top < a.bottom - 1) {
        overlaps.push(`"${name(upright[i])}" × "${name(upright[j])}"`)
      }
    }
  }
  const frame = figure.getBoundingClientRect()
  const outside = upright
    .filter((e) => {
      const box = e.getBoundingClientRect()
      return box.left < frame.left - 1 || box.right > frame.right + 1 || box.top < frame.top - 1 || box.bottom > frame.bottom + 1
    })
    .map((e) => `"${name(e)}"`)
  return { overlaps, outside, turned: texts.filter(turned).map(name) }
}

const browser = await chromium.launch()
let reported = 0
const report = (where, what) => {
  reported++
  console.log(`  ! ${where}: ${what}`)
}

for (const route of routes) {
  console.log(route)
  for (const profile of PROFILES) {
    const where = `${route} (${profile.name})`
    const page = await browser.newPage({ viewport: profile.viewport, colorScheme: profile.colorScheme })
    page.on('console', (message) => message.type() === 'error' && report(where, `console: ${message.text()}`))
    page.on('pageerror', (error) => report(where, `error: ${error}`))
    const response = await page.goto(`${base}${route}`, { waitUntil: 'networkidle' })
    if (!response?.ok()) report(where, `status ${response?.status()}`)
    // A diagram of LikeC4 draws itself after the page is idle.
    if (await page.locator('.c4-scene').count()) await page.waitForTimeout(1500)
    if (await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth)) report(where, 'the page scrolls sideways')
    await page.screenshot({ path: path.join(out, `${slug(route)}-${profile.name}.png`) })

    const figures = page.locator('figure:has(.operation-bar)')
    for (let f = 0; f < (await figures.count()); f++) {
      const figure = figures.nth(f)
      const buttons = figure.locator('.operation-bar button')
      for (let b = 0; b < (await buttons.count()); b++) {
        const label = (await buttons.nth(b).innerText()).replace(/\s+/g, ' ').trim()
        await buttons.nth(b).click()
        await page.waitForTimeout(450) // the transitions of a slide
        const layout = await figure.evaluate(layoutOf)
        for (const pair of layout.overlaps) report(`${where}, figure ${f + 1}, ${label}`, `texts overlap: ${pair}`)
        for (const text of layout.outside) report(`${where}, figure ${f + 1}, ${label}`, `text leaves the figure: ${text}`)
        await figure.screenshot({ path: path.join(out, `${slug(route)}-${profile.name}-figure${f + 1}-${slug(label)}.png`) })
      }
    }

    const bars = page.locator('.step-bar')
    for (let s = 0; s < (await bars.count()); s++) {
      const next = bars.nth(s).getByLabel('Next step')
      for (let step = 0; step < 60 && (await next.isEnabled()); step++) {
        await next.click()
        await page.waitForTimeout(120)
      }
    }
    await page.close()
  }
}

await browser.close()
server.close()
console.log(reported ? `\n${reported} problem(s). Screenshots: ${out}` : `\nNothing reported on ${routes.length} page(s). Read the screenshots in ${out}.`)
process.exit(reported ? 1 : 0)
