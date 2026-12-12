import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitepress'
import { codeScene, sceneTransformer } from './code-scene.ts'

// A code scene names its source file from the repository's root.
const repositoryRoot = fileURLToPath(new URL('../../../', import.meta.url))

// A chapter: a folded group of its pages, `[title, file]` each, in the directory `dir`.
function chapter(text: string, dir: string, pages: [string, string][]) {
  return {
    text,
    collapsed: true,
    items: pages.map(([title, file]) => ({ text: title, link: `/${dir}/${file}` })),
  }
}

// The vocabulary, folded: not in the order of reading.
const reference = [
  {
    text: 'Vocabulary',
    collapsed: true,
    items: [
      { text: 'All terms', link: '/reference/' },
      { text: 'Command', link: '/reference/command' },
      { text: 'Command id', link: '/reference/command-id' },
      { text: 'Aggregate', link: '/reference/aggregate' },
      { text: 'Event', link: '/reference/event' },
      { text: 'Event store', link: '/reference/event-store' },
      { text: 'Command executor', link: '/reference/command-executor' },
      { text: 'Projection', link: '/reference/projection' },
      { text: 'View', link: '/reference/view' },
      { text: 'Query', link: '/reference/query' },
      { text: 'Reaction', link: '/reference/reaction' },
      { text: 'Task', link: '/reference/task' },
      { text: 'Task handler', link: '/reference/task-handler' },
      { text: 'Module', link: '/reference/module' },
      { text: 'Framework', link: '/reference/framework' },
    ],
  },
]

// The path the site is served under: `/` locally, the path of the repository on GitHub Pages (`SITE_BASE`, set by the
// workflow `docs-site.yml`). Links of the pages stay routes from the root; VitePress puts the base in front of them.
const base = process.env.SITE_BASE ?? '/'

export default defineConfig({
  base,
  title: 'cqrsx',
  description: 'Interactive documentation of the cqrsx framework (prototype)',
  cleanUrls: true,
  themeConfig: {
    // All the navigation is the menu on the left: one menu for every page, in the order of reading.
    sidebar: [
      {
        text: 'The idea',
        items: [
          { text: 'Why CRUD is not enough', link: '/idea/crud' },
          { text: 'Real-world actions', link: '/idea/real-world-actions' },
          { text: '<span class="sidebar-key">DDD + ES + CQRS</span>', link: '/idea/ddd-es-cqrs' },
        ],
      },
      {
        // The example app, step by step: what it is, its model, then a chapter for every kind of part: the pages that
        // declare it, its configuration and its tests; last, the configuration of the framework as a whole. How the
        // engine works inside is the part after it.
        text: 'Getting started',
        items: [
          { text: 'Example app: a box office', link: '/getting-started/example-app' },
          { text: '<span class="sidebar-bookmark">Model before code</span>', link: '/getting-started/model' },
          { text: 'Aggregates', link: '/getting-started/aggregate/aggregate' },
          chapter('Commands', 'getting-started/commands', [
            ['A command', 'command'],
            ['A command changes', 'changes'],
          ]),
          chapter('Events', 'getting-started/events', [
            ['An event', 'event'],
            ['An event changes', 'versions'],
          ]),
          // The aggregate with its commands and events, tested: after the three chapters it needs.
          { text: 'Testing the aggregate', link: '/getting-started/testing' },
          chapter('Views and queries', 'getting-started/views-and-queries', [
            ['A view', 'view'],
            ['A query', 'query'],
            ['Configuration', 'configuration'],
            ['Testing', 'testing'],
          ]),
          chapter('Tasks', 'getting-started/tasks', [
            ['A reaction', 'reaction'],
            ['A task handler', 'handler'],
            ['Configuration', 'configuration'],
            ['Testing', 'testing'],
          ]),
          // The framework as a whole, put to work: a service page, last, with a gear before it.
          { text: '<span class="sidebar-gear">Configuration</span>', link: '/getting-started/configuration' },
        ],
      },
      {
        // How the engine works inside, by the paths of its map: every page answers one "what if…", and the last page
        // of a path says what the engine does not promise.
        text: 'Under the hood',
        items: [
          chapter('Write path', 'under-the-hood/write-path', [
            ['One attempt', 'one-attempt'],
            ['The same command twice', 'same-command-twice'],
            ['Two commands for one key', 'one-key'],
            ['Two processes, one aggregate', 'two-processes'],
            ['A crash during a commit', 'crash-in-commit'],
            ['Where an event came from', 'causation'],
          ]),
          // DRAFT: the chapter on event versions, a summary of epic 15 for the owner's reading.
          chapter('Event versions (draft)', 'under-the-hood/event-versions', [
            ['An old event, read today', 'old-event'],
            ['An event the build cannot read', 'unreadable'],
            ['A snapshot of another release', 'snapshot'],
            ['A view of another shape', 'view-shape'],
            ['Two releases at once', 'two-releases'],
            ['Before a deploy or a rollback', 'journal-check'],
            ['What a version does not do', 'limits'],
          ]),
        ],
      },
      ...reference,
    ],
    // The repository of the project: an icon at the right of the top bar.
    socialLinks: [{ icon: 'github', link: 'https://github.com/akozel/cqrsx' }],
    search: { provider: 'local' },
    outline: [2, 3],
  },
  markdown: {
    codeTransformers: [sceneTransformer],
    config: (md) => codeScene(md, repositoryRoot),
  },
})
