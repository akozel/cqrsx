import { LikeC4VitePlugin } from 'likec4/vite-plugin'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vitepress'
import { codeScene, sceneTransformer } from './code-scene.ts'

// A code scene names its source file from the repository's root.
const repositoryRoot = fileURLToPath(new URL('../../../', import.meta.url))

// The vocabulary, and after it, folded, what is not in the order of reading.
const reference = [
  {
    text: 'Vocabulary',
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
  {
    // Trials of forms the chapters take over; not part of the reading order.
    text: 'Prototypes',
    collapsed: true,
    items: [
      { text: 'A command with a conflict retry', link: '/scenarios/command-retry' },
      { text: 'A decision, line by line', link: '/code/decision' },
    ],
  },
  {
    // Pages that are good but have no place in the reading order: kept to be taken from later.
    text: 'Archive of ideas',
    collapsed: true,
    items: [
      { text: 'One story, two ways', link: '/archive/two-ways' },
      { text: 'The price', link: '/archive/price' },
      { text: 'Three ideas, at length', link: '/archive/three-ideas' },
      { text: 'Three patterns as circles', link: '/archive/three-circles' },
    ],
  },
]

export default defineConfig({
  title: 'cqrsx',
  description: 'Interactive documentation of the cqrsx framework (prototype)',
  cleanUrls: true,
  themeConfig: {
    nav: [
      { text: 'Why', link: '/why/crud' },
      { text: 'Concepts', link: '/concepts/' },
      { text: 'Reference', link: '/reference/' },
    ],
    // Every part has a menu of its own: chapter, level of depth, page.
    sidebar: {
      '/why/': [
        {
          text: 'Why',
          items: [
            { text: 'Where we start: CRUD', link: '/why/crud' },
            { text: 'Where we go: business actions', link: '/why/business-actions' },
            { text: 'How we get there: three patterns', link: '/why/three-patterns' },
          ],
        },
      ],
      '/concepts/': [
        { text: 'Concepts', items: [{ text: 'The map', link: '/concepts/' }] },
        {
          text: 'CQRS',
          items: [
            { text: 'The box office', link: '/concepts/cqrs/box-office' },
            {
              text: 'Basics',
              items: [
                { text: 'An aggregate', link: '/concepts/cqrs/basics/aggregate' },
                { text: 'A command', link: '/concepts/cqrs/basics/command' },
                { text: 'An event', link: '/concepts/cqrs/basics/event' },
                { text: 'Configuration', link: '/concepts/cqrs/basics/configuration' },
                { text: 'Testing', link: '/concepts/cqrs/basics/testing' },
              ],
            },
            {
              text: 'Advanced',
              collapsed: true,
              items: [
                { text: 'The same command twice', link: '/concepts/cqrs/advanced/same-command-twice' },
                { text: 'One attempt', link: '/concepts/cqrs/advanced/one-attempt' },
                { text: 'Two commands for one key', link: '/concepts/cqrs/advanced/one-key' },
                { text: 'Two processes, one aggregate', link: '/concepts/cqrs/advanced/two-processes' },
                { text: 'A crash during a commit', link: '/concepts/cqrs/advanced/crash-in-commit' },
                { text: 'Where an event came from', link: '/concepts/cqrs/advanced/causation' },
              ],
            },
          ],
        },
        {
          text: 'Views and queries',
          items: [
            {
              text: 'Basics',
              items: [
                { text: 'A view', link: '/concepts/views-and-queries/basics/view' },
                { text: 'A query', link: '/concepts/views-and-queries/basics/query' },
                { text: 'Testing', link: '/concepts/views-and-queries/basics/testing' },
              ],
            },
          ],
        },
        {
          text: 'Tasks',
          items: [
            {
              text: 'Basics',
              items: [
                { text: 'A reaction', link: '/concepts/tasks/basics/reaction' },
                { text: 'A task handler', link: '/concepts/tasks/basics/handler' },
                { text: 'Testing', link: '/concepts/tasks/basics/testing' },
              ],
            },
          ],
        },
      ],
      '/reference/': reference,
      '/archive/': reference,
      '/code/': reference,
      '/scenarios/': reference,
    },
    search: { provider: 'local' },
    outline: [2, 3],
  },
  markdown: {
    codeTransformers: [sceneTransformer],
    config: (md) => codeScene(md, repositoryRoot),
  },
  vite: {
    plugins: [LikeC4VitePlugin({ workspace: 'model', ai: 'disabled' })],
    build: {
      // LikeC4 brings React and its diagram engine: one large chunk, loaded only by pages with a diagram.
      chunkSizeWarningLimit: 4096,
      rolldownOptions: {
        onwarn(warning, warn) {
          // The "use client" directives of LikeC4's UI library mean nothing in a static site.
          if (warning.code === 'MODULE_LEVEL_DIRECTIVE') return
          warn(warning)
        },
      },
    },
  },
})
