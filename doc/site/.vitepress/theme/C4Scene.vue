<script setup lang="ts">
// A LikeC4 view inside a Vue page. LikeC4 renders with React, so the component mounts a React root on the
// client; a click on an element, or on a message of a known kind, opens the concept's article beside the diagram.
// LikeC4's own top panel is hidden: the steps of a dynamic view are driven from the bar under the diagram.
import { computed, defineAsyncComponent, onBeforeUnmount, onMounted, ref, shallowRef, watch, type Component } from 'vue'
import { useData } from 'vitepress'
import type { Root } from 'react-dom/client'
import StepBar from './StepBar.vue'

const props = withDefaults(defineProps<{ view: string; height?: string }>(), { height: '560px' })

// The articles a diagram can open: every page of reference/, keyed by its name.
const loaders = import.meta.glob('../../reference/*.md')
const articleOf = (name: string) => loaders[`../../reference/${name}.md`]

// A message of one of these kinds opens the article of its kind.
const messageArticles: Record<string, string> = { command: 'command', event: 'event' }

const host = ref<HTMLElement>()
const article = shallowRef<Component | null>(null)
let root: Root | undefined

function open(name: string | undefined) {
  const loader = name ? articleOf(name) : undefined
  if (!name || !loader) return
  article.value = defineAsyncComponent(loader as () => Promise<Component>)
}

function close() {
  article.value = null
}

const lastSegment = (url: string | undefined) => url?.split('/').filter(Boolean).pop()

// The steps of a dynamic view; `current` is 0 for the whole scenario, k for its k-th step.
type Step = { id: string; label: string; notes: string }
type Notes = { txt: string } | { md: string } | null | undefined
type Diagram = {
  currentView: { _type: string; edges: ReadonlyArray<{ id: string; label: string | null; notes?: Notes }> }
  send(event: { type: string; stepId?: string }): void
  actor: {
    on(type: string, handler: (event: { stepId?: string; edge?: { id: string; data?: { id: string } } }) => void): unknown
  }
}
const steps = shallowRef<Step[]>([])
const current = ref(0)
const step = computed(() => (current.value > 0 ? steps.value[current.value - 1] : undefined))
let diagram: Diagram | undefined

const textOf = (notes: Notes) => (notes ? ('txt' in notes ? notes.txt : notes.md) : '')
const indexOf = (id: string | undefined) => steps.value.findIndex((s) => s.id === id) + 1

function initialized({ diagram: api }: { diagram: Diagram }) {
  diagram = api
  if (api.currentView._type !== 'dynamic') return
  steps.value = api.currentView.edges.map((e) => ({ id: e.id, label: e.label ?? '', notes: textOf(e.notes) }))
  // A click on a step or Escape inside the diagram moves the walkthrough too: follow it.
  api.actor.on('walkthroughStarted', (e) => (current.value = indexOf(e.edge?.data?.id ?? e.edge?.id)))
  api.actor.on('walkthroughStep', (e) => (current.value = indexOf(e.stepId)))
  api.actor.on('walkthroughStopped', () => (current.value = 0))
}

function go(target: number) {
  const k = Math.min(Math.max(target, 0), steps.value.length)
  if (!diagram || k === current.value) return
  if (k === 0) diagram.send({ type: 'walkthrough.end' })
  else if (current.value === 0) diagram.send({ type: 'walkthrough.start', stepId: steps.value[k - 1].id })
  else diagram.send({ type: 'walkthrough.step', stepId: steps.value[k - 1].id })
  current.value = k
}

const { isDark } = useData()

onMounted(async () => {
  const [{ createElement }, { createRoot }, { ReactLikeC4 }] = await Promise.all([
    import('react'),
    import('react-dom/client'),
    import('likec4:react'),
  ])
  if (!host.value) return
  root = createRoot(host.value)
  const render = () =>
    root?.render(
      createElement(ReactLikeC4, {
        viewId: props.view,
        colorScheme: isDark.value ? 'dark' : 'light',
        // LikeC4 would load its font from a CDN; the diagram uses the page's font instead.
        injectFontCss: false,
        style: { width: '100%', height: '100%' },
        controls: false,
        fitView: true,
        enableDynamicViewWalkthrough: true,
        onInitialized: initialized as never,
        onNodeClick: (node) => open(lastSegment(node.links?.[0]?.url)),
        onEdgeClick: (edge) => open(edge.kind ? messageArticles[edge.kind] : undefined),
      }),
    )
  render()
  watch(isDark, render)
})

onBeforeUnmount(() => root?.unmount())
</script>

<template>
  <figure class="c4-scene">
    <div class="c4-scene__frame" :style="{ height }">
      <div ref="host" class="c4-scene__diagram" />
      <aside v-if="article" class="c4-scene__article">
        <header class="c4-scene__article-bar">
          <button type="button" aria-label="Close the article" @click="close">×</button>
        </header>
        <div class="vp-doc">
          <component :is="article" />
        </div>
      </aside>
    </div>
    <StepBar v-if="steps.length" class="c4-scene__steps" :count="steps.length" :model-value="current" @update:model-value="go">
      <template v-if="step">
        <strong>{{ step.label }}</strong><template v-if="step.notes">. {{ step.notes }}</template>
      </template>
      <template v-else>The whole scenario. Move the slider or press › to go step by step.</template>
    </StepBar>
    <figcaption>
      <slot>Click a component or a coloured message to read what it is.</slot>
    </figcaption>
  </figure>
</template>

<style scoped>
.c4-scene {
  margin: 16px 0;
}
.c4-scene__frame {
  position: relative;
  overflow: hidden;
  border: 1px solid var(--vp-c-divider);
  border-radius: 8px;
  background: var(--vp-c-bg-soft);
}
.c4-scene__diagram {
  width: 100%;
  height: 100%;
}
.c4-scene__article {
  position: absolute;
  inset: 0 0 0 auto;
  width: min(400px, 92%);
  overflow-y: auto;
  padding: 0 20px 20px;
  background: var(--vp-c-bg);
  border-left: 1px solid var(--vp-c-divider);
  box-shadow: var(--vp-shadow-3);
}
.c4-scene__article-bar {
  position: sticky;
  top: 0;
  display: flex;
  align-items: center;
  justify-content: flex-end;
  padding: 12px 0 8px;
  background: var(--vp-c-bg);
  font-size: 14px;
}
.c4-scene__article-bar button {
  font-size: 22px;
  line-height: 1;
  color: var(--vp-c-text-2);
}
.c4-scene__article-bar button:hover {
  color: var(--vp-c-text-1);
}
.c4-scene__steps {
  margin-top: 10px;
}
.c4-scene figcaption {
  margin-top: 8px;
  font-size: 14px;
  color: var(--vp-c-text-2);
}
</style>
