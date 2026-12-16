<script setup lang="ts">
// One fragment of a source file as two releases have it, side by side (the `scene-diff` block of code-scene.ts): on
// the left what the release before had, on the right what the file has now. The code that is gone is grey, the new
// code is green, each with the sign of a diff before it. Both sides have the same number of lines, a hatched one where
// the other side has a line of its own, so the lines that did not change stand at one height: the same hatch as a
// break of a scene has (custom.css). Where two columns do not fit, the old side stands above the new one.
import { shownPath } from './scene-path'

withDefaults(defineProps<{ file: string; before?: string; after?: string }>(), { before: 'release 1', after: 'release 2' })
</script>

<template>
  <figure class="code-diff">
    <figcaption class="code-diff__file" :title="file">{{ shownPath(file) }}</figcaption>
    <div class="code-diff__sides">
      <div class="code-diff__side code-diff__side--before">
        <span class="code-diff__name">{{ before }}</span>
        <slot name="before" />
      </div>
      <div class="code-diff__side code-diff__side--after">
        <span class="code-diff__name">{{ after }}</span>
        <slot name="after" />
      </div>
    </div>
  </figure>
</template>

<style scoped>
.code-diff {
  container-type: inline-size;
  margin: 16px 0;
}
.code-diff__file {
  font-family: var(--vp-font-family-mono);
  font-size: 13px;
  color: var(--vp-c-text-2);
  overflow-wrap: anywhere;
}
.code-diff__sides {
  display: grid;
  /* One column on a phone, no wider than the page: a long line scrolls inside its block of code. */
  grid-template-columns: minmax(0, 1fr);
  gap: 12px;
  margin-top: 8px;
}
.code-diff__name {
  font-size: 11.5px;
  font-weight: 600;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: var(--vp-c-text-2);
}
.code-diff__side--after .code-diff__name {
  color: var(--new-edge);
}
.code-diff__side :deep(div[class*='language-']) {
  margin: 4px 0 0;
}
/* A line that is gone or new spans the whole width of its block of code. */
.code-diff__side :deep(.line[data-diff='gone']),
.code-diff__side :deep(.line[data-diff='new']) {
  position: relative;
  display: inline-block;
  width: calc(100% + 48px);
  margin: 0 -24px;
  padding: 0 24px;
  vertical-align: top;
}
.code-diff__side :deep(.line[data-diff='gone']) {
  background-color: var(--gone);
}
/* The code that is gone is grey as a whole, whatever the highlighter made of it. */
.code-diff__side :deep(.line[data-diff='gone'] span) {
  color: var(--vp-c-text-3) !important;
}
.code-diff__side :deep(.line[data-diff='new']) {
  background-color: var(--new);
}
.code-diff__side :deep(.line[data-diff='gone'])::before,
.code-diff__side :deep(.line[data-diff='new'])::before {
  position: absolute;
  left: 8px;
  font-weight: 600;
}
.code-diff__side :deep(.line[data-diff='gone'])::before {
  content: '−';
  color: var(--vp-c-text-3);
}
.code-diff__side :deep(.line[data-diff='new'])::before {
  content: '+';
  color: var(--new-edge);
}
@container (min-width: 760px) {
  .code-diff__sides {
    grid-template-columns: minmax(0, 1fr) minmax(0, 1fr);
    gap: 16px;
  }
}
</style>

<style>
/* The colours of a diff: the tint of the code that is gone and of the new code. They are the grey and the green of a
   marked block of a code scene. */
.code-diff { --gone: rgba(142, 150, 170, 0.18); --new: rgba(16, 185, 129, 0.16); --new-edge: #16a34a; }
.dark .code-diff { --gone: rgba(142, 150, 170, 0.2); --new: rgba(52, 211, 153, 0.18); --new-edge: #34d399; }
</style>
