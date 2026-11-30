import DefaultTheme from 'vitepress/theme'
import type { Theme } from 'vitepress'
import BoxOffice from './BoxOffice.vue'
import C4Scene from './C4Scene.vue'
import CodeScene from './CodeScene.vue'
import CrudSlides from './CrudSlides.vue'
import DataShapes from './DataShapes.vue'
import EngineMap from './EngineMap.vue'
import JournalStory from './JournalStory.vue'
import PatternCircles from './PatternCircles.vue'
import PatternTriangle from './PatternTriangle.vue'
import TermPath from './TermPath.vue'
import WhatIf from './WhatIf.vue'
import './custom.css'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('BoxOffice', BoxOffice)
    app.component('C4Scene', C4Scene)
    app.component('CodeScene', CodeScene)
    app.component('CrudSlides', CrudSlides)
    app.component('DataShapes', DataShapes)
    app.component('EngineMap', EngineMap)
    app.component('JournalStory', JournalStory)
    app.component('PatternCircles', PatternCircles)
    app.component('PatternTriangle', PatternTriangle)
    app.component('TermPath', TermPath)
    app.component('WhatIf', WhatIf)
  },
} satisfies Theme
