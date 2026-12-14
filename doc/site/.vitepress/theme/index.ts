import DefaultTheme from 'vitepress/theme'
import type { Theme } from 'vitepress'
import BoxOffice from './BoxOffice.vue'
import BoxOfficeModel from './BoxOfficeModel.vue'
import CodeScene from './CodeScene.vue'
import CrudSlides from './CrudSlides.vue'
import DataShapes from './DataShapes.vue'
import EngineMap from './EngineMap.vue'
import EventStrip from './EventStrip.vue'
import FormatWalk from './FormatWalk.vue'
import JournalVersions from './JournalVersions.vue'
import Lifetimes from './Lifetimes.vue'
import ModelChange from './ModelChange.vue'
import PatternTriangle from './PatternTriangle.vue'
import PriceRequest from './PriceRequest.vue'
import ReleaseLeft from './ReleaseLeft.vue'
import ShapeChange from './ShapeChange.vue'
import StoredEvent from './StoredEvent.vue'
import TermPath from './TermPath.vue'
import WhatIf from './WhatIf.vue'
import './custom.css'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('BoxOffice', BoxOffice)
    app.component('BoxOfficeModel', BoxOfficeModel)
    app.component('CodeScene', CodeScene)
    app.component('CrudSlides', CrudSlides)
    app.component('DataShapes', DataShapes)
    app.component('EngineMap', EngineMap)
    app.component('EventStrip', EventStrip)
    app.component('FormatWalk', FormatWalk)
    app.component('JournalVersions', JournalVersions)
    app.component('Lifetimes', Lifetimes)
    app.component('ModelChange', ModelChange)
    app.component('PatternTriangle', PatternTriangle)
    app.component('PriceRequest', PriceRequest)
    app.component('ReleaseLeft', ReleaseLeft)
    app.component('ShapeChange', ShapeChange)
    app.component('StoredEvent', StoredEvent)
    app.component('TermPath', TermPath)
    app.component('WhatIf', WhatIf)
  },
} satisfies Theme
