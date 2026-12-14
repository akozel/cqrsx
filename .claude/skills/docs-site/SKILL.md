---
name: docs-site
description: Work on the interactive documentation site of cqrsx in doc/site (VitePress, Vue figures) - write or reword a page, a title or a caption, draw or change a figure, a slide or a diagram, add, merge, move or remove pages, check the site in a browser. Use it whenever a task touches doc/site or the plan of the documentation, and whenever the user speaks of the documentation site, a page, a heading, a figure, a diagram, a slide or a caption of it ("сайт документации", "страница", "заголовок", "схема", "диаграмма", "слайд", "подпись"), even when the site is not named.
---

# The documentation site

`doc/site` is the interactive documentation of cqrsx for a reader who does not know CQRS, Event Sourcing or DDD.
It has to be very short and shown rather than told: a page is a few sentences around one figure the reader can
click. The owner reads it page by page and shapes every figure and title himself, so the work is a long series of
small, exact changes. This file is what that series has taught.

The general rules of the repository's documents (English, the present tense, one topic in one place, links that
resolve) are in `CLAUDE.md`, section Documentation. They hold here too; below is what is particular to the site.

## Where things are

| What | Where |
|---|---|
| Pages | `doc/site/**/*.md`; the menu and the order of reading in `doc/site/.vitepress/config.mts`; the contents in the plan |
| The example the code comes from | `demo/ticketing-example` |
| Figures and their shared parts | `doc/site/.vitepress/theme/*.vue`, registered in `theme/index.ts` |
| Code scenes (a fragment of a real file with its important blocks marked) | `doc/site/.vitepress/code-scene.ts`; its header is the manual |
| Pages set aside | git history; the plan names each with its commit ("Убрано с сайта") |
| The plan: contents with a status per page, tasks, open decisions, the log of decisions | `doc/backlog/14_documentation_site/README.md` (ignored by git, in Russian) |
| The check of the site in a browser | `scripts/check-pages.mjs` of this skill |

Read the plan before a change and bring it up to date with the change: it is the only record of what the owner has
decided and why, and a new session has nothing else to continue from.

## Two levels of depth

The site is read as a book; the reader downloads the example only after it, to see how the whole is put together.
Its two levels of depth are two parts of the menu:

- **Getting started** is the road of a newcomer. It builds one example app: what it is, its model ("Model before
  code": every name on the model becomes a type; model, declare, run), then one page for every kind of part of the
  model: Aggregates, Commands, Events, Views, Tasks. A page declares its part with tiny fragments of the real code;
  where it declares two (a view and a query, a reaction and a task handler), each is a section under its own name.
  The tests come after the parts, as a chapter of their own, **Testing**, with a page per kind of part: Aggregates,
  Views, Tasks. The configuration of all the parts is one page, **Configuration**, the last item of the part, a
  service page with a gear before it: a file is shown once, and a line takes the colour of the part it registers
  (the aggregate indigo, a view blue, the tasks plum, the journal grey). The page of a part keeps one sentence with
  the line that registers the part and a link to Configuration. What a reader does with a part stays with the part:
  the call that executes a command closes the page Commands.
  Reading Getting started alone, in order, must give a whole picture.
- **Under the hood** is how the engine works inside: delivery, deduplication, locks, order, retries. It is grouped
  by the paths of the map of the engine (write path, read path, task path, the process), as `doc/guarantees.md` and
  `doc/*-path.html` are. Every page answers one question, "what if…" (the same command twice, a worker dies), best
  with a figure of that failure, and names the guarantees it rests on (`G-39`) as they stand in
  `doc/guarantees.md`, without copying their table. What the engine does not promise is the last section of the
  last page of a path.
- **Changing a running app** stands between the two in the menu: how an application that already runs is changed.
  Getting started writes what does not exist yet; this part changes what has already stored something. It mirrors
  Getting started chapter by chapter, in the same order, and changes each part for release 2 of the box office (prices
  in cents). Its idea is the lifetime of what is stored: one call (a command, a rule, a query), until it is done (a
  task), until it is computed again (a snapshot, a document of a view), for ever (an event). A chapter page opens
  with that lifetime in words, without a figure: the owner had the diagram of the lifetimes over time removed from
  every chapter. The page says what the reader does and what the engine answers; the mechanisms and the numbers of
  the guarantees stay in Under the hood, behind a link.
  A chapter page keeps to its subject and says what to do. On the page of the aggregate the owner kept in the
  introduction only what is about the aggregate, removed the section **What is free** ("we only need to say what
  has to be done"), kept **In code** and moved the snapshot, which is beside the subject, to the last section. The
  other chapter pages still have **What is free**, **In code**, **When the old leaves**, until he reads them.
  A change of code is a diff, side by side (a `scene-diff` fence): the release before on the left with the code
  that is gone in grey, the file as it is on the right with the new code in green.
  The part opens as Example app does, with the business: the change the hall asks for, shown on what people see (the
  price list, the wallets, the takings), then the model of Getting started lit by what that request means for a
  developer: what is never rewritten, the old code that stays, the stored data that is moved, the code that simply
  changes. The business does not care how the data is stored: the first page does not say it.
  That model groups the parts once, and the chapters follow it at once. A second page that grouped the same parts
  again, by lifetime and with a figure of its own, read as a repeat and was removed: one grouping is told once.
  A version is shown as a tile inside its part, not told in words alone: outlined for a shape of the release
  before that the code still reads (`v1`), filled for a new one (`v2`), struck for one the code reads no more. The
  owner found the model with such tiles "much better" than the model with a line of text per part.
- **A page explains, a card defines.** A term is defined once, in its card; a page builds on it and links to it.

## A change, step by step

1. **Find what exactly is asked.** A remark about one element asks for the smallest fix of that element. When the
   owner said that the aggregate belongs to every pattern, the answer he wanted was "light the aggregate on every
   slide", not a new figure; a whole redesign was built, and it was sent back. If a remark seems to call for a
   redesign, say so in words and let him choose before building.
2. **Make the change**, in the page or in the component.
3. **Check it**: build, look at it in a browser, check the links (see Checking).
4. **Update the plan**: the row of the page, the list of components, the log of decisions, the open decisions.
5. **Report in Russian, in plain words, the outcome first.** Quote the new English text in the reply, so that he can
   correct single words. Name everything that was added or decided without being asked, one line each: an addition
   he has not seen named is one he cannot refuse.

Nothing is committed unless he asks for that commit.

## Text

- **Short.** A page stays within about 250 words, a card of a term within 150. When a page grows, cut
  what the next page or the figure already says. He removes more than he adds: tables that repeat a caption,
  paragraphs that explain what the figure shows.
- **A page opens with its terms.** First the definition of every term the page introduces, the term in bold,
  then a figure that shows where it stands (`TermPath`: its path with it lit), then the code. A story about the
  box office comes after the terms, not instead of them.
- **A general concept is defined in general words.** The box office is only the example: a definition names no
  concert, seat or fan. "Every change of one concert goes through its aggregate" was sent back; the definition says
  "its commands run one at a time", and the example follows as an example: "In the box office an aggregate is one
  concert with all its bookings."
- **The common format of a page.** A title (`#`), then an introduction: the idea of the page and its terms, in
  bold, in one or two paragraphs; then its figure (`TermPath` on the page of a part). The rest stands in sections
  (`##`), each a sentence or two and a scene or a figure. On a page that declares a part, the first section shows
  its code and is called **In code**, the same on every page, so that the reader knows it (a page that declares two
  parts names each section by its part instead: "A view", "A query"); what a reader does with
  the part (Executing a command) or how it is kept (In the event store) is a section of its own after it. A section
  title follows the rules of a title below; the owner may rename them.
- **One idea per page.** He split a page in two "so that it is easier to read", and later merged two that said one
  thing.
- **Code only as a scene over a real file.** None in Why and none in the cards: names of commands and events only.
  The one exception is the old side of a diff (`@was` of a `scene-diff`): the tree holds one release, so the code
  that is gone is written in the page, from the history of git, and only the new side fails the build when stale.
  A declaring page shows the smallest fragment of `demo/ticketing-example` that declares the part, as a code scene
  (a `scene` fence), never a copied block: when the example changes, a stale scene fails the build. Quote only the
  lines that carry the idea, not whole functions: `@lines` picks single lines, a gap shows as a hatched break, doc
  comments are left out (the page explains), and a derive list keeps only the derives of cqrsx, first, with the rest
  folded: `#[derive(Events, …)]`; a list without one is left out. A scene of more than about 15 lines asks to be cut.
  A "what if…" page shows code only when one line of it is the answer.
- **A decision is shown whole.** The 15 lines give way where every line is the idea: `impl Decide` of `BookSeat`
  stands with all its rules ("it is fine to show all the rules; just mark them with different colours, so that it
  is easier to read"). Each rule is a block of its own, with one clause for a note (what must hold, or which
  rejection is the answer). The colours tell the outcomes apart, not the neighbours: every rule ends in a
  rejection, so the rules are orange, never blue between them, and the one good outcome, the event that ends the
  decision, is green. The rules that the concert and its hall answer share one orange; the rule that also reads the
  settings (`ConcertRules`) takes the second shade (`@block:darkorange`), and its note says why it differs. Blocks
  of one colour touch: a hairline drawn between them was removed at once.
- **`apply` is shown the same way: whole, one block per arm.** On An event the header `impl Aggregate for Concert {`
  stands above it, the types folded into one comment of the scene. The arms take the colours of the entities they
  change on Aggregates: indigo for the concert's info, green for a booking added, amber for a booking removed.
- **A scene never leaves a statement open.** A shown `impl … {` without its `}` looks careless, the owner said, and
  asked that it never happen. The engine sees to it: a shown line that begins a statement brings the lines that end
  it (`}`; `) -> T {` and `}` of a function; the last call of a chain), with a break before them for what is skipped,
  and a fragment that still leaves a bracket without its pair fails the build. So show a statement from its first
  line, and mark an arm or a body with `@block`, which takes its closing line too.
- **One scene for one kind of thing.** When a fragment shows parts of different roles, give each its own scene with
  a sentence before it: on Aggregates, the entities (`ConcertInfo`, `Booking`), then the aggregate itself (the
  root and its `impl Aggregate`).
- **A cut is a hatched break, never a `// …` comment; leave as few as the truth allows.** The owner found the
  `// …` marks of the aggregate's scene "visual noise", later said he does not like such comments in the code at all,
  and liked the hatched empty line of the diff: the engine now draws every part a scene skips inside a body as that
  break, an empty line hatched over the whole width of the block. Rather show the two lines that would be skipped
  (`const TYPE`, `type Id`: he missed them). A comment with words stays a comment, because it says what is skipped
  ("of course we keep them"). A body that another page shows in full is folded with `@fold`, and the text under the
  directive stands in the body as a comment that says what the body is about
  (`// how every event changes the concert`). A text under `@show` or `@lines` is a comment above the fragment (above
  its first line a reader sees, past a hidden doc comment), for where the fragment stands when its surroundings are
  not shown (`// an API entry point of the application` over the call that executes a command). Between two whole
  items of a file the engine puts a blank line by itself; inside a body the break stays, because there it is the
  truth.
- **Names of the code that each need a word get a list under the scene**, seen at once, not a note that waits for
  the pointer: the name in code, a colon, one clause (`Id`: the id of one concert, the key of its events). The six
  items of `impl Aggregate` are explained so, and the block is not marked as well: one explanation, one place.
  Say what a name is in the model, not what the aggregate does with it, and show how the names depend on one
  another: `Command` is a request for a change, and `Event` and `Rejection` stand under it, as a nested list, as
  the two results of that request ("what the aggregate can be asked for / answer with / refuse" was sent back).
- **A sentence before a scene says something or is not written.** "What the aggregate holds:" was cut as of
  doubtful use; "as the entities of an order are in Real-world actions" gave way to the statement itself ("The
  entities in code: …"). Do not send the reader back to another page for what one clause can say here.
- **A title is short and true to its page.** It fits one line of the menu and says what the page holds, without
  judging more than the page shows: "Why CRUD is not enough", not "why CRUD is bad"; "Real-world actions", not
  "queries" for a page mostly about actions (a word of the vocabulary keeps its meaning in a title too). Sentence
  case. Titles are his: propose two or three, with one recommended, and let him pick. A page that stands in the
  menu among chapters is named as they are, in the plural and without an article: "Aggregates" and "Commands"
  next to "Events" and "Tasks"; a page inside a chapter keeps its article ("An event"), which also tells it from
  the card of the term ("Event").
- **A caption of a slide** is the pattern or the action in one sentence, then one line for every element lit on the
  slide: what that element answers for there. Say what it is, not how it works: "is the true state of its
  entities" rather than "gets its state from its events".
- **The examples.** The introduction uses a student (a CRUD entity: `name`, `groupId`, `year`) and an order (an
  aggregate of four entities, actions `PlaceOrder`, `PayOrder`, `ShipOrder`). The pages about the engine use the
  box office of `demo/ticketing-example`, the code the reader downloads.
- **A price carries its sign.** A number that is a price, a total or a refund is written with the euro sign before
  it and no space, as the UI of the example prints it: `€50.90`, `€120`; in the text and in the figures alike. A
  value quoted from the code or from stored JSON stays as it is written there (`"price":120`, `price_cents: 5090`),
  and a sentence that names both units in words keeps them ("120 euros become 12 000 cents").
- **Words** come from the cards of the vocabulary and from `doc/components.md`; a new term gets a card before a
  page uses it.
- **No pronoun with two readings.** When "it", "its" or "they" could point at two nouns of the sentence, name the
  noun again: "a command asks the aggregate for one; the aggregate checks its rules", never "asks it for one; it
  checks". Repeating a word is cheaper than a reader who has to guess.
- **A rule of the business is one plain sentence, its example one case with numbers.** Say it in the verbs of the
  example (a fan books, cancels, pays): "A refund returns what the fan paid", then "Dino cancels E1 and gets €50
  back". A figure of speech reads as a riddle: "a ticket on its way still arrives" and "the books are never
  corrected" were sent back as confusing.
- **Link a related term once per page**, at its first mention, to the page that explains it, or to its card where
  no page does. The term the page defines is in bold, not linked. Links are welcome in the text and never in a
  figure.
- **An example that names Fox, Panda or a seat links to Example app**, at that first mention: in "the words of
  the business: book seat B4 for Fox" the words "the business" are the link. A reader who came from a search does
  not know who Fox is or what B4 is.
- **Links inside the site are routes from its root** (`/concepts/view`), never relative: a card also opens in the
  side panel of a diagram on another page, where a relative link leads astray.
- **The key page of a part is starred in the menu**: its text in `config.mts` is
  `<span class="sidebar-key">…</span>` (bold, a star before it, `theme/custom.css`). One per part at most.
- **A service page has a gear in the menu**: `<span class="sidebar-gear">…</span>`, drawn in the colour of its
  text, so it does not call for attention (Configuration, last in Getting started).
- **A page the reader may skip has a bookmark in the menu**: `<span class="sidebar-bookmark">…</span>`, an outline
  bookmark in the colour of the site before a title of plain weight. It is quieter than the star on purpose: the
  star says "the most important page", the bookmark "do not skip this one". The owner found the bold star too loud
  for this; do not make a second mark bold.
- **No "next" and no "soon"**: VitePress puts the links to the previous and the next page by the order of the menu.

## Figures

The owner designs the figures: he names the blocks, the fills, what changes from slide to slide. Draw what he
describes, exactly, and then say what was added to it.

- **A figure stands still.** A slide changes what is lit, never where things are. A triangle that really turned,
  its words travelling between places, was stopped at once ("the head spins"). Bring one part forward and let the
  rest wait in grey; open a detail on one slide and hide it on another.
- **Moments that fit one picture stand in one picture.** The owner asked that a figure of three buttons, three
  moments of one story, be shown "simply, on one slide". `EventStrip` with `rows` does it: the events stand once, on
  top, and every moment is a row under them, its words on the left, what it takes and reads under the events. Buttons
  are for states that cannot be seen together.
- **Slides are buttons, not a slider.** `OperationBar.vue` is the one bar of all the figures with slides: the
  operations of CRUD, the actions of a business and the three patterns are chosen the same way. The first slide is
  pressed from the start; there is no "whole picture" state.
- **Code has no slider.** A code scene shows the whole fragment with its important blocks marked, light blue and
  light orange in turn so that neighbours stay apart. Where the blocks are entities, a block takes the colour of its
  entity instead (`@block:indigo`, `@line:green`), the colours of the entities of an order, and the text says which
  colour is which. Pointing at a block (tapping it on a phone) deepens its colour
  and shows below the code why it is marked: one short note per block, its first words in bold.
- **Colour has one meaning in a figure, and the same in its neighbours.** In the introduction a colour is an entity:
  a field stands in a light block of the colour of the entity it belongs to, the entity itself is filled with that
  colour, what takes no part is grey. On the map of the engine and where its parts are named, a colour is a part:
  command amber, event green, read side sky, tasks plum.
- **What is lit must be seen at once.** One cue is not enough: the part in front has a band of light under it, its
  line in the colour of the selection, its name as a filled pill, its words in colour with an example; the rest is
  pale.
- **A figure never leads to another page.** No part of a diagram is a link, and no panel of a diagram offers one:
  the reader stays on the page, and what a part is is told in place: a line under the figure says what the
  part of the page is, and, while the pointer rests on another part (a tap on a phone), what that one is; the part
  deepens its colour as the hint. The owner had the links of a figure removed and asked that none be added again.
- **A mark that needs an explanation is a defect.** He asked what a dashed line was for; the answer was to make it
  explain itself (its two names side by side, on both sides of the line) or to remove it. Labels that belong
  together stand together.
- **The picture must be true before it is tidy.** A neat symmetry that puts a boundary in the wrong place will be
  questioned ("is it really so?"). Check the model behind the picture against the engine.
- **Names only, no values**, in the figures of the introduction: `orderId`, not `1042`.
- **A whole thing he set aside is removed, and the plan says where it is**: the page and the figures only it used
  leave the site, and the plan names them with the commit that still has them, so that an idea can be taken back.

### Building a figure

- A figure is a Vue component with its data inside; a page only places it (`<CrudSlides />`).
- The figure of a "what if…" page is `WhatIf`: the participants in lanes, the steps going down, a case per button.
  Its scenes are data in `theme/what-if.ts`; a step takes the colour of what it carries, as on the map.
- A part of the engine is named, exampled, explained and coloured once, in `theme/parts.ts`; every figure that shows
  parts of the engine (`TermPath`, `EngineMap`) takes them from there, so a part reads the same on every page.
- Place the words in percent of a canvas with a fixed `aspect-ratio`, and draw the lines in an SVG over it with the
  same `viewBox`. With `preserveAspectRatio="none"` the SVG stretches like the percentages do; give its lines
  `vector-effect: non-scaling-stroke`.
- Words are HTML over the SVG, not SVG text: SVG text shrinks with the drawing and cannot be read on a phone.
- `.vp-doc` styles `p`, `ul`, `li`, `code` and tables. A scoped rule of the component wins, so reset margins,
  bullets and code colours there.
- A page without the outline (`aside: false`) is as wide as a figure of three columns needs; prose on it keeps a
  readable measure through `theme/custom.css`. Use a container query, not a media query, where the layout depends
  on the width of the figure: the menu changes that width at viewport sizes of its own.
- Every figure must work on a phone, in the dark theme, and without sideways scroll. Drop the detail that does not
  fit a phone (the verbs of arrows) rather than shrink everything.

## Checking

From `doc/site`:

```bash
node_modules/.bin/vitepress build --outDir <dist> # dead links and stale code scenes fail the build
node ../../.claude/skills/docs-site/scripts/check-pages.mjs <dist> <screenshots> [route ...]
python3 ../../.github/scripts/check-links.py      # routes of the site and their anchors, in the markdown
```

Build into a directory outside the repository: `doc/site/.vitepress/dist` may be the owner's. Never drive his
running `npm run dev`.

`check-pages.mjs` opens every page (or the routes given) as a desktop, a phone and a desktop in the dark theme. It
reports errors of the page, sideways scroll, and, for every slide of every figure, texts that overlap or leave the
figure. It also saves a screenshot of every page and every slide. **Read the screenshots**:
a clean report does not say that a figure looks right. Screenshots have caught a map too small to read, a label
lying on a word, and code blocks that were empty only because the machine had no font.

What the checks do not see: a link written inside a Vue component (only the markdown is checked), and a wrong
picture that is laid out well.

The script needs `playwright-core`, a development dependency of the site (`npm ci` installs it), and its browser,
`npx playwright install chromium-headless-shell`. On a machine without the system libraries of Chromium or without
any font, the browser does not start or draws empty code blocks: unpack the libraries and a font somewhere and
point `LD_LIBRARY_PATH` and `FONTCONFIG_FILE` at them.
