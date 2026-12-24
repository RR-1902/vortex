# Vortex web: design

What the site looks like, why, and how each decision was checked. Numbers in this file were measured on the
built site (`npm run build`, `npm run preview`) unless a line says otherwise; the measuring scripts and their
limits are described under [How things were measured](#how-things-were-measured).

## Art direction

An atlas of the order log. The market page is one plate: price runs up, the order log runs across, and the
colour of each cell is the quantity that was waiting at that price after that record. A crash is a hatched band
where no book existed; the book on its right edge is the one that was rebuilt. Paper and ink carry everything
else, and colour is only ever data: teal is a bid, madder is an ask, ochre is money that is locked, brass is a
snapshot. The reader's own order is drawn in ink. Headings are Cormorant Garamond at its text weight, as on a
map's title block; everything you read or compare is Geist with tabular figures. Nothing glows and nothing has a
shadow. An order's page is a ledger sheet: one row per event, a bar for what is still locked, a double rule under
the total.

Light paper is the designed default; dark is a stored choice with the same roles. The tour and the 3D views are
always the night scene.

## Pages

| Page | The one thing it shows | Where its numbers come from |
| :--- | :--- | :--- |
| Market `/` | the book survives a crash of the engine | `src/market/session.ts`: one `Exchange` simulator with a scripted opening of 480 records, then random flow. "Differences" compares the recovered book with a second engine that replayed the whole log and never stopped |
| Order `/orders/:id` | every cent of one order has a row | `src/market/account.ts` reads the simulator's log and ledger; "Deliver again" really re-delivers the trade and reports the rows written |
| Tour `/tour` | one order, end to end, in 3D | the same simulator class |

## Tokens

All in `src/styles.css`, declared once on `:root` and overridden by `:root[data-theme='dark'], .dark`.

**Colour roles** (light / dark)

| Token | Light | Dark | Role |
| :--- | :--- | :--- | :--- |
| `--bg` / `--surface` / `--sunk` | `#eef0ea` / `#fafbf7` / `#e2e6de` | `#0a1514` / `#101e1c` / `#06100f` | page / plate and panel / well |
| `--ink` / `--ink-2` | `#1c2422` / `#46514d` | `#edf1ea` / `#adbbb5` | text / secondary text |
| `--line` / `--line-strong` | `#c0c8be` / `#6c7772` | `#2e4441` / `#71877f` | rule (decorative) / boundary of a form control (3:1) |
| `--accent` | `#1c2422` | `#edf1ea` | the system, the primary button, focus: ink itself |
| `--bid` / `--ask` | `#1f6f78` / `#a23b4a` | `#5cc4c6` / `#ee8c96` | buy side / sell side |
| `--hold` | `#80560c` | `#e7b45a` | locked funds, in-flight work |
| `--struct` | `#8a5a22` | `#cf9d5c` | snapshots of the book |
| `--acct-1..4` | `#1c2422 #80560c #2b5f8c #7b4377` | `#edf1ea #e7b45a #8abbe6 #d8a0d2` | the four demo accounts |

The 3D scenes use the same hues as numbers in `PALETTE` (`src/world/book3d.ts`).

**Type**

| Token | Value | Use |
| :--- | :--- | :--- |
| `--display` | Cormorant Garamond 500, lining figures | headings, big figures, totals |
| `--body` | Geist Variable | everything else; numbers are tabular |
| `--mono` | IBM Plex Mono 400 | code and identifiers only |
| `--t-hero` | `clamp(2.7rem, 5.4vw, 4.6rem)` | the tour's `h1` |
| `--t-2` / `--t-3` / `--t-4` | up to `2.3rem` / `1.5rem` / `1.25rem` | section and panel headings |

**Spacing** `--s-1 .. --s-8`: 0.25, 0.5, 0.75, 1, 1.5, 2.25, 3.5, 6 rem. Page width `--page` 84rem, gutter 1.25rem
(0.9rem under 640px). **Radius** 2 / 3 / 4 px (`--r-sm/md/lg`).

**Motion**

| Token | Value | Use |
| :--- | :--- | :--- |
| `--d-fast` | 120 ms | hover colour, press |
| `--d-base` | 220 ms | switch thumb, nav underline, ladder bar, ticket hover |
| `--d-slow` | 480 ms | arrival of a ticket, a trade row, a notice; rail progress |
| `--d-reveal` | 800 ms | heading words, benchmark bars (one-shot) |
| `--e-out` | `cubic-bezier(0.16, 1, 0.3, 1)` | everything that arrives |
| `--e-in-out` | `cubic-bezier(0.65, 0, 0.35, 1)` | loops (skeleton shimmer) |
| press | `scale(0.97)` | buttons; `0.94` on small round ones |
| scroll damping (3D) | `1 - exp(-5.2 * dt)` | camera only; never the page |

Only `transform` and `opacity` are animated, plus colour on hover. Under `prefers-reduced-motion: reduce`
every animation and transition is off (`animation: none; transition: none`), and every element's resting
style is its complete visible state, so nothing is lost with the motion.

## The tour (`/tour`)

This was the Home page until the market page replaced it. In the text and measurements below, "Home" means the tour.

One persistent three.js scene, 98 units long, with the pipeline laid along the X axis in the order an order
meets it. Native scroll is the only input: `conductor.ts` turns `scrollY` into a chapter number such as `3.4`
(the same scroll position always gives the same number), the camera follows a Catmull-Rom path through one
authored viewpoint per chapter, and the copy is ordinary HTML that scrolls over the pinned canvas.

Everything visible stands for something:

| On screen | Means |
| :--- | :--- |
| pale ticket with a light stub | the one order being followed; the stub is its owner |
| three frames it passes through | the gateway's checks: authenticate, assign the order id, record the Idempotency-Key |
| amber slabs on four pedestals | open holds in the risk store, one slab per hold, stacked per account (live count from the simulator) |
| amber frame that attaches to the ticket | this order's own hold; it stays on until the order is matched |
| row of cells | the order log, newest offset on the right; the lit cell is where this order was written |
| terraced blocks either side of a white line | the engine's book: one block per resting order, length = quantity left, oldest at the front, one terrace per price level, bids one side of the spread and asks the other; the small coloured stub is the owner |
| bright bolt leaving the book | a trade, leaving from the front of the best level on the maker's side |
| two rows of tokens | the settlement stream (amber = hold, white = trade, grey = order event) and the market-data topics (teal/madder = book change by side, white = trade) |
| two stacks of thin rows | ledger rows, debits on the left and credits on the right; amber rows are the LOCKED bucket |
| amber arc back to the pedestals | risk sync: spends and frees holds in the risk store |
| fan of points | WebSocket subscribers of the market-data gateway |
| small moving dashes | commands and events in flight on each connection |

The book, the holds, the two token rows, the ledger rows and every counter in the copy are read from a real
`Exchange` (the same simulator class the Playground uses) that takes one random action about every 1.15 s.

Chapters (`src/world/chapters.ts` is the single ledger for copy, camera and light):

| # | Chapter | Camera position → target | Light and grade |
| :--- | :--- | :--- | :--- |
| 0 | Start (hero) | (-8.5, 3.3, 9) → (1.2, 1.5, 0) | cold violet, fog 0.020 |
| 1 | Gateway | (3.5, 3.6, 10.5) → (11.5, 1.5, 0) | violet, fog 0.020 |
| 2 | Funds hold | (17.5, 6.2, 12) → (24.5, 2.2, -1.2) | warm amber tint |
| 3 | Order log | (29, 3.4, 9.5) → (39.5, 0.9, 0) | steel blue, fog 0.024 |
| 4 | Matching (double length) | (49, 13.5, 18.5) → (61, 0.4, -0.2) | neutral, most light |
| 5 | Settlement stream | (69, 4.2, 10.5) → (79.5, 0.9, -1.2) | violet |
| 6 | Ledger, risk, feed | (86.5, 8, 15.5) → (97.5, 1.4, 0) | green-teal |
| 7 | The whole path | (120, 17, 27) → (64, 0, -2) | cold, fog 0.006 |

On screens narrower than 760px the camera is pulled back 1.95× along its own view direction, the field of
view opens by 8°, and the lens is shifted so the subject sits in the upper part of the screen while the copy
rides the bottom. On wide screens the lens is shifted 20% right so the subject clears the copy on the left.

Post-processing, in order: scene → bloom (threshold 0.82, strength 0.75 to 1.0 by chapter) → depth of field
(top quality level only) → grade (per-chapter tint, vignette, 1.2% grain) → tone mapping (ACES) → FXAA.

**Quality levels** (`src/world/quality.ts`), chosen by a governor that watches real frame times:

| Level | Pixel ratio cap | Bloom + grade + FXAA | Depth of field | Events in flight |
| :--- | :--- | :--- | :--- | :--- |
| 0 | 1.75 | yes | yes | all |
| 1 (desktop start) | 1.5 | yes | no | all |
| 2 (touch start) | 1.25 | yes | no | 60% |
| 3 | 1 | no (plain render) | no | 35% |
| draw on change | 1 | no | no | stand still; the scene is redrawn only when scroll, the simulator or the window changes |

A level steps down when the mean frame over a window (45 frames, or 1.2 s if that comes first) is above
its budget: 21 ms for level 0, 25 ms for the two levels that still have bloom. It tries one level up after four clean windows; a level that proved too slow is never tried again.
"Draw on change" is entered when the cheapest level still averages over 50 ms, or ten frames in a row take
over 110 ms.

**Fallbacks.** No WebGL: the stage shows the SVG pipeline diagram with the current chapter's stage lit, the
three.js chunk is never requested, and the status line says so. Reduced motion: the WebGL scene is kept but
draws one composed still per chapter (no travel, no ambient motion, no simulator ticks). WebGL context lost:
falls back to the diagram. In every case the story is the same HTML, the chapter rail works, and there is
exactly one `h1`.

## Slop audit: before → after

Audit of the site as it was at `c2bc9e7`, at 1440 and 375 wide, both themes (skill: `mt-audit-ai-design-slop`).

| # | Priority, class | Finding and evidence | What was done |
| :--- | :--- | :--- | :--- |
| 1 | P1, defect | Benchmarks results tables scrolled sideways at 375px; "Runs", "Produced by" and "Environment" were off screen | Each result is a labelled block under 760px (`.results-table`); the table keeps its semantics on wide screens. Checked: `scrollWidth == clientWidth` at 375 on every page |
| 2 | P2, slop | Card treatment on every block: `.panel` had a border **and** a diffuse drop shadow **and** a 14px radius, 23 times across the site; two layers drew the same edge | One edge only: border, no drop shadow. Panels are kept where they hold a working surface (form, book, table) and removed from the environment table, benchmark charts and the stage counters, which are now separated by rules and space |
| 3 | P2, slop | Accent stripe on one side of a rounded card (`.notice`, 4px left border) | A notice is a tinted message with a tone-coloured edge all round; no side stripe |
| 4 | P2, slop | Pill navigation with a filled active pill; pills also on tags | Navigation is text with an underline that grows; tags are small rectangles (4px), because they are labels, not buttons |
| 5 | P2, slop / motion | Home diagram: nine SMIL packets looping on a fixed 4.6 s cycle, unrelated to what the simulator was doing; labels 10.5 to 12 px in a scaled SVG | Replaced by the scroll world, where what moves is the order you are following and the simulator's own events. The SVG diagram remains as the no-WebGL view and the loading poster, without packets |
| 6 | P2, defect | Heading levels skipped (`h1` → `h3`) on Playground, Live and every lesson | Panel headings are `h2`/`h3` with the same look (`.h3`, `.h4`) |
| 7 | P2, defect | `role="table"` on the depth ladder with no rows or cells (axe: `aria-required-children`); trade tape had no structure; tickets and bitmap cells had names that did not contain their visible text (`label-content-name-mismatch`) | Ladder and tape have `rowgroup`/`row`/`columnheader`/`cell`; visible text now starts every accessible name |
| 8 | P2, defect | Toggle buttons changed their label **and** `aria-pressed` ("Start random orders" / "Stop random orders"), which reads as a double negative | Two labelled switches (`role="switch"`, `aria-checked`) |
| 9 | P2, defect | Reduced motion only shortened animations to 0.01 ms; layout properties were animated (`width` on ladder bars and buffers, `flex-basis` on fund bars) | Reduced motion removes animation; bars scale with `transform` |
| 10 | P3, inconsistency | Page titles sized by three different inline `clamp()` values; dark tokens declared twice | One `--t-1`; tokens declared once |
| 11 | P3, defect | Form-control boundaries at 1.6:1 against their surface in both themes | `--line-strong` (3.4 to 4.2:1) on inputs, selects, segments, tabs, switches |
| 12 | P3, defect | No page title per route, focus stayed on the old link after navigation | `document.title` per page; focus moves to `<main>` |

Left as it was, on purpose: the order ticket, the four account colours, the wording of the lessons, the
zero-based benchmark axes and their "environment + source for every number" rule, the lesson list's large
numerals (they are the lesson numbers), and the quote-style `.takeaway` rule.

Self-audit of the result (same skill, after the rebuild), and what it changed:

| Finding | Fix |
| :--- | :--- |
| Station names floating in the 3D scene collided with the page copy in close-ups and were unreadable in the pull-back | A name is shown only between 15 and 46 units from the camera; up close the copy names the stage |
| Hero ticket, log cell and stream tokens bloomed to white and lost their colour (glow competing with meaning) | Emissive values cut by about half; a trade is the only white thing |
| 4× MSAA on the composer bought little and cost 33 ms a frame on an integrated GPU | Removed; FXAA after the output pass |
| The pinned stage covered the first screen after the story (links there could not be clicked or seen when focused) | Stage and track restructured so the stage unpins exactly at the end of the story |
| Lane slabs of the 3D book were brighter than the orders resting on them | Lanes at 5% self-light, orders at 60% |

## Decision log

Each entry: choice → alternatives considered → why → how it was verified.

1. **Real-time 3D for Home, in three.js.** Alternatives: the existing SVG diagram with scroll-driven
   highlights; a pre-rendered video scrubbed by scroll. Why: the owner asked for it; and unlike a video the
   scene can be driven by the real simulator, so the book you see is a true book. A video would also add
   megabytes and could not show live state. Verified: every chapter looked at in a real browser at 1440×900
   and 375×812; scene is 38 draw calls and about 5,900 triangles (three.js `renderer.info`, plain render path).
2. **Native scroll only; scroll position → state as a pure function.** Alternatives: Lenis smooth scroll
   with GSAP ScrollTrigger (what the cinematic-scroll skill defaults to). Why: the brief forbids scroll
   hijacking, and a pure `progressAt(scrollY)` is reversible and testable. Only the camera is damped.
   Verified: 7 unit tests in `world.test.ts` (same answer forward and backward, clamping, strictly increasing
   anchors); neither library was added.
3. **Copy in real HTML over the canvas, canvas `aria-hidden`.** Alternative: text rendered in the scene.
   Why: screen readers, find-in-page, zoom, translation and the no-WebGL view all need real text. Verified:
   Lighthouse accessibility 100 on Home; axe 0 violations on Home in both themes and both widths; the no-WebGL
   run shows the same text and never requests the three.js chunk.
4. **The book is instanced and shared.** `Book3D` draws all orders in two instanced meshes; the Playground's
   3D tab reuses it with its own small renderer that draws only while something moves. Alternative: one mesh
   per order. Why: draw calls stay constant however many orders rest. Verified: with random flow and the 3D
   tab open the page held p50 16.7 ms, p95 17.8 ms (dev build, see below).
5. **No MSAA on the post-processing buffers; FXAA instead.** Verified by bisecting with flags on an Intel UHD
   iGPU at 1440×900, engine chapter, bloom on: 4× MSAA 49.5 ms per frame; no MSAA 16.7 ms (vsync cap).
6. **Adaptive quality that starts low and earns its way up, with a draw-on-change floor.** Alternative:
   start at best and step down. Why: the first seconds (chunk parse, shader compile) are the worst time to be
   expensive. Verified: 7 unit tests for the governor; Lighthouse mobile total blocking time on Home went
   33,350 ms → 1,350 ms together with decision 7.
7. **Scene starts after `load` + 350 ms; shaders are compiled one object at a time, for both render
   targets, before the first frame.** Why: a shader program's identity includes where it draws to, so
   compiling the scene only for the screen left every program to be rebuilt synchronously on the first
   post-processed frame (one 2.5 s task; 10 s under Lighthouse's 4× throttle). Verified: longest task on
   Home under mobile throttling 10,000 ms → 484 ms.
8. **Dark by default; light kept as a stored choice.** Superseded by 18. Alternative: follow the OS setting. Why: the owner
   asked for a dark-first, cinematic site; a light Home would have a dark scene in a light page either way.
   Verified: contrast of every text/background token pair computed (lowest: light theme bid on its wash,
   4.6:1); axe `color-contrast` passes on all pages in both themes.
9. **Panels keep one edge and gain a pointer light.** The light was removed with 18. A single listener writes two custom properties on the
   panel under the pointer, at most once per frame; the light is a pseudo-element whose opacity fades.
   Alternative: per-panel listeners or a shadow. Verified: fine pointers only, off with reduced motion.
10. **Kinetic headings by word, once, on page titles and story headings only.** Alternative: animate every
    section. Why: one entrance per screen. The full sentence is a visually hidden span, the split words are
    `aria-hidden`. Verified: with reduced motion the computed transform of the words is `none` and
    `document.getAnimations()` is empty.
11. **No count-up on measured numbers.** A benchmark figure that passes through values it never had is a
    small lie on a page whose point is honest numbers. The Home counters are live simulator values instead.
12. **Route and lesson code-splitting.** Initial JavaScript 160.4 kB → 65.4 kB gzip. Cost: a deep link to a
    lazy page needs one more request round; Lighthouse's simulated slow-4G LCP for Playground is 3.0 s
    against 1.7 s before, while the observed render delay in the same runs was 873 ms against 1,330 ms.
    Removing the simulated chain needs `modulepreload` links per route at build time, which is a
    `vite.config.ts` change and was out of scope here.
13. **A pause control for the Home simulator.** Anything that moves by itself for more than five seconds
    needs one (WCAG 2.2.2). It is the round button under the chapter rail; it stops the simulator and the
    events in flight, and scrolling still works.
14. **Fonts: preload the two first-screen files, and metric-matched fallback faces.** Verified: CLS 0 on
    Home, 0 to 0.002 on Playground and the lesson (Lighthouse, both profiles).

15. **No React Bits components.** The owner offered them. Alternatives considered: its text-reveal,
    cursor and animated-list components. Why not: each effect the design needs already exists here in a few
    lines of CSS or a few lines of script, tied to the site's tokens and reduced-motion branch; the library's
    versions lean on GSAP, Motion or OGL, which would add a second animation runtime for no new capability.
    Nothing was copied from it, so there is no licence to record.
16. **Each quality level has its own frame budget.** The top level must hold 60 fps (21 ms); the levels with
    bloom may run at about 40 fps (25 ms) before bloom is dropped, because the grade is most of the look.
    Verified: at rest the scene now stays on level 1 or 2 on the test machine instead of falling to level 3.
17. **Live amounts are formatted and parsed as BigInt at the scale of their unit** (`src/live/amounts.ts`):
    price in 1/priceScale, quantity and base balance in 1/qtyScale, quote balance and a market buy's cap in
    1/(priceScale × qtyScale). Alternative: keep `number` and `toLocaleString`. Why: quote balances were
    shown 10^8 times too large for a market with qtyScale 10^8, and balances can exceed 2^53. Verified: 16
    unit tests, including values above 2^53. Still open: the API client parses JSON into `number`, so a value
    above 2^53 is already rounded before the page sees it; the page says so when it happens.

18. **The market page is Home, on paper.** Alternatives shown as working mock-ups: a trading desk around the kill
    button, and the ledger sheet alone. Why: the claim worth making first is that the book survives a crash, and a
    map of the log is the one picture that shows it; the kill button moved in from the desk and the ledger sheet
    became the order page. Verified: 17 tests in `src/market/session.test.ts`; kill, wait, start again and place
    an order driven in a browser; contrast of every text pair computed (lowest 4.52:1, light bid on its wash; dark
    6.0:1).
19. **The map is one canvas with a text alternative.** 480 records by about 35 prices is some 17,000 cells, too
    many for elements. The canvas has a label that states what happened, the slider reads any record from the
    keyboard, and the ladder beside it is a real table for that record.

## Measured results

These figures were taken on the earlier dark design, before decision 18, and have not been re-measured.


Machine: the development laptop, Intel UHD integrated graphics (ANGLE/D3D11), Chrome headless with the GPU
enabled. **The machine was running other heavy jobs at 100% CPU during every run**, so performance scores
and frame times are pessimistic and noisy; before and after were measured under the same conditions.

Bundle (gzip, `vite build`):

| | Before | After |
| :--- | :--- | :--- |
| JavaScript needed for the first route | 160.4 kB (one chunk, 484.7 kB raw) | 65.4 kB (201.2 kB raw) |
| CSS | 6.9 kB | 9.9 kB |
| Home 3D, loaded after first paint | none | three.js + book 127.0 kB, scene 14.8 kB, simulator 7.6 kB |
| Largest lazy page chunk | (in the main chunk) | Decisions 62.7 kB (the ADR text) |
| New runtime dependency | | `three` 0.180 (MIT), 127 kB gzip as used: the 3D views; lazy |

Lighthouse (performance / accessibility / best practices; then LCP, TBT, CLS):

| Page, profile | Before | After |
| :--- | :--- | :--- |
| Home, mobile | 72 / 100 / 100; 0.8 s, 2,110 ms, 0.016 | 65 / 100 / 100; 3.6 s, 1,350 ms, 0 |
| Home, desktop | 82 / 100 / 100; 0.3 s, 420 ms, 0 | 74 / 100 / 100; 0.7 s, 680 ms, 0 |
| Playground, mobile | 71 / 90 / 100; 1.7 s, 2,080 ms, 0 | 72 / 100 / 100; 3.0 s, 1,090 ms, 0 |
| Playground, desktop | 76 / 90 / 100; 0.2 s, 570 ms, 0.001 | 75 / 100 / 100; 0.9 s, 560 ms, 0.002 |
| Lesson 1, mobile | 77 / 95 / 100; 0.8 s, 1,110 ms, 0 | 68 / 100 / 100; 3.4 s, 1,200 ms, 0 |
| Lesson 1, desktop | 97 / 95 / 100; 0.2 s, 140 ms, 0.007 | 99 / 100 / 100; 0.8 s, 90 ms, 0 |

Read honestly: accessibility is up to 100 everywhere and layout shift is gone, but the Lighthouse
performance score did not improve and Home's went down. Home now runs a WebGL scene, and the lazy pages pay
a simulated extra round trip for their chunk (decision 12).

Accessibility checks:

| Check | Before | After |
| :--- | :--- | :--- |
| axe-core violation nodes, 9 routes × 2 themes × 2 widths (36 runs) | 270 (`heading-order`, `label-content-name-mismatch`, `color-contrast`, `aria-required-children`, `scrollable-region-focusable`) | 0 |
| Keyboard walk, 7 pages: stops without a visible focus ring, without a name, or covered by another layer | not run | 0 of 211 stops |
| Focus after navigation; page title | stays on the old link; one title for every page | moves to `<main>`; a title per page |
| Horizontal overflow at 320, 375, 720 (= 200% zoom of 1440) and 1440 wide, all pages | Benchmarks tables scrolled sideways at 375 | none |
| Lowest text contrast in the tokens | (not computed) | 4.6:1 (light theme, bid text on its wash); dark theme lowest 6.4:1 |

Frame times (production build; `requestAnimationFrame` intervals; 16.7 ms is the display's refresh):

| What | Result |
| :--- | :--- |
| Home, engine chapter, level pinned, 5 s each | level 0: p50 33.3 ms, p95 50.2; level 1: p50 16.9, mean 20.4, p95 33.3; level 2: p50 16.9, mean 20.5, p95 33.6; level 3: p50 16.7, p95 17.1 |
| Home at rest, governor free, three runs | stays on level 1 or 2 (bloom on): mean 18.8 to 23.4 ms, p50 16.7 to 18.3, p95 33.1 to 37.4 |
| Home, one 12 s native scroll through the whole story, three runs | mean 18.9 to 21.7 ms, p50 16.7, p95 33.5 to 34.7, worst frame 100 to 600 ms (one stall when a level changes); the governor ended on level 3 each time |
| Main-thread time per frame inside the scene's callback | 9.6 to 10.1 ms with post-processing, 2.8 ms without |
| Playground, random flow, 10 s | p50 16.7 ms, p95 16.8, p99 17.0, worst 18.7; 16 React commits in 10 s (one per simulator tick, none per frame); 0 ms of long tasks |
| Playground, random flow with the 3D tab open, 10 s | p50 16.7 ms, p95 16.9, worst 17.9 |

So on this integrated GPU, with the machine busy, the scene holds 60 fps only without post-processing; with
bloom it runs at about 50 fps, and depth of field is out of reach. A discrete GPU was not available to test.

## How things were measured

- **Browser**: the installed Chrome, driven headless over the DevTools protocol (`puppeteer-core`), with
  `--enable-gpu --use-angle=d3d11`, so WebGL ran on the real GPU. One browser at a time.
- **Lighthouse** 13.9 through its Node API against `vite preview`; default mobile profile (simulated slow 4G,
  4× CPU) and the desktop preset; categories performance, accessibility, best practices. One run each.
- **axe-core** 4.14 with tags `wcag2a, wcag2aa, wcag21a, wcag21aa, wcag22aa, best-practice` on 9 routes × 2
  themes × 2 widths.
- **Keyboard**: a script pressed Tab through each page and, at every stop, read the accessible name, the
  computed focus outline, and whether the element at that point was the focused one (not covered by a sticky
  layer); then drove the Playground with keys only (switch by Space, tabs by arrows and Home, cancel a ticket
  by Enter, submit the form by Enter) and checked the live region's text.
- **Frame times**: `requestAnimationFrame` intervals recorded by the scene itself
  (`window.__vortexWorld.debug().takeFrames()`), with the quality level pinned for per-level numbers and
  free for the scroll run. Under vsync a frame cannot read faster than 16.7 ms, so these show dropped frames,
  not headroom.
- **Not verified**: Safari and Firefox (not run), a real phone (emulation only), a screen reader (the
  accessibility tree and axe were checked, not a spoken walk-through), 200% zoom beyond the equivalent
  640px-wide layout, any GPU other than this laptop's.

## Skills and references

The work followed the installed design skills: `mt-audit-ai-design-slop` (the audit above),
`mt-no-ai-design-slop` (the gate each change was held to), `mt-build-threejs-scroll-worlds` (world bible,
scene ledger, conductor, fallbacks), `mt-webgl-landing-steering` (one lane: a cinematic scene that shows
system behaviour), `lp-cinematic-landing-pages` and `mt-cinematic-scroll-storytelling` (one number drives
everything; motion tokens for word reveals; their GSAP/Lenis stack was not used because scroll stays native),
`mt-scroll-progress-timeline` (the chapter rail), `mt-staggered-word-reveal` (heading reveal values),
`threejs-postprocessing` and `threejs-performance` (pass order, measuring before optimising),
`as-frontend-ui-engineering`, `jk-better-accessibility`, `lp-micro-motion`, `ek-animation-performance`,
`lp-effect-verification` and `web-perf`.

No external website was used as a visual reference and nothing was copied from one: the layout, the scene,
the shaders (one small grade pass) and all geometry were written for this project, and every model and
texture is generated in code. The only third-party code added is the `three` npm package (MIT).
