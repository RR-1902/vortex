# Vortex web: inspiration and design brief

Scout report for the next design pass on `vortex-web`. It starts from `vortex-web/DESIGN.md` (dark-first
"machine room at night", colour = meaning, one edge per panel, no glass) and answers the owner's request to
push it further: layered, tactile, glass where glass belongs, a real brand mark, custom loaders, richer
micro-interaction.

**How to read the evidence.** "Observed" means I opened the page on 2026-12-21 and read its rendered styles
or looked at a screenshot. "Computed" means I calculated it from this site's tokens. Everything else is a
recommendation. Limits of the session are listed under [Access notes](#access-notes); they matter, because
several desktop screenshots failed and some pages were seen only at about 750 px wide.

**Idea and technique only.** Nothing here is a licence to copy a site's layout, artwork, copy, shaders or
code. Numeric values quoted from other sites (blur radii, alphas, shadow stacks) are evidence for what
ranges work; the values to ship are the ones in the [glass spec](#3-glass-system-spec), derived for this
site's tokens. No fonts, images, models or code were downloaded.

---

## 1. Recommended art direction

**"Machine room at night, seen through the control-room glass."** Keep everything that already carries
meaning: deep ink surfaces, teal = bid, raspberry = ask, amber = locked, violet = the system, Bricolage
Grotesque for display, IBM Plex for reading, the order ticket as the recurring object, and the rule that
only data glows. Add one new idea: **two materials instead of one.** *Instrument* surfaces (book ladder,
tape, tables, lesson prose, ADR text, charts) stay opaque, flat and single-edged, exactly as now, because
people read and compare on them. *Glass* is a second material reserved for things that float above
something alive: the site header, the Home chapter HUD over the 3D world, the order ticket when it sits
over the 3D depth view, the command palette, tooltips and toasts. Glass gets a proper construction (tinted
blur, luminous top edge, hairline outer edge, soft two-part shadow, a trace of grain) and a strict text
contrast floor. Between the two sits a small elevation scale so depth is systematic, not ad hoc. The brand
gains a mark that is drawn from the order book itself and doubles as the loader. Motion stays on the
existing tokens (`--e-out`, 120/220/480 ms) and adds three signatures only: the ladder-V loader, a tick
flash on live numbers, and view transitions between routes. This amends two lines of `DESIGN.md` rather
than discarding it: "one edge, no shadow" becomes "one edge at rest, edge + shadow when floating", and "no
glass" becomes "glass only on floating chrome over live content".

One process note for the review loop: the installed `vectorlab-ux-skills:anti-slop` skill rejects
glassmorphism outright. The owner has overridden that for this pass; reviewers should judge glass against
section 3, not reject it on sight.

---

## 2. References

### (a) Premium developer / infrastructure product sites

| Site | What is excellent (observed) | Transferable idea |
| :--- | :--- | :--- |
| [Linear](https://linear.app) | Near-black neutral page `rgb(8,9,10)`, one sans (Inter Variable) at an in-between weight (590) with slightly negative tracking. Header is `backdrop-filter: blur(20px)` over a transparent background. Secondary buttons are tiny glass: 5% white fill, `blur(4px)`, and a four-part shadow: inset 1px ring at 3% white, inset top highlight at 4% white, outer 1px ring at 60% black, soft 4px drop. Status badges are accent at 20% alpha with `blur(8px)`. | The **edge recipe**: inner light ring + top highlight + outer dark ring is what makes a control look machined on a dark page. Use it for Vortex buttons, segments and tags. Variable-font weights between the usual steps (Bricolage and Plex both allow it). |
| [Raycast](https://www.raycast.com) | The clearest glass on the list. Floating nav capsule: `blur(20px)`, a 137° gradient fill from 60% to 75% alpha of near-black, 1px border at 6% white, 16px radius, `inset 0 1px 1px` white 15% highlight plus `0 6px 20px -4px` black 60% drop. Cards: 44% black, a faint radial highlight at the top centre, 8% white border, `inset 0 0.5px 0` white 30%. Shadows are stacked ladders (1px, 2px, 4px, 7px offsets with falling alpha). Coloured glow is used once, on the announcement chip. Page `rgb(7,8,10)`, 64px/64px headline at weight 600. | **Fill alpha is high (60–75%), not the 10–20% of tutorial glass.** Gradient fill, not flat. Highlight on the top edge only. One glowing thing per screen. |
| [Resend](https://resend.com) | Pure black page, a serif display face (96px, weight 400, line-height 1.0) against a sans body, and one dark, glossy 3D object lit by a single streak of light. Almost no colour. The one glass control: `blur(25px)`, transparent fill, 2px border at 5% white. | Type contrast by *family* gives personality without colour. A 3D object can be mostly dark and still read, if one rim light defines it: relevant to the Home scene, where blocks compete with copy. |
| [Vercel](https://vercel.com) | Geist Sans, 64px/64px headline at weight 400 with very tight tracking (−0.06em), on a light neutral `#fafafa`. No backdrop-filter found on the first screen. (Style probe only; the screenshot failed.) | Tight tracking at display size, normal tracking at text size. Light theme with no glass at all is a valid light-mode answer for Vortex. |
| [Stripe](https://stripe.com) | Light theme. Thin display weight (300), a two-tone headline (first sentence dark, continuation in a muted second colour), a WebGL colour ribbon that passes behind the header, and a live counter in the hero ("Global GDP running on Stripe"). No backdrop-filter on the first screen. | The **two-tone sentence** as hierarchy inside one headline. A live number in the hero as proof: Vortex already has real simulator counters and should promote one to the hero. |
| [Railway](https://railway.com) | Page colour is a violet-tinted near-black `rgb(19,17,28)`, not neutral. Inter at weight 450. One glass pill (`blur(16px)`, 20% black). (Seen at ~750 px.) | Tinting the neutrals toward the brand hue: Vortex already does this with ink-blue; keep it. |

### (b) Trading and market-data interfaces

| Site | What is excellent (observed) | Transferable idea |
| :--- | :--- | :--- |
| [Hyperliquid](https://app.hyperliquid.xyz/trade) | Teal-tinted near-black `rgb(13,23,28)`. Every number is 12px with `tabular-nums lining-nums`. Three text colours only in the book: neutral `rgb(209,217,219)`, bid `rgb(32,169,127)`, ask `rgb(237,112,136)`; price is coloured, size and total are neutral. Depth is a tinted bar behind each row. A full-width spread row (absolute and percent) separates asks from bids. Layout at 1280: chart about 62%, book 18%, ticket 18%; positions in a tabbed strip below; connection status dot bottom-left. Ticket order: margin mode → order type tabs → Buy/Sell segment (filled with side colour) → size → options → one full-width primary button at the bottom → derived values (liquidation price, order value, fees) under it. **No glass anywhere.** | The ticket's reading order and the "derived values under the button" block. Colour only the price column. A spread row with both units. A persistent connection indicator for the Live page. |
| [Kraken Pro](https://pro.kraken.com/app/trade/btc-usd) | Near-black `rgb(5,5,6)`. Numbers in a mono face, labels in a sans, both 12px, column heads 10px in a grey `rgb(133,134,155)`. Side buttons are 28px high with a 2px radius; the active side is a 24% tint of its colour with the full colour as text, not a solid fill. Empty book cells show a dash placeholder until data arrives, so the grid never changes size. "Ctrl+K" is in the header. `backdrop-filter` count on the whole page: **0**. (Style probe and text only; screenshots were blocked.) | Dash placeholders at final size as the skeleton for the ladder. Tinted (not solid) selected state for dense controls. A visible ⌘K hint. Proof that pro terminals do not put glass on data. |
| [TradingView chart](https://www.tradingview.com/chart/) | The last price is a filled label pinned to the price axis with the bar countdown under it; a dotted line runs from it across the chart. Tools are a single icon column. (Seen at ~750 px, light theme.) | A pinned "last trade" label on the depth view / ladder axis instead of a floating number. |
| [dYdX](https://dydx.trade/trade/BTC-USD) | At phone width the primary action is one full-width button pinned to the bottom, and chart overlays ("Order Lines", "Buys/Sells") are labelled switches. (Seen at ~770 px only.) | On the Playground under 760 px, pin the submit button; keep optional layers as labelled switches (already the site's pattern). |
| [Bookmap](https://bookmap.com) | Opened, but the page was a seasonal promotion; the heat-map product UI was not visible. | Nothing taken. Listed for completeness. |

Binance's trade page did not load (timeout), so it is not a reference.

### (c) WebGL / scrollytelling

| Site | What is excellent (observed) | Transferable idea |
| :--- | :--- | :--- |
| [Igloo Inc](https://www.igloo.inc) | A single flat fog colour, a very small glyph-like progress readout in the centre while loading, then a wireframe object resolving out of the fog. Extreme restraint: one hue family, tiny type. Took roughly 8 s to show geometry on this machine. | Fog as the legibility device: text sits on a near-uniform field and the scene emerges behind it. Vortex already fogs per chapter; raise fog under the copy column rather than adding a scrim box. |
| [Lusion](https://lusion.co) | Preloader is two elements: a short determinate bar in the centre and a large three-digit odometer counter rolling in the bottom-left corner. **On this machine it was still loading after about 25 s and I never reached the scene.** | The rolling-digit counter is a good determinate readout. The 25 s wall is the warning: never gate content on the 3D. Vortex's "HTML first, scene after `load` + 350 ms" is the better model; keep it. |
| [Resend](https://resend.com) (hero) | 3D object occupies the right 45%, copy the left 45%, and they never overlap at 1440. | Matches the existing "lens shifted 20% right" rule; hold it at every chapter. |
| [Codrops: Atelier UI](https://tympanus.net/codrops/2026/10/21/atelier-ui-webgl-dom/) | One fixed full-screen canvas behind the page; DOM elements are measured once, cached in page coordinates, and re-measured only on resize; real text stays in the DOM for accessibility; post-processing can be switched off per element; route transitions wait for the next page's GPU assets; reduced motion turns the transition into a fade. | Confirms the site's architecture. New idea to take: **preload on hover** for the lazy route chunks (a fix for decision 12's extra round trip). |
| [Codrops: parallel page transitions](https://tympanus.net/codrops/2026/10/08/building-parallel-page-transitions-with-gsap-and-react-router/) | Outgoing and incoming pages mounted together, outgoing marked `inert`; leave 0.3–0.4 s, enter 0.45–0.7 s, incoming starts at 50% of the leave; persistent elements (a canvas, the header) animate separately; focus management is left to the developer. | Timings and the `inert` rule for Vortex's route transitions, done with the View Transition API instead of GSAP. |

I also opened the [Awwwards three.js collection](https://www.awwwards.com/websites/three-js/) to check what
is current; I did not open the individual entries, so none is cited as a reference.

### (d) Interactive explainers

| Site | What is excellent (observed) | Transferable idea |
| :--- | :--- | :--- |
| [Bartosz Ciechanowski, "Mechanical Watch"](https://ciechanow.ski/mechanical-watch/) | Text is IBM Plex Sans 19.2px on a 1.6 line-height in a 704px column (about 70 characters) on `#f8f8f8`. 93 small canvases, one per idea, each directly under the paragraph that needs it, each with its own pause button and one slider. Part names in the prose are coloured to match the part in the figure. A "globally pause" link near the top. | **One figure, one control, one idea.** Colour-coded terms in prose that match the figure: Vortex can colour "bid", "ask", "hold" and account names in lesson text with the existing tokens. A global pause for all lesson animations. |
| [Sam Rose, "Load Balancing"](https://samwho.dev/load-balancing/) | 18.7px text, 28px line-height, 748px column. Each simulation sits in a soft rounded tray with a speed slider (slow/fast icons at the ends) and a play button. Terms in the prose carry a small coloured shape that is the legend for the simulation ("■ load balancer", "● requests"). Light/dark toggle. | The inline legend glyph. A speed control on every simulation: the Playground's random flow and the lesson demos should share one speed/pause control. |
| [Red Blob Games, "Introduction to A*"](https://www.redblobgames.com/pathfinding/a-star/introduction.html) | Phrases inside the prose are small buttons that switch the neighbouring diagram to the state being described. | **Prose that drives the figure.** In lessons: "submit a market buy for 3" as an inline button that performs it in the embedded book. |
| [PlanetScale, "B-trees and database indexes"](https://planetscale.com/blog/btrees-and-database-indexes) | Monospace body, table of contents control, and "View sandbox" buttons that open the interactive version of a figure. (Seen at ~750 px.) | A "open this in the Playground" hand-off from each lesson figure, carrying the figure's state. |

---

## 3. Glass system spec

### 3.1 What convincing glass is made of

Six layers, bottom to top. The observed sites that do this well (Raycast, Linear) use all of 1–5.

1. **Backdrop filter**: blur, plus saturation so colour behind survives the blur instead of going grey.
2. **Tint**: the surface colour at a *high* alpha, as a gentle gradient (lighter top-left, denser
   bottom-right). This is what guarantees text contrast. Tutorial glass at 10–20% alpha is the failure mode.
3. **Luminous inner edge**: `inset 0 1px 0` white at 8–15% on the top edge only (light comes from above),
   optionally a full inset 1px ring at 3–4%.
4. **Hairline outer edge**: 1px at 6–10% white on dark, or a `--line`-based colour; on dark pages an extra
   outer 1px ring of black at 40–60% separates glass from a bright scene.
5. **Shadow**: two parts, a tight contact shadow and a wide ambient one. Glass with no shadow looks like a
   sticker.
6. **Grain**: a static monochrome noise at 2–4% opacity, `mix-blend-mode: overlay` or `soft-light`, as a
   pseudo-element. It hides banding in the blur and gives the "frosted" tooth. Never animated.

Optional, sparingly: a **specular gradient** (a faint radial highlight at the top centre, as on Raycast's
cards) and a **scene-coloured tint** (see 3.4).

Technique notes from sources:

- `backdrop-filter` only samples pixels directly behind the element, so a thin bar reacts abruptly as
  content passes its edge. Josh Comeau's fix is to put the filter on a child that extends beyond the bar
  (for example `height: 200%`) and trim it with `mask-image`, with `pointer-events: none`; his thick-glass
  edge is a second, thinner element with a smaller blur and a brightness boost (main `blur(16px)`, edge
  `blur(8px) brightness(120%)`). Fallback in his version: opaque 0.95 alpha outside `@supports`, about 0.5
  to 0.6 inside. ([source](https://www.joshwcomeau.com/css/backdrop-filter/))
- "Liquid glass" refraction is an SVG `feDisplacementMap` fed by a displacement map, with separate passes
  for edge highlight and chromatic fringe. As `backdrop-filter: url(#filter)` it works in Chromium only.
  Aave's cross-browser version instead filters a *copy* of the content under the lens and needs workarounds
  (Safari caches filter output by id; Safari will not filter live video, so they fall back to WebGL).
  ([Aave](https://aave.com/design/building-glass-for-the-web),
  [Frontend Masters round-up](https://blog.master.dev/liquid-glass-on-the-web/)) Both write-ups note that
  refraction without frosting is only safe when no text sits on the glass.

**Decision: no refraction/displacement glass on this site.** It is Chromium-only as a backdrop filter,
it distorts exactly the thing (the book, the scene) the user is trying to read through it, and it adds a
filter pass over an animating canvas. Frosted glass with a good edge gets 95% of the effect.

### 3.2 Tiers

Tint is the theme's `--surface` (dark `#0d1222`, light `#ffffff`). Values are starting points to verify on
the built site.

| Tier | Where | Blur | Saturate | Tint alpha | Edge | Shadow | Radius |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **G1 chrome** | site header; Home chapter rail and status line | 16–20px | 140–160% | 0.72 → 0.80 gradient | inset top 1px white 8%; bottom border 1px white 7% | none on the header (it is attached to the viewport edge); rail: contact only | 0 (header), 12px (rail) |
| **G2 floating panel** | Home copy/HUD cards over the 3D world; order ticket over the 3D depth view; command palette; popovers | 24–32px | 160–180% | 0.78 → 0.86 gradient | inset top 1px white 12%; inset ring white 3%; outer 1px ring black 50% | `0 1px 2px` black 40% + `0 12px 32px -8px` black 55% | 12px (`--r-lg`) |
| **G3 chip** | tooltips, toasts, the "live" status pill, kbd hints | 8–12px | 140% | 0.85 → 0.90 | inset top 1px white 10%; 1px border white 8% | `0 4px 12px -2px` black 50% | 8px (`--r-md`) |

Grain on G2 only (3%), from one tiny repeating data-URI or an SVG `feTurbulence` rasterised once; not on
G1 (too thin to matter) and not on G3 (too small).

### 3.3 Where glass goes, and where it must not

**Use it** (something alive is behind): header on every page; on Home the chapter copy cards, chapter rail,
pause button and status line; on Playground the order ticket and legend **only when the 3D depth tab is
showing behind them**, plus the notices/toasts; command palette and its scrim; tooltips; the route
progress hairline.

**Do not use it**: lesson prose, ADR text, benchmark tables and charts, the book ladder, the tape, the
event trace, balances, any form field interior, any surface that scrolls a long list, anything in light
theme over a light page (there is nothing behind it to see; light-theme "glass" is just an opaque surface
with the same edge and shadow, except over the always-dark 3D scenes).

Rule of thumb for reviewers: *if you removed the blur and nothing visibly changed, it should not be glass.*

### 3.4 Tint that picks up the scene

Home already has a per-chapter light (violet, amber, steel, neutral, violet, green-teal, cold). Expose the
current chapter's hue as a custom property (the conductor knows the chapter number) and mix 4–8% of it into
G2's tint and into the top-edge highlight colour with `color-mix()`. The glass then looks lit by the room
it floats in. Keep it under 8%: beyond that the semantic colours (amber = locked) start to look like states.

### 3.5 Accessibility rules

- **Contrast is computed against the worst backdrop, not the typical one.** Computed for this site's dark
  tokens, tint `#0d1222` composited over a backdrop, text contrast ratio:

  | Tint alpha | `--ink` over pure white | `--ink-2` over pure white | `--ink-2` over `--bid` / `--hold` | `--ink-2` over `--accent` |
  | :--- | :--- | :--- | :--- | :--- |
  | 0.55 | 3.64 | 1.89 | 2.77 / 2.79 | 3.32 |
  | 0.62 | 4.61 | 2.39 | 3.37 / 3.39 | 3.92 |
  | 0.70 | 6.14 | 3.19 | 4.22 / 4.25 | 4.74 |
  | 0.78 | 8.26 | 4.29 | 5.26 / 5.31 | 5.70 |
  | 0.85 | 10.66 | 5.53 | 6.32 / 6.36 | 6.62 |

  So: **primary text needs tint ≥ 0.62; secondary text (`--ink-2`) needs ≥ 0.80** to hold 4.5:1 if a
  bloomed white trade bolt passes behind. That is why G1 starts at 0.72 with `--ink` for link text (or a
  lighter glass-only secondary that is verified the same way) and G2 starts at 0.78 with body copy in
  `--ink`. Light theme, white tint over the dark scene: `--ink` passes from 0.60 (6.5:1); `--ink-2` needs
  ≥ 0.80 (4.9:1).
- **Control boundaries and focus rings** on glass must still reach 3:1 against what is adjacent
  (WCAG 1.4.11; the ratio is not rounded). Keep `--line-strong` for inputs on glass and keep the 2px
  `--accent` focus outline with its offset, so the ring sits on the tint, not on the backdrop.
  ([W3C](https://www.w3.org/WAI/WCAG22/Understanding/non-text-contrast.html))
- **`prefers-reduced-transparency: reduce`**: `backdrop-filter: none`, tint alpha ≥ 0.95, grain off, edges
  and shadows kept. Chrome's guidance uses the same shape (a 50% frosted surface going to 85% under
  `reduce`); support is Chromium 118+ with Firefox behind a flag and no Safari, so treat it as progressive
  enhancement on top of a solid baseline. ([Chrome](https://developer.chrome.com/blog/css-prefers-reduced-transparency),
  [MDN](https://developer.mozilla.org/en-US/docs/Web/CSS/@media/prefers-reduced-transparency))
- **`prefers-contrast: more`**: same as reduced transparency, plus edges switch from white-alpha to
  `--line-strong`.
- **`forced-colors: active`**: no filter, no tint, no shadow; `background: Canvas; border: 1px solid
  CanvasText`. Glass must never be the only thing separating a control from its surroundings.
- **Nothing animates behind body text at speed.** NN/g's guidance is more blur over busy or moving
  backgrounds and sparing use overall. ([NN/g](https://www.nngroup.com/articles/glassmorphism/))
  On Home the copy cards sit over the camera's slow travel; that is acceptable at G2 blur; a fast pan is not.
- **Motion**: glass surfaces enter with opacity and a 6–8px translate only. Never animate `backdrop-filter`
  or the blur radius.

### 3.6 Performance rules

- **Budget: at most three blurred surfaces visible at once, and their combined area under about 25% of the
  viewport** (header ≈ 5%, one G2 card ≈ 12–15%, chips). Cost rises with blurred area and with radius.
  ([Chrome, "Animating a blur"](https://developer.chrome.com/blog/animated-blur))
- **Over the WebGL canvas the backdrop changes every frame, so the blur is recomputed every frame.** The
  measured machine is an Intel UHD iGPU that already drops from quality level 1 to 3 during a scroll. So:
  G2 over the canvas is allowed at quality levels 0–2; **at level 3 and in "draw on change", glass falls
  back to the solid tier** (tint 0.94, no filter). Wire this to the existing governor: one class on the
  stage. Re-measure frame times with glass on before keeping it.
- Prefer one larger blurred panel to several small ones side by side; never put glass on repeated list
  items or on anything inside a scrolling list.
- No `will-change` on glass by default; add it only if a measured repaint problem appears.
- Baseline first: write the solid surface, then enhance inside
  `@supports (backdrop-filter: blur(1px)) or (-webkit-backdrop-filter: blur(1px))`. Ship both the prefixed
  and unprefixed property.
- Known engine quirks to test for: Firefox has had `backdrop-filter` fail on `position: sticky` under an
  ancestor with `overflow` + `border-radius`, and blur over a WebGL canvas has been reported slow there
  ([Comeau](https://www.joshwcomeau.com/css/backdrop-filter/); Mozilla bug reports surfaced by search, not
  benchmarks). Safari and Firefox are listed as "not verified" in `DESIGN.md`; glass makes that gap matter
  more.

### 3.7 Elevation scale (goes with glass)

| Level | Surface | Edge | Shadow |
| :--- | :--- | :--- | :--- |
| 0 | page | none | none |
| 1 | panel at rest (`.panel`, tables) | 1px `--line-soft` + inset top highlight (as now) | none |
| 2 | raised control (button, selected segment, ticket) | Linear-style: inset ring + inset top highlight + outer dark ring | `0 1px 2px` black 35% |
| 3 | floating (G2 glass, popover, palette) | section 3.2 | contact + ambient |
| 4 | modal scrim | n/a | scrim: `--bg` at 60% + `blur(6px)` (counts toward the blur budget) |

In light theme, shadows carry elevation and edges go quiet; in dark theme, edges carry it and shadows are
mostly invisible. Design both, do not invert one.

---

## 4. Technique menu

### Use these eight

| # | Technique | Where on this site | When it works | Pitfall |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **Two-material system: glass + elevation** (section 3) | header, Home HUD, ticket over depth view, palette, tooltips | something live is behind | glass on reading surfaces; low tint alpha |
| 2 | **Machined edges** (inner ring, top highlight, outer ring) | buttons, segments, tabs, tags, inputs, the ticket | dark UI where shadows are invisible | stacking it with a border too: that is the "two layers drawing one edge" the slop audit removed. One or the other |
| 3 | **Spotlight border** | upgrade the existing pointer light (decision 9): the light also brightens the 1px border near the pointer, via a masked gradient ring | grids of sibling panels (Learn index, Benchmarks, Playground panels) | fine pointers only; never the only hover signal; one listener for the page, as now |
| 4 | **Bento / asymmetric grid** | Home after the story (what to do next), Learn index (eight lessons as unequal tiles with a live mini-figure in two of them), Benchmarks summary | 5–9 items of unequal importance | equal-weight tiles in fancy shapes: size must follow importance; must collapse to one column with a sane order |
| 5 | **View transitions between routes** | all route changes; shared element: page title, and lesson card → lesson header | SPA with stable chrome | must skip under reduced motion and when unsupported; keep to 200–300 ms; move focus to `<main>` after, as now. Same-document transitions are in all current engines but verify on the target browsers ([MDN](https://developer.mozilla.org/en-US/docs/Web/API/View_Transition_API)) |
| 6 | **Command palette (⌘K / Ctrl+K)** | global: go to page, lesson, ADR by number/title; Playground actions (submit sample order, toggle random flow, reset, switch tab); theme | sites with deep content and keyboard users; Kraken Pro advertises its shortcut in the header | must be a real dialog: focus trap, restore focus, `Esc`, arrow keys, typed filter announced; show the hint in the header or nobody finds it |
| 7 | **Market-data number treatment** | Playground and Live: 120 ms tick flash on a changed cell (bid/ask wash fading out), fixed-width tabular digits, dimmed trailing zeros, price coloured and size neutral, a spread row with absolute and percent, pinned last-trade label | live values that change in place | **no count-up on measured numbers** (decision 11 stands); flash only on change, never on render; flash must not be the only signal (keep the tape) |
| 8 | **Grain + one static aurora** | pages without a 3D scene (Learn, Benchmarks, Decisions, Live): a fixed, very low-contrast two-colour radial wash (violet top-left, teal bottom-right, each under 6% over `--bg`) with 2–3% grain | large empty dark areas that band | animated or saturated mesh gradients behind text; anything that competes with "only data glows" |

Also adopt, as plumbing rather than a visible technique: **OKLCH tokens.** Re-express the palette in
`oklch()` and derive washes, hovers and glass tints with `color-mix(in oklch, …)`, so bid/ask/hold/accent
share perceived lightness and the light theme is a lightness remap rather than a second hand-picked table.
Pitfall: re-verify every contrast pair after conversion; keep hex fallbacks only if an unsupported browser
is in scope.

And as progressive enhancement: **scroll-driven CSS animations** (`animation-timeline: view()` / `scroll()`)
for the lesson reading-progress bar and one-shot section reveals, inside `@supports (animation-timeline:
view())`, with the resting style as the complete state. Not for the Home world: its conductor is already a
tested pure function. Check current support before relying on it; MDN still lists the spec as a draft
([MDN](https://developer.mozilla.org/en-US/docs/Web/CSS/CSS_scroll-driven_animations)).

### Skip these, and why

| Technique | Why not here |
| :--- | :--- |
| Liquid-glass refraction (SVG displacement) | Chromium-only as a backdrop; distorts the data behind it; extra filter pass over WebGL (section 3.1) |
| Magnetic buttons | Moves the target as the pointer approaches, which works against Fitts's law on a tool people operate quickly |
| Tilt cards everywhere | Toy feel on a technical product. One exception worth trying: the order ticket on the Home hero tilts a few degrees with the pointer, because it is *the* object |
| Shader backgrounds on the other pages | The site already runs one WebGL scene near the GPU's limit on the test machine; a second costs more than it gives. Use technique 8 |
| More kinetic typography | One entrance per screen is already the rule (decision 10). Adding per-letter or scroll-linked type would break it |
| Count-up / odometer on benchmark figures | Decision 11. A rolling digit is fine only for values that really are changing (simulator counters, loader progress) |
| Custom cursor, cursor trails | Cost to accessibility and precision, no information gained |
| Sound | Out of scope; nothing here needs it |
| Scroll-jacking / smooth-scroll libraries | Decision 2 stands |

### Quiet "haptic" feedback (no sound)

Small physical answers to input, all on existing tokens: press `scale(0.97)` in 120 ms (exists); a 1px
downward nudge of the top highlight on press so the control looks pushed in; switch thumb overshoot of 1px
on `--e-out`; a single 220 ms horizontal shake of 4px on a rejected order with the reason in text beside
it; the ticket "stamps" (scale 1.03 → 1, 220 ms) when accepted; the ladder row that received the order
flashes its side wash once. Each has a non-motion equivalent (text or colour state) for reduced motion.

### React Bits

The owner offered React Bits components. I did not research that library in this session, so this brief
neither recommends nor rules out a specific component. Decision 15's reasoning still applies as a test:
take one only if it brings a capability the site lacks, does not add a second animation runtime, honours
`prefers-reduced-motion`, and its licence has been read.

---

## 5. Brand mark

### What a small technical mark needs

- **Built on a grid** (24 units, with a 2-unit safe margin) from one or two primitives, so it can be
  redrawn by hand and animated by parts.
- **A dedicated 16px drawing**, not a scaled 24: fewer parts, strokes of at least 1.5 device pixels,
  edges on whole pixels. Check it at 16, 20, 32 and 180.
- **One colour first.** It must work as a single flat colour on dark, on light, and inverted; colour
  (teal/raspberry/violet) is an optional dressing, never the idea.
- **Optical balance**: round or diagonal masses overshoot the grid slightly; a mark with weight at the
  bottom wants its centre a fraction above the geometric centre.
- **The set**: SVG mark; mark + wordmark lockup (gap = one bar height × 2); favicon SVG with a
  `prefers-color-scheme` style inside plus a 32px PNG/ICO fallback; 180px touch icon and 512px maskable
  icon (mark inside the central 80% safe zone on `#070a14`); 1200×630 social card (mark, wordmark, one
  line, the pipeline as a faint ground).
- **Animatable by construction**: parts that can draw in, fill in order, or loop, so the same drawing is
  the loader.

### What exists, and what I checked

Today the favicon is a white chevron "V" on a rounded indigo square, and the header shows a small SVG
beside the wordmark. A plain chevron V is the most generic possible mark for this name.

Marks named "Vortex" that I looked at, so the proposals stay clear of them:

| Mark | What it is | Avoid |
| :--- | :--- | :--- |
| [Vortex Optics](https://vortexoptics.com) | A heavy interlocked V/X monogram above a wide wordmark | interlocking or overlapping V strokes; heavy angular monograms |
| [Vortex, the columnar file format](https://vortex.dev) (a data-infrastructure project, so the closest neighbour) | A pinwheel of short blades radiating around an open centre, with a lowercase wordmark | radial blade/petal pinwheels, starbursts |
| [vortex.com](https://www.vortex.com) (Vortex Technology) | A red spiral-galaxy raster image | round logarithmic spirals, galaxy swirls |
| [Vortexa](https://www.vortexa.com) | Has a separate "VTX" icon file; **I could not see it rendered** | not assessed |
| [Vortex mod manager, Nexus Mods](https://www.nexusmods.com/vortex) | Page opened; **the logo was hidden behind a consent dialog I did not accept** | not assessed |

This is a resemblance check on five marks, not a trademark search.

### Concept A: "Ladder V" (recommended)

**Idea.** The order book *is* the V. Two columns of resting orders step toward each other, bids on one
side and asks on the other, and meet in a single bar: the match. It reads as a V at a glance, as a book
ladder on a second look, and it belongs to this product only.

**Construction** (24 × 24 grid, bars 3 units high with 1.5 radius, rows 5 units apart):

| Row | y (top) | Left bar x | Right bar x |
| :--- | :--- | :--- | :--- |
| 1 | 2.5 | 2 → 7 | 17 → 22 |
| 2 | 7.5 | 4.5 → 9.5 | 14.5 → 19.5 |
| 3 | 12.5 | 7 → 11.5 | 12.5 → 17 |
| 4 | 17.5 | one bar, 9.5 → 14.5 | |

Each row steps inward 2.5 units per side. Row 3 leaves a 1-unit gap: the spread. Row 4 is the trade. The
block is 19 units tall, sitting 2.5 from the top and bottom.
**16px version**: three rows only (drop row 2), bars 3px high on whole pixels: row 1 at y=2 (x 1–5 and
11–15), row 2 at y=7 (x 4–7 and 9–12, a 2px spread), row 3 at y=12 (x 6–10).
**Colour**: single colour by default. Brand dressing: left bars teal, right bars raspberry, bottom bar
violet (or white on the app icon). Inverse: the same shapes in `--bg` on an `--accent` tile.
**Loader**: bars appear in price-time order, top row first, left then right, 90 ms apart, each sliding in
4 units from its own side on `--e-out`; the bottom bar lands last and flashes (the match), then the whole
ladder shifts down one row, the bottom row fades, a new top row enters: a seamless 1.6 s loop.
Determinate version: the seven bars are seven progress steps, filled in the same order.
**Risk**: stacked bars are a common "data" motif; the inward stepping and the single meeting bar are what
make it a V and must not be softened.

### Concept B: "Log Spiral" (rectilinear)

**Idea.** An append-only log wound into a vortex, with a snapshot at its centre. A square spiral rather
than a round one, so it reads as engineered, tiles on a grid, and stays clear of the round swirls above.

**Construction** (24 grid, one open path, stroke 2.5, square caps, mitre joins):
`M3 3 H21 V21 H3 V8 H16 V16 H8 V12.5`, then a separate filled square 3 × 3 at (10.5, 10.5): the snapshot.
The arms are 5 units apart, so the channel between strokes equals the stroke.
**16px version** (16 grid): stroke 2px, fewer turns: `M2 2 H14 V14 H2 V6 H10 V10 H6`; the separate snapshot
square is dropped and the stroke's square end stands in for it.
**Colour**: single colour; optional: stroke in `--ink`, snapshot square in `--hold` (amber is "stored").
**Loader**: the stroke draws inward with `stroke-dashoffset` (the log being appended); at the end the
centre square snaps in with a 1.03 → 1 stamp. Indeterminate: a bright 12-unit dash travels inward along a
dim full path, 1.4 s per lap, linear. Determinate: fraction of path length drawn.
**Risk**: square spirals echo the Greek-key pattern and some maze icons; the off-centre snapshot square is
the distinguishing element. It says "log" well but does not contain a V or a book.

### Concept C: "Eddy to Ladder"

**Idea.** Disorder resolves into ordered levels: three nested arcs (the whirl of incoming orders) each
straighten into a horizontal level, and the levels step like a price ladder.

**Construction** (24 grid, centre (10, 13), stroke 2.5, round caps): three concentric arcs of radius 9, 6
and 3. Each stroke starts at the right-hand point of its circle (x = 19, 16, 13 at y = 13), runs under the
centre and up the left side to the top point of the circle (a 270° sweep), and then **continues as a
straight horizontal line to the right**. The three horizontals sit at y = 4, 7 and
10 and end at x = 22, 19 and 16: a three-step stair, outer level longest. A 1.5-radius dot at the centre.
**16px version**: two hooks only (radii 6 and 3 on a 16 grid, stroke 2), no centre dot.
**Colour**: single colour; optional: arcs in `--accent`, the three line ends tipped teal.
**Loader**: a dash flows along each hook from the arc into the line (inner fastest: 0.9 s, 1.2 s, 1.5 s
laps), so the whirl visibly feeds the ladder; on completion the three levels fill left to right in order,
outer first. Determinate: the three levels are three stages.
**Risk**: the most "logo-like" and the closest to generic swirl marks; nested hooks can read as a
fingerprint or a signal icon at small sizes. Needs the most testing at 16px.

**Recommendation: A for the mark and the loader; keep B's draw-in as the route progress motif** (a line
that appends). C is the fallback if the owner wants something visibly rotational.

---

## 6. Loaders and perceived performance

### The rule for when not to show one

Thresholds from NN/g ([response-time limits](https://www.nngroup.com/articles/response-times-3-important-limits/)):
under 0.1 s feels instant and needs nothing; up to 1 s keeps the flow of thought and needs nothing special;
past 1 s show that work is happening; past about 10 s show percent-done and offer a way out; for 2–10 s a
full progress bar can be more distracting than a small busy indicator.

| Expected wait | Show |
| :--- | :--- |
| < 100 ms | nothing; apply the result |
| 100 ms – 400 ms | nothing new on screen. The control that was pressed keeps its pressed state. A loader that appears and vanishes inside 400 ms is a flicker, and a flicker reads as a glitch |
| 400 ms – 1 s | an inline indicator *in the control that caused it* (button, tab), shown only after a 400 ms delay |
| 1 s – 10 s | a skeleton with the final layout, or an indeterminate mark with a short label that says what is happening |
| > 10 s | determinate progress with named stages, and a cancel or "continue without it" |

Two more rules. **Once shown, a loader stays at least 300 ms** so it never blinks. **Never show a loader
for something already on screen**: keep the old data visible and mark it stale instead of blanking it.

### Mapped to this site

| Screen | Pattern | Timing and easing |
| :--- | :--- | :--- |
| **First paint, any route** | None. HTML, fonts (preloaded) and CSS render the page; the header mark is static | n/a |
| **Home: the 3D world** | **Not a blocking preloader** (Lusion's kept me out for 25 s+). The hero copy and the SVG pipeline poster are readable immediately. A small G3 status chip in the stage corner carries the Ladder-V mark as *determinate* progress over the real stages the site already has: fetch the three.js chunk (127 kB gzip: use the fetch's own byte progress) → build scene → compile shaders one object at a time (count i of n) → first frame. Weight the stages by their measured share of time, not equally. Label each in words ("Compiling shaders 14/38") | chip appears only if the scene is not ready 400 ms after `load` + 350 ms; bar steps ease 220 ms `--e-out`; never moves backward |
| **Home: hand-off into the scene** | When the first frame is ready: the poster cross-fades to the canvas while the canvas rises from 0.96 to 1 scale and its fog clears; the chip's bottom bar flashes ("matched") and the chip fades. Reduced motion: an instant swap. No WebGL: the chip says so once and leaves (existing behaviour) | cross-fade 600 ms `--e-out`; chip out 220 ms; total under 800 ms |
| **Route change** | A 2px hairline under the header that draws left to right (the "append" motif), only if the lazy chunk has not resolved in 300 ms; the current page stays visible and interactive until the next is ready, then a view transition. Add `modulepreload` on link hover/focus so most navigations never show it | hairline: to 70% over 800 ms ease-out, hold, complete in 200 ms; view transition 220–280 ms, old page out 180 ms, new in 260 ms overlapping by half |
| **Route change, slow (> 1 s)** | The existing `PageSkeleton`, but per-route: skeleton blocks in the shape of *that* page (ladder rows for Playground, article lines for Learn) | shimmer 1.5 s `--e-in-out` (exists); under reduced motion a static block at 60% opacity |
| **Live: looking for the stack** | Skeleton desk at final size: ladder as rows of dash placeholders (the Kraken Pro pattern), tape and balances as lines, with one sentence that says what is being tried and against which URL. After 3 s without an answer, change the sentence to what to do ("Is the stack running? `docker compose up`") and show a Retry button; never an endless shimmer | first attempt silent for 400 ms; skeleton to 3 s; then the actionable state |
| **Live: connected, data refreshing** | No skeleton. Keep the last values, dim them to 70% if older than the expected interval, and show the connection pill (green dot = live, amber = reconnecting with attempt count, raspberry = down with Retry). Changed cells get the 120 ms tick flash | dim over 220 ms; pill state change instant, with text |
| **Live / Playground: submit order** | The button shows its label swapped for the mark's three-bar mini loop only after 400 ms; the button keeps its width; it is disabled against double submit but stays focusable; result arrives as the ticket stamp plus a text status in the live region | press 120 ms; loop 900 ms per cycle; success stamp 220 ms |
| **Lesson figure / 3D depth tab mounting** | A static poster of the figure's first state at final size, replaced in place; no spinner over an empty box | swap with a 180 ms opacity fade |
| **Benchmarks charts** | No loader; data is bundled. Bars keep their one-shot 800 ms reveal | exists |
| **Command palette search** | Results filter synchronously; no loader | n/a |

Shimmer direction and speed should be identical everywhere; a skeleton's blocks must match the final
layout closely enough that nothing shifts when content lands (CLS stays 0, as measured today).

---

## 7. Review rubric

Score each question 0 (fails), 1 (partly), 2 (holds), at 1440 × 900 and 375 × 812, dark and light where the
page supports both. A page passes at 85% with no 0 on a question marked **[gate]**. Tags name the principle
being tested.

### Global (every page)

1. **[gate]** *Contrast, WCAG 1.4.3.* Does every text run reach 4.5:1 (3:1 for 24px+/19px bold), including
   text on glass measured over the brightest thing that can pass behind it?
2. **[gate]** *Non-text contrast, 1.4.11.* Do input, switch, tab and segment boundaries and every focus
   ring reach 3:1 against what is adjacent, on glass as well as on solid surfaces?
3. **[gate]** *Reduced motion, 2.3.3 / 2.2.2.* With `prefers-reduced-motion: reduce`, is
   `document.getAnimations()` empty apart from essential progress, and is anything that moves by itself for
   more than 5 s pausable?
4. **[gate]** *Reduced transparency / contrast / forced colours.* Under each of the three settings, is
   every glass surface solid, bordered and fully legible?
5. *Glass discipline.* Is glass used only where live content is behind it, are there three or fewer blurred
   surfaces in view, and is none of them on a reading surface or inside a scrolling list?
6. *Consistency.* Do all buttons of one rank share one height, radius, edge recipe and press behaviour
   across the six pages?
7. *Hierarchy.* Squint test: is there exactly one most-prominent element per screen, and is it the thing
   the page is for?
8. *Rhythm.* Are all gaps values from `--s-1..--s-8`, with more space between groups than within them
   (proximity)?
9. *Alignment.* Do numeric columns right-align on tabular figures and do panel edges share grid lines at
   1440?
10. *Fitts / target size, 2.5.8.* Is every pointer target at least 24 × 24 CSS px (44 × 44 for primary
    actions on touch) with no adjacent targets closer than 8 px?
11. *Keyboard, 2.1.1 / 2.4.7 / 2.4.11.* Can every action be reached and operated by keyboard, with a
    visible focus ring that is never hidden under the glass header?
12. *Feedback latency.* Does every press show a response within 100 ms, and does anything over 1 s show
    progress?
13. *Navigation state.* Is the current page marked in the header by more than colour, and does the title
    and focus update on route change (including after a view transition)?
14. *Command palette.* Does ⌘K / Ctrl+K open it from every page, is the shortcut visible somewhere, and
    does `Esc` restore focus to where it was?
15. *Brand.* Is the mark recognisable at 16px in a browser tab, in one colour, on both a dark and a light
    tab strip?
16. *Reflow, 1.4.10.* At 320 px wide and at 200% zoom, is there no horizontal scroll and no clipped
    control?

### Home

17. **[gate]** *Content first.* Is the `h1` and the first paragraph readable before the 3D scene has
    loaded, and with WebGL off?
18. *Legibility over 3D.* At every chapter, at 1440, does the subject of the scene stay clear of the copy
    card (no block or bolt passing directly behind body text)?
19. *Legibility over 3D, mobile.* At 375, is the copy card's text still 4.5:1 while the brightest event of
    that chapter plays behind it?
20. *Signifiers.* Within the first screen, is there a visible cue that the page scrolls and that the
    chapter rail is clickable?
21. *Visibility of system status (Nielsen 1).* Does the rail show which chapter is current and how many
    remain, and does the loading chip name the real stage?
22. *User control (Nielsen 3).* Is the pause control findable without hunting, labelled, and does its state
    survive scrolling?
23. *Performance honesty.* With glass on, does the scene still hold the frame times recorded in
    `DESIGN.md` on the test machine, and does glass drop to solid at quality level 3?
24. *One glowing thing.* On each chapter, is the brightest pixel a piece of data (a trade, the followed
    ticket), not chrome or an edge highlight?
25. *Hand-off.* Does the poster-to-scene transition finish in under 800 ms with no layout shift?
26. *Exit.* After the last chapter, is the next action (Learn, Playground) the most prominent thing, and is
    it reachable by keyboard without tabbing through the whole story?

### Learn (index and lessons)

27. **[gate]** *Reading surface.* Is lesson prose on an opaque surface, 60–75 characters per line, at
    least 1rem with line-height 1.5 or more?
28. *Progressive disclosure.* Does each lesson show one idea and one figure at a time, with detail behind
    an explicit control rather than all at once?
29. *Figure proximity.* Is every interactive figure directly after the paragraph that introduces it, with
    its controls inside its own frame?
30. *Recognition over recall (Nielsen 6).* Do coloured terms in the prose (bid, ask, hold, account names)
    use the same colour as in the figure, and is colour never the only cue?
31. *Affordance.* Can a first-time reader tell which parts of a figure are draggable or clickable before
    touching them?
32. *Orientation.* Does the lesson show where you are (n of 8), reading progress, and a previous/next link
    that names the lesson?
33. *Bento index.* On the Learn index, does tile size follow importance or sequence, and does the grid
    collapse to a correct reading order at 375?
34. *Hand-off.* Can the state of a lesson figure be opened in the Playground in one action?

### Playground

35. **[gate]** *Primary action.* At 1440, is the order ticket's submit button the highest-contrast element
    in its panel, and is it the only filled button there?
36. **[gate]** *Error prevention (Nielsen 5).* Does the ticket block or warn on an impossible order (zero
    size, no funds, crossing a limit the user probably did not intend) *before* submit, in words next to
    the field?
37. *Error recovery (Nielsen 9).* When an order is rejected, does the message say what happened, why, and
    what to change, without blaming the user, and does focus land where the fix is?
38. *Hick's law.* Does the ticket show only the fields that apply to the chosen order type, with sensible
    defaults already filled?
39. *Ticket order.* Do fields follow the decision order (side → type → price → size → submit → derived
    cost), with derived values beside or under the button?
40. *Ladder legibility.* In the book, is price the only coloured column, are sizes neutral, is the best
    bid/ask marked by more than colour, and is there a spread row?
41. *Change visibility.* When the book changes, can you tell which row changed within a second, without
    the row jumping position unexpectedly?
42. *Density.* At 1440, are ticket, ladder, tape and balances all visible without scrolling; at 375, is
    the submit button reachable without scrolling past the ladder?
43. *Glass placement.* Is the ticket glass only while the 3D depth view is behind it, and opaque
    otherwise?
44. *Match between system and real world (Nielsen 2).* Do labels use exchange vocabulary correctly and
    consistently (bid/ask, maker/taker, hold), matching the lessons?
45. *Event trace.* Can a newcomer connect one action in the ticket to its lines in the trace (highlight on
    hover or a shared id)?
46. *Speed control.* Are random flow, pause and reset next to each other, labelled, and is the running
    state obvious at a glance?

### Live

47. **[gate]** *Visibility of system status.* Is the connection state always visible, in words and colour,
    with the URL being used?
48. **[gate]** *Recovery.* When the stack is not running, does the page say so within 3 s and tell the
    user exactly what to do, with a Retry button, instead of showing a skeleton indefinitely?
49. *Skeleton fidelity.* Does the loading desk have the same layout and row heights as the loaded desk
    (no shift on arrival)?
50. *Stale data.* If the feed stalls, are the last values kept and visibly marked stale rather than
    cleared?
51. *Double submit.* Is a submitted order's button protected against a second press while still showing
    progress after 400 ms?
52. *Precision honesty.* Where a value was rounded (above 2^53), does the page still say so next to the
    value?
53. *Destructive actions.* Is cancel distinguishable from submit by position, label and style, and is a
    cancel-all confirmed or undoable?

### Benchmarks

54. **[gate]** *Honest numbers.* Does every figure still show its environment and source, with a
    zero-based axis and no count-up animation?
55. *Chart legibility.* Can each chart be read without its legend (direct labels), and without colour?
56. *Comparison.* Are the numbers a reader wants to compare in one view, in the same unit, aligned on the
    decimal?
57. *No glass.* Are charts and tables on opaque surfaces?

### Decisions

58. *Findability.* Can an ADR be reached by number, by title and from the command palette, and does the
    list show status (accepted, superseded) at a glance?
59. *Reading surface.* Same test as question 27 for ADR text; are code blocks scrollable by keyboard?
60. *Deep links.* Does each ADR have its own URL and title, and does Back return to the same list
    position?

---

## Access notes

- **Desktop-width screenshots were unreliable.** Linear and Vercel at 1440 failed to capture; Kraken Pro
  and Vortexa screenshots came back blank. For those I relied on computed styles and page text read from
  the DOM. Linear, Railway, dYdX, TradingView, PlanetScale, Bookmap and the "Vortex" logo checks were seen
  at about 750 px wide.
- **Lusion never finished loading** (about 25 s observed); only its preloader is described.
- **Binance** timed out and is not referenced. **Bookmap** showed a promotion, not the product.
- **Axess Lab's glassmorphism article** returned 403; its advice appears here only as summarised by a
  search result and is not cited for any number.
- **MDN compatibility tables** for scroll-driven animations and view transitions did not come through in
  the fetched text; support statements for those two are flagged "verify" above.
- **Not researched**: React Bits; Safari/Firefox behaviour of any technique (nothing was run in them);
  Awwwards entries beyond the listing page.
- Nothing was written outside this file. No screenshots, fonts, images or code were saved.

## URLs opened

Browser (rendered and inspected):

- https://linear.app
- https://vercel.com
- https://resend.com
- https://www.raycast.com
- https://stripe.com
- https://railway.com
- https://app.hyperliquid.xyz/trade
- https://pro.kraken.com/app/trade/btc-usd
- https://dydx.trade/trade/BTC-USD
- https://www.tradingview.com/chart/?symbol=BINANCE%3ABTCUSDT
- https://bookmap.com
- https://www.binance.com/en/trade/BTC_USDT?type=spot (did not load)
- https://www.igloo.inc
- https://lusion.co
- https://tympanus.net/codrops/category/tutorials/
- https://www.awwwards.com/websites/three-js/
- https://ciechanow.ski/mechanical-watch/
- https://samwho.dev/load-balancing/
- https://www.redblobgames.com/pathfinding/a-star/introduction.html
- https://planetscale.com/blog/btrees-and-database-indexes
- https://vortexoptics.com
- https://vortex.dev
- https://www.vortex.com
- https://www.vortexa.com
- https://www.nexusmods.com/vortex

Fetched as text:

- https://aave.com/design/building-glass-for-the-web
- https://www.joshwcomeau.com/css/backdrop-filter/
- https://blog.master.dev/liquid-glass-on-the-web/ (redirected from frontendmasters.com/blog/liquid-glass-on-the-web/)
- https://developer.chrome.com/blog/css-prefers-reduced-transparency
- https://developer.chrome.com/blog/animated-blur
- https://developer.mozilla.org/en-US/docs/Web/CSS/@media/prefers-reduced-transparency
- https://developer.mozilla.org/en-US/docs/Web/CSS/CSS_scroll-driven_animations
- https://developer.mozilla.org/en-US/docs/Web/API/View_Transition_API
- https://www.nngroup.com/articles/glassmorphism/
- https://www.nngroup.com/articles/response-times-3-important-limits/
- https://www.w3.org/WAI/WCAG22/Understanding/non-text-contrast.html
- https://tympanus.net/codrops/2026/10/21/atelier-ui-webgl-dom/
- https://tympanus.net/codrops/2026/10/08/building-parallel-page-transitions-with-gsap-and-react-router/
- https://axesslab.com/glassmorphism-meets-accessibility-can-frosted-glass-be-inclusive/ (403, not read)
