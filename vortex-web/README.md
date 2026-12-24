# vortex-web

The web front end for Vortex. It has two jobs:

1. **Teach** how an exchange backend works, using Vortex as the worked example. Everything in the lessons
   and the playground runs on an in-browser simulator, so the built site is static files and works offline
   (it is what GitHub Pages serves).
2. **Access** a running Vortex stack: live order book and trade tape, a demo account, order entry, balances.

Vite + React + TypeScript. Runtime dependencies are `react`, `react-dom`, `react-router-dom`, `three` (the
3D views; loaded only when one is shown) and three self-hosted font packages. Charts, diagrams and the
Markdown renderer are written here, not imported. Nothing is fetched from a third party at run time.

The design (art direction, tokens, every significant decision and how it was verified) is in
[`DESIGN.md`](DESIGN.md).

## Commands

Node 22 is assumed.

```bash
npm ci            # install exactly what package-lock.json says
npm run dev       # http://localhost:5173, proxies /api -> localhost:8080 and /ws -> ws://localhost:8081
npm test          # vitest: simulator, markdown parser, live book
npm run build     # type-check (tsc --noEmit), then a static build into dist/
npm run preview   # serve dist/ locally
```

`dist/` uses relative asset URLs (`base: './'`) and a hash router, so it runs from any sub-path, for example
`https://<user>.github.io/vortex/`.

## Pages

| Route | What it is |
| :--- | :--- |
| `#/` | The market: a map of the book over the order log, with a button that kills the matching engine, an order form, then headline measured results and the lesson list |
| `#/orders/<id>` | One order's account: a row per event, both books compared, and a button that delivers a trade twice |
| `#/tour` | A scroll-led walk through one order's journey: a real-time 3D scene of the pipeline (three.js) with the story in ordinary HTML over it. Without WebGL the same story is told over the SVG pipeline diagram; with reduced motion the scene is one still per chapter |
| `#/learn/<lesson>` | Eight interactive lessons (list in `src/lessons/index.ts`) |
| `#/playground` | The whole exchange in the browser: order entry, book with FIFO queues (or the same book in 3D), depth, tape, balances in the risk store and the ledger, per-order pipeline trace, random flow, pause / step, kill and restart the engine |
| `#/live` | Talks to a real stack. Shows "Not connected" and the start command when `GET /api/health` fails |
| `#/benchmarks` | Renders `../docs/benchmarks/results.json` |
| `#/decisions/<doc>` | Renders every `../docs/adr/*.md`, `../docs/ENGINEERING_LOG.md` if present, and the "bugs found and fixed" section of `../README.md` |

## Structure

```
src/
  sim/          the simulator: pure TypeScript, no DOM, unit-tested
    orderBook.ts     port of OrderBook.java (rules only, not the pools or the price ladder)
    antiReplay.ts    sliding-window bitmap over order ids
    exchange.ts      gateway -> risk hold -> log -> engine -> settlement stream -> ledger / risk sync / market data
    flow.ts, rng.ts  seeded random order flow
    *.test.ts
  world/        the 3D side, in its own chunks
    conductor.ts     native scroll -> chapter progress (pure, tested)
    quality.ts       adaptive quality governor: frame times -> quality level (pure, tested)
    bookLayout.ts    where each resting order sits in the 3D book (pure, tested)
    chapters.ts      the scene ledger: copy, camera and light for each chapter of the Home story
    book3d.ts        the instanced 3D order book, shared by Home and the Playground
    World.ts         the Home scene, camera path, post-processing and render loop
  lessons/      one file per lesson (each its own chunk); list.ts holds titles and blurbs only
  pages/        Home, Learn, Playground, Live, Benchmarks, Decisions (all but Home are lazy chunks)
  components/   ui.tsx (ticket, book, ladder, tape, trace, balances, tabs), OrderForm, Pipeline, Markdown,
                Kinetic (headings), Book3DView (the Playground's 3D tab)
  live/         api.ts (the only file that knows the HTTP/WebSocket contract), book.ts (snapshot + diffs)
  lib/          formatting, hooks, markdown parser, benchmark loader, account presets
  styles.css    design tokens and all styling; light and dark; honours prefers-reduced-motion
```

### Content read from the repository at build time

Three places import files from outside this directory, by relative path through `import.meta.glob`:

- `src/lib/bench.ts`: `../docs/benchmarks/results.json`
- `src/pages/Decisions.tsx`: `../docs/adr/*.md`, `../docs/ENGINEERING_LOG.md`, `../README.md`

A new ADR or a new `results.json` shows up after the next build with no code change. A missing file is not
an error; the page says nothing was found.

`results.json` schema:

```json
{ "environments": [{ "id": "", "cpu": "", "ramGb": 0, "os": "", "java": "", "docker": "", "date": "YYYY-MM-DD", "notes": "" }],
  "results": [{ "id": "", "group": "matching|recovery|risk|settlement|gateway|marketdata|e2e", "name": "",
                "unit": "ops/s|µs|ms|s|count", "value": 0, "min": 0, "max": 0, "runs": 0,
                "environment": "env id", "test": "class or command", "notes": "", "source": "" }] }
```

`value` may be `null` when only a range is known; the chart then draws the span from `min` to `max`.
Results are charted per group and unit on a linear axis that starts at zero. A set whose values are more
than 150× apart is listed in the table only, rather than drawn on a log axis.

## The simulator and the Java engine

`src/sim/orderBook.ts` ports the matching rules of
`vortex-matching-engine/.../book/OrderBook.java` in the same order: validation (id, quantity, price, market-buy
cap, time in force, duplicate id), the Fill-Or-Kill pre-check, the no-liquidity reject, the match walk with
the four self-trade-prevention modes and the spending cap, and the final status. `orderBook.test.ts` mirrors
`OrderBookTest.java` case by case.

`exchange.test.ts` checks, over 40 seeded random sequences of orders and cancels with the pipeline lagging
by random amounts: no balance ever goes negative; the total of each asset never changes; after draining, the
risk store equals the ledger for every account and every hold; the L2 view rebuilt from the market-data
stream equals the engine's book; and once the book is emptied by cancels nothing is locked. It also covers
crash recovery (identical book and balances after kill + restore + replay), the "trust the committed
offset" bug, the retention guard, and retries after a log timeout.

Deliberate differences from the real system:

- Whole-number prices and quantities on a fictional `VTX-USD` market. The real engine uses fixed-point `long`s.
- A level's queue is an array, not an intrusive linked list; there are no object pools (capacity limits are
  still enforced so `POOL_EXHAUSTED` behaves the same).
- Trade ids start at 1 (the real ones are `(symbolId << 40) | n`).
- One symbol, one partition, one of each consumer.

## Live API contract

All HTTP calls go to relative URLs under `/api`, the WebSocket to `/ws/market-data`. The dev server and
`nginx.conf` both strip the prefix: `/api/x` reaches the gateway as `/x`, `/ws/market-data` reaches the
market-data gateway as `/market-data`. Prices and quantities are integers; `priceScale` and `qtyScale` from
`/symbols` say how to format them. Errors are non-2xx with `{"error":"CODE","message":"..."}`.

| Call | Notes |
| :--- | :--- |
| `GET /api/health` | `200 {"status":"ok"}` |
| `GET /api/v1/symbols` | `[{symbolId, symbol, baseAsset, quoteAsset, priceScale, qtyScale}]` |
| `POST /api/v1/demo/session` | Creates a funded demo account: `{accountId, token, expiresAt, balances}`. 404 when demo mode is off |
| `GET /api/v1/balances` | `Authorization: Bearer <token>` → `[{asset, available, locked}]` |
| `POST /api/v1/orders` | Headers `Authorization`, `Idempotency-Key`. Body `{symbol, side, orderType, timeInForce, stpMode, price, quantity}`; for a MARKET BUY `price` is the quote spending cap. `202 {orderId, status:"ACCEPTED"}`, `422 INSUFFICIENT_FUNDS`, `401`, `429`, `503 ORDER_LOG_UNAVAILABLE` |
| `DELETE /api/v1/orders/{orderId}?symbol=…` | Headers `Authorization`, `Idempotency-Key` → `202 {orderId, status:"CANCEL_ACCEPTED"}` |
| `GET /api/v1/orders?limit=50` | Most recent first: `[{orderId, symbol, side, status, rejectReason, price, originalQty, filledQty, remainingQty, sequence}]` |
| `GET /api/v1/orderbook/{symbol}?depth=25` | `{symbol, sequence, bids:[[price,qty]], asks:[[price,qty]]}`, bids high to low, asks low to high |
| `WS /ws/market-data` | Text frames `{"type":"diff",symbol,side,price,qty,seq}` (`qty` is the new total, 0 removes the level) and `{"type":"trade",symbol,tradeId,price,qty,aggressor,seq}` |

How the client uses it (`src/live/api.ts`, `src/live/book.ts`, `src/pages/Live.tsx`):

- Health is polled every 5 seconds; the desk only renders while it is healthy.
- On every WebSocket (re)connect the client buffers diffs, fetches the REST snapshot, then applies only
  diffs with `seq` greater than the snapshot's `sequence`. Reconnects back off from 0.5 s to 10 s with jitter.
- An order gets one fresh `Idempotency-Key`. On `503` the same request is sent again with the same key, up
  to four attempts.
- The order id always comes from the server's response; the client never invents one.
- The demo token is kept in `sessionStorage` for the tab and dropped when the server answers `401`.

If the server contract changes, `src/live/api.ts` is the one file to edit.

## Docker

The image must be built with the **repository root** as context, because the build reads `../docs` and
`../README.md`:

```bash
docker build -f vortex-web/Dockerfile -t vortex-web .
```

```yaml
# docker-compose.yml
web:
  build: { context: ., dockerfile: vortex-web/Dockerfile }
  ports: ["8088:80"]
  profiles: ["app"]
```

`nginx.conf` serves `dist/`, proxies `/api/` to `http://gateway:8080/` and `/ws/` to
`http://market-data:8081/` with the WebSocket upgrade headers. It resolves those names per request, so the
container starts even when the backends are not up yet.

## Design notes

See [`DESIGN.md`](DESIGN.md). In short: an atlas on paper, where colour is only ever data (teal for bids, madder
for asks, ochre for locked funds, brass for snapshots). Light is the default theme and dark is a stored choice.
Motion shows a change the reader caused or a change in the simulator; with
`prefers-reduced-motion` nothing travels, slides or loops, and every demo is driven by buttons.
