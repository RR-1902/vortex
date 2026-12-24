# How Vortex works, and why it is built this way

One order, followed from the browser to the ledger, with the reason behind each step. No exchange background is
assumed. Every section ends with where the code is and which decision record (ADR, Architecture Decision Record)
has the alternatives that were rejected.

| Read this for | Go to |
| :--- | :--- |
| the story of what was found and fixed, in order | [ENGINEERING_LOG.md](ENGINEERING_LOG.md) |
| every decision with its rejected alternatives | [adr/](adr/README.md) |
| measured numbers | [benchmarks/RESULTS.md](benchmarks/RESULTS.md) |
| running and repairing it | [RUNBOOK.md](RUNBOOK.md) |
| what happens when parts are killed | [CHAOS.md](CHAOS.md) |

## The problem

An exchange has two jobs that pull in opposite directions:

- **Match quickly.** Buyers and sellers must be paired in a strict order: best price first, then first come first
  served.
- **Never be wrong about money.** No order may spend funds twice, no crash may lose a trade, and at any moment the
  books must balance.

Vortex splits them. A small, single-threaded core does the matching in memory. Everything about money goes through
stores that write to disk before they answer. A durable log connects the two.

## The path of one order

```text
client -> gateway -> Redis (reserve funds) -> Kafka log -> matching engine -> Kafka log -> settlement (PostgreSQL)
                                                                                      \-> risk sync  (Redis)
                                                                                      \-> market data (WebSocket)
```

### 1. The gateway decides who you are and whether this is new

It checks the token's signature (JWT, JSON Web Token) and the shape of the request. Then **one Redis script** does
four things in a single atomic step:

1. counts the request against the account's rate limit;
2. looks up the request's `Idempotency-Key`, a name the client chooses for this one request;
3. allocates an order id;
4. stores the complete command under the key, then reserves the funds.

*Why store the command before doing anything?* Networks lose replies. If the client never hears back, it retries with
the same key, and the gateway finds the stored command and finishes that one instead of creating a second order.
This is a **write-ahead intent**: write down what you are about to do, then do it.

*Why one script instead of five calls?* Redis is configured to force every write to disk before answering. That wait
(an fsync) is paid once per call. Five calls in a row were five waits; one script is one wait.

Code: `ApiGatewayPipeline`, `admit_order.lua`. Decisions: ADR 0013, 0020.

### 2. Funds are reserved before the order exists

A buy of 10 at 100 moves 1,000 from *available* to *locked*. If there is not enough, the order is refused here and
the engine never sees it.

*Example of what this prevents:* 16,000 requests raced for money that covers 1,428 of them. Exactly 1,428 succeeded.

*Why no arithmetic in the script's own numbers?* Redis scripts use floating point, which is exact only up to 2^53.
Money is added with Redis' own 64-bit integers, and "is there enough?" is answered by subtracting and looking at the
sign of the result.

Code: `reserve_balance.lua`. Decisions: ADR 0010, 0016.

### 3. The order log is the system of record

The command is written to Kafka, and the client gets "accepted" only once Kafka has stored it.

*Why a log?* If you keep every input in order, you can always recompute the state. This is **event sourcing**. The
engine's memory can be thrown away, because replaying the log rebuilds it.

Decisions: ADR 0003, 0012.

### 4. One thread matches

The engine reads commands in order and applies them to an order book held in memory. One thread owns each book.

*Why only one thread?* Several threads would need locks, and waiting for locks costs more than the matching itself.
One thread also makes the result **deterministic**: the same inputs always give the same trades, with the same ids.
Steps 5 and 6 depend on that.

The engine saves a snapshot of the book every 10,000 commands. After a crash it loads the last snapshot and replays
only what came after it.

*What about the same command twice in the log?* The engine remembers which order ids it has seen, in a sliding bitmap
(one bit per id), and drops the second copy. Without it, "retry safely" could have executed an order twice.

Code: `OrderBook`, `OrderIdReplayWindow`, `KafkaMatchingConsumerLoop`. Decisions: ADR 0002, 0011.

### 5. Settlement writes the ledger

For every new order the engine first emits a *hold*, then its *trades*, then its *end* (filled, cancelled or
rejected), all into one ordered stream. Settlement applies them to PostgreSQL:

| Event | What changes in the ledger |
| :--- | :--- |
| hold | the order's funds move from available to locked |
| trade | the buyer's locked money goes to the seller, the seller's locked coins go to the buyer |
| end | whatever the order did not spend goes back to available |

Each trade writes four rows that add up to zero per asset. That is **double-entry bookkeeping**: money can move, but a
row that creates or destroys it cannot balance.

*Why one stream and not three?* Kafka keeps order only within one partition. If trades travelled separately from
holds, a trade could arrive before the money it spends.

*What about the same event twice?* Each event has a fixed id, stored in the same database transaction as its effect.
A second delivery finds the id and changes nothing. Delivery is "at least once"; the effect is exactly once.

**How it became fast.** One transaction per event cost three network round trips each, and settlement fell far behind.
Now a poll of up to 500 events is one transaction:

1. mark all 500 event ids, and lock every account and order involved, in one fixed order;
2. work out the result in memory, event by event, with exact integers;
3. write the outcome once, and force it to disk once.

The batch only handles the ordinary case. If anything is unusual (a repeated event, a missing hold, too little money),
the whole transaction is rolled back and the same events go through the older one-at-a-time code, which decides what is
wrong and stops exactly there. So there is still only one place that refuses money movements, and a test compares both
ways row by row on random event streams.

Code: `LedgerBatch`, `PostgresSettlementRepository`, `SettlementEventConsumer`. Decisions: ADR 0009, 0014, 0021.

### 6. Risk sync tells Redis what happened

The gateway decides from Redis, so Redis must learn the outcome of each trade. Risk sync reads the same ordered stream
and applies a poll of events in one script call.

*What if a trade is missing?* Trade ids are consecutive per symbol. If the next one is not "last + 1", risk sync stops
instead of applying it, because continuing would hide the gap for ever.

Code: `RiskHoldSyncConsumer`, `apply_batch.lua`. Decisions: ADR 0016, 0020.

### 7. Market data shows the book

The engine also publishes every change to the book. The market-data service rebuilds the visible book from them and
pushes it to WebSocket clients. A client too slow to keep up is disconnected, so it cannot slow the others down.

Code: `L2OrderBookView`, `MarketDataWebSocketServer`. Decisions: ADR 0005, 0010.

## The five rules behind it

1. **Write it down before acting on it.** Intents before side effects, the log before "accepted", the ledger before
   the offset.
2. **Make every step safe to repeat.** Crashes are handled by doing the step again, so doing it again must change
   nothing.
3. **One order for everything that touches money.** One stream, one lock order, one thread per book.
4. **Stop rather than guess.** A service that meets something impossible exits with an error naming the event. It is
   restarted and tries again. It never skips.
5. **Two books, compared.** Redis (fast) and PostgreSQL (the truth) are compared continuously. A bug that fools one
   shows up as a difference.

## Questions worth being able to answer

- Why is "accepted" sent after the Kafka write and not before?
- What exactly happens if the gateway dies between reserving funds and writing the order?
- Why can the engine drop its memory but settlement cannot drop its database?
- Two services process the same trade twice after a crash. Why is no money wrong?
- Why does the settlement batch roll back everything when one event is odd, instead of fixing that event?
- What would break if a trade could overtake the hold that pays for it?

Each answer is in the section above it; the ADR named there has the alternatives and the measurements.
