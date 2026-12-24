# ADR 0022: A Short Way for Amounts a Lua Number Holds Exactly

- **Status:** Accepted
- **Date:** 2026-12-24

## Context

Redis runs every script on one thread. Under a closed loop of 128 connections that thread was busy for about three
quarters of the time, and one risk-sync batch (`apply_batch.lua`) held it for 5 to 22 ms. Every admission that arrives
meanwhile waits behind it.

`apply_trade.lua` made 39 Redis commands per trade. Lua numbers are exact only up to 2^53 and balances are 64-bit, so
each question ("is enough locked?", "does this pass the limit?") was answered by writing, looking at the sign of the
result and writing back.

## Decision

When every amount of a trade has at most 15 digits, the script reads the values once, compares them as numbers and
writes the result: 15 commands. Such numbers, and the sum of three of them, are below 2^53, so the comparison is exact.
Amounts are still written only by `HINCRBY` with the original strings. If any amount is longer, is not a plain
non-negative integer, or two keys that should differ are the same, the whole trade goes the old way, which stays.

The usual case of the replay check (the mark is the id just before this trade) is now one string comparison instead of
a comparison digit by digit.

- *Smaller batches*: **rejected**. Each call waits for its own fsync, so risk sync would fall behind, and the total
  work on the Redis thread stays the same.
- *Only the short way*: **rejected**. Amounts of 16 digits and more are valid here.

## Evidence

- `RedisTradeShortWayLiveTest` runs the script as shipped and the script with the short way switched off on 4,000
  random states drawn around the boundaries. Replies and resulting keys are identical.
- All 85 tests of `com.vortex.risk` pass against a live Redis, 0 skipped.
- Script time in a throwaway Redis without persistence, three alternating pairs: 1.41, 1.54, 1.82 s per 10,000 trades
  before; 0.67, 0.96, 1.10 s after.

- End to end on a quiet laptop at 128 connections, eight runs in the order A B B A A B B A
  ([raw output](../benchmarks/raw/2026-12-24/ceiling/README.md)):

| | Runs, requests/s | Mean |
| :--- | :--- | ---: |
| Before | 1,449, 1,335, 1,197, 1,270 | 1,313 |
| With the short way | 1,480, 1,510, 1,410, 1,482 | 1,470 |

About 12% more. The short way was ahead in each of the four neighbouring pairs, by 2 to 18%. The ranges still overlap by
one run, and a single run of the old script a few minutes later reached 1,631, so the size of the gain is uncertain.
Fourteen earlier runs on the same laptop while it was busy were too noisy to show one.

## Tried and not kept

A CPU profile of the gateway showed two things that looked wasteful: every order's token was verified twice, and the
thread that follows `orders.events` fetched a few records at a time (14% of the samples). Verifying once and waiting
5 ms between fetches gave 1,484, 1,414, 1,390 and 1,587 requests/s against 1,538, 1,441, 1,554 and 1,309 without: means
of 1,469 and 1,460. That is no gain, so the simpler code stays.

The same runs showed that a gateway costs about 2.2 ms of CPU per request in the first minute after a start and about
1.2 ms after that, while the JVM compiles its code. Compare only runs of the same age.
