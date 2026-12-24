# ADR 0022: A Short Way for Amounts a Lua Number Holds Exactly

- **Status:** Accepted for the script. The effect on the whole system is **not measured yet**: see "Not shown".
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

## Not shown

Six alternating load runs gave 879, 1,187 and 1,156 requests/s before and 1,186, 1,285 and 1,160 after. The ranges
overlap, and another project was using three to four cores of the same laptop, so this is not evidence of a gain end to
end. It has to be repeated on a quiet machine.
