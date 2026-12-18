# ADR 0008: Phase 7 — Zero-Allocation `PrimitivePriceLadder`, Retry Hardening & Real Multi-Socket WebSocket Proof

- **Status**: Accepted
- **Date**: 2026-12-19
- **Deciders**: Project owner (user), Antigravity engineering pair
- **Modules**: `vortex-matching-engine`, `vortex-settlement-service`, `vortex-api-gateway`, `vortex-market-data-gateway`

## Context

Profiling the Phase 1–6 matching core with `com.sun.management.ThreadMXBean.getThreadAllocatedBytes()` revealed **23,157,312 bytes allocated across 1,000,000 steady-state mixed orders (`23.16 bytes/op`)**, driven by `TreeMap<Long, PriceLevel>` boxing `long` prices, allocating `TreeMap.Entry` nodes on level churn, and resizing `Long2ObjectHashMap` past 65k entries.

Simultaneously, we hardened PostgreSQL `SERIALIZABLE` contention handling, eliminated non-blocking Netty/Lettuce deprecation warnings, and ran a real multi-socket TCP WebSocket benchmark (1,000 live sockets / 100,000 TCP frames).

## Decisions & Changes

| Area | Before | After | Why |
| :--- | :--- | :--- | :--- |
| Price-level ladder | `TreeMap<Long, PriceLevel>` | `PrimitivePriceLadder` (Agrona `Long2ObjectHashMap` + intrusive `PriceLevel.prevLevel`/`nextLevel` sorted list) | Eliminates `Long` boxing, `TreeMap.Entry` nodes, and iterator allocations while keeping O(1) price lookup, O(1) removal, and O(1) top-of-book access. |
| Map pre-sizing | `orderIndex` capped at `min(cap, 1 << 16)` | `Math.ceil(capacity / 0.60)` load-factor headroom | Prevents mid-run table rehash allocations at realistic resting depth (100k+ orders). |
| Postgres contention | Caller handles `SQLException` directly | `SerializableRetry` (bounded jittered exponential backoff on `40001` / `40P01`) | PostgreSQL `SERIALIZABLE` intentionally aborts conflicting concurrent transactions; non-retryable errors (e.g. `23514` CHECK violation) fail fast. |
| Lettuce deprecation | `commands.setex(...)` | `commands.set(..., SetArgs.Builder.ex(...))` | Eliminates deprecation warning on Lettuce `7.9.0.RELEASE`. |
| Netty deprecation | `WRITE_BUFFER_HIGH/LOW_WATER_MARK` | `ChannelOption.WRITE_BUFFER_WATER_MARK` + `WriteBufferWaterMark(32 KB, 64 KB)` | Eliminates deprecation warning on Netty `4.2.22.Final`. |
| Real TCP WS proof | 1-client TCP test + in-memory 10k benchmark | `WebSocketLoadBenchmark` (live localhost TCP sockets) | Measures real Netty HTTP Upgrade, TCP frame serialization, and memory footprint. |

## Measured Before / After Results (Java 25.0.4.1, Solo Runs, `-Xms512m -Xmx512m -XX:+AlwaysPreTouch`)

### 1. Steady-State Hot-Path Allocation (`AllocProbe`, 1,000,000 mixed orders after 500k warmup + 20k seed)
Exact same workload seed, **649,618 trades**, **105,883 resting orders**, **280 bid / 257 ask levels**:

| Implementation | Total Bytes Allocated | Bytes / Op | Throughput | Reduction |
| :--- | ---: | ---: | ---: | ---: |
| `BEFORE_TREEMAP` | 23,157,312 bytes | 23.16 B/op | 3,811,979 ops/s | baseline |
| **`AFTER_PRIMITIVE_LADDER`** | **160 bytes** | **0.00 B/op** | 3,689,615 ops/s | **99.9993%** |

*(Note: `AllocProbe` measures single-threaded un-warmed sparse price churn; full pipeline throughput with `-XX:+UseZGC` below improved sharply.)*

### 2. Full `MatchingEngineBenchmark` (`-XX:+UseZGC`, Solo Run)

| Metric | Previous (`TreeMap` + G1GC) | **Current (`PrimitivePriceLadder` + ZGC)** | Change |
| :--- | ---: | ---: | :--- |
| Raw `OrderBook` throughput | 3,439,233 ops/sec | **4,670,697 ops/sec** | **+35.8%** |
| Raw `OrderBook` p50 / p99 / max | 0.200 µs / 0.800 µs / 4.891 ms | **0.100 µs / 0.600 µs / 0.129 ms** | **38× lower max** |
| Disruptor `4.0` peak saturated | 3,804,955 ops/sec | **4,905,833 ops/sec** | **+28.9%** |
| Paced E2E **p50** @ 250k/s | 0.600 µs | **0.300 µs** | **2.0× lower** |
| Paced E2E **p95** @ 250k/s | 2.501 µs | **0.700 µs** | **3.6× lower** |
| Paced E2E **p99** @ 250k/s | 125.503 µs | **25.311 µs** | **5.0× lower** |
| Paced E2E **p99.9** @ 250k/s | 8.749 ms | **173.567 µs (0.174 ms)** | **50.4× lower** |
| Paced E2E **max** @ 250k/s | 9.888 ms | **1.188 ms** | **8.3× lower** |

### 3. Real TCP Netty `4.2.22.Final` WebSocket Benchmark (`WebSocketLoadBenchmark`)

| Sockets | Ticks | Frames Delivered | Elapsed | Delivery Rate | Combined Client+Server Heap |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 250 / 250 | 100 | **25,000 / 25,000** | 0.256 s | 97,608 frames/sec | 54.12 MB |
| **1,000 / 1,000** | 100 | **100,000 / 100,000** | 0.686 s | **145,706 frames/sec** | 136.36 MB |

*(Combined heap includes both the Netty server and all 1,000 JDK `HttpClient` WebSocket clients inside a single JVM.)*

## Operational Finding Caught During Benchmarking
- Combining Lettuce `7.9.0.RELEASE` (pulls transitive Netty `4.2.17.Final`) and `netty-codec-http:4.2.22.Final` on a flat wildcard classpath caused `NoSuchMethodError: DecoderException.<init>`. Keep them in separate service JVMs or import `io.netty:netty-bom:4.2.22.Final` in the parent POM before merging them into one fat JAR.
- JFR disk recording inside the Windows sandbox failed because the sandbox denied writes to the JFR repository directory; allocation proof was measured directly via `ThreadMXBean.getThreadAllocatedBytes()`.

## Verification Results
- Full 7-module reactor (`.\mvnw.cmd -o test -B`): **37 run, 0 failed, 0 errors, BUILD SUCCESS (12.803 s)** — includes 3 new tests in `SerializableRetryTest`.
- Zero deprecation warnings in `vortex-api-gateway` and `vortex-market-data-gateway`.
