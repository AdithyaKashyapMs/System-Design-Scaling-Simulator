# Benchmark results

Generated 2026-11-16 13:02 by `bench/run_benchmarks.py` on a single laptop running the full docker-compose stack. Inference is simulated (see README), so absolute numbers reflect the configured GPU cost model; the *relative* effects are the point.

## LLM serving: static vs continuous batching

**300 requests, concurrency 64, 75% short (16 tok) / 25% long (256 tok), one simulated GPU.**

| mode | wall_s | output_tok_per_s | avg_batch_size | ttft_p50_ms | ttft_p99_ms | short_req_p50_ms | errors |
|---|---|---|---|---|---|---|---|
| static | 49.48 | 407 | 7.83 | 9122.9 | 10857.7 | 9560.9 | 0 |
| continuous | 24.2 | 833 | 24.5 | 1629.5 | 5495.1 | 2151.7 | 0 |

Continuous batching: **2.0x throughput**, p99 TTFT 10858 ms -> 5495 ms, short-request p50 latency 9561 ms -> 2152 ms.

## Two-tier caching (exact + semantic)

**600 requests over 40 topics (Zipf popularity, 5 phrasings each), concurrency 32.**

| config | requests | ok | errors | throughput_rps | p50_ms | p95_ms | p99_ms | llm_calls | hit_rate | exact/semantic/coalesced | cost_usd |
|---|---|---|---|---|---|---|---|---|---|---|---|
| no cache | 600 | 600 | 0 | 14.4 | 2188.9 | 2397.6 | 2473.0 | 600 | 0% | 0/0/0 | 0.00824 |
| exact + semantic cache | 600 | 600 | 0 | 77.7 | 46.6 | 2222.2 | 2333.1 | 85 | 86% | 442/59/14 | 0.00117 |

Caching removed **86% of LLM calls**, p50 latency 2189 ms -> 47 ms, throughput 14.4 -> 77.7 req/s.

## Cost-aware model routing

**300 requests, 65% simple / 35% complex prompts, concurrency 32, cache bypassed.**

| config | requests | ok | errors | throughput_rps | p50_ms | p95_ms | p99_ms | served_by_small | cost_usd |
|---|---|---|---|---|---|---|---|---|---|
| always large | 300 | 300 | 0 | 3.5 | 8943.0 | 9063.8 | 9198.6 | 0% | 0.0647 |
| auto routing | 300 | 300 | 0 | 9.8 | 1384.9 | 7076.2 | 8789.2 | 65% | 0.0266 |

Routing cut estimated spend by **59%** and p50 latency 8943 ms -> 1385 ms.

## Distributed rate limiting

**400 concurrent requests from one API key; limit 50 req/s, burst 100; 2 gateway replicas.**

| requests | allowed | rejected_429 | wall_s | other | gateway_replicas |
|---|---|---|---|---|---|
| 400 | 166 | 234 | 1.39 | 0 | 2 |

Allowed 166 vs. theoretical max ~169 (burst + refill during 1.39s): the limit holds globally even though requests were spread over every replica, because the bucket is a single atomic Lua script in Redis.

## Circuit breaker + graceful degradation

**`llm-large` returns 503 for 100% of requests (chaos injection); 120 large-model requests.**

| requests | ok | errors | throughput_rps | p50_ms | p95_ms | p99_ms | degraded_to_small | replicas_with_open_breaker | breaker_trips |
|---|---|---|---|---|---|---|---|---|---|
| 120 | 120 | 0 | 24.5 | 320.4 | 359.6 | 363.4 | 120 | 2/2 | 2 |

Clients saw no errors: each gateway's circuit breaker opened after 5 failures, after which requests failed fast and were served by the small model, labelled `degraded: true`, and not cached.
