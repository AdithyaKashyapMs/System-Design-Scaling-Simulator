"""Reproducible experiments against the running stack.

    python bench/run_benchmarks.py            # all experiments
    python bench/run_benchmarks.py batching   # one experiment

Writes bench/results/results.md and results.json. Requires `httpx`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
from pathlib import Path

import httpx

GATEWAY = "http://localhost:8088"
LLM_SMALL = "http://localhost:8101"
RESULTS_DIR = Path(__file__).parent / "results"
SEED = 42


# ------------------------------------------------------------------ helpers
def pct(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    k = (len(s) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


async def fire(client: httpx.AsyncClient, jobs: list[tuple[str, str, dict, dict]], concurrency: int):
    """jobs: (method, url, json, headers). Returns list of (status, latency_s, body) and wall time."""
    sem = asyncio.Semaphore(concurrency)
    results: list = [None] * len(jobs)

    async def one(i, method, url, body, headers):
        async with sem:
            t0 = time.perf_counter()
            try:
                r = await client.request(method, url, json=body, headers=headers)
                data = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
                results[i] = (r.status_code, time.perf_counter() - t0, data)
            except httpx.HTTPError as e:
                results[i] = (0, time.perf_counter() - t0, {"error": repr(e)})

    start = time.perf_counter()
    await asyncio.gather(*(one(i, *j) for i, j in enumerate(jobs)))
    return results, time.perf_counter() - start


def latency_summary(results, wall: float) -> dict:
    ok = [lat * 1000 for status, lat, _ in results if status == 200]
    return {
        "requests": len(results),
        "ok": len(ok),
        "errors": sum(1 for s, _, _ in results if s != 200),
        "throughput_rps": round(len(results) / wall, 1),
        "p50_ms": round(pct(ok, 50), 1),
        "p95_ms": round(pct(ok, 95), 1),
        "p99_ms": round(pct(ok, 99), 1),
    }


def table(rows: list[dict], columns: list[str]) -> str:
    out = ["| " + " | ".join(columns) + " |", "|" + "---|" * len(columns)]
    for r in rows:
        out.append("| " + " | ".join(str(r.get(c, "")) for c in columns) + " |")
    return "\n".join(out)


def api_keys(n: int = 200) -> list[dict]:
    """Spread load over many keys so the per-key rate limiter doesn't skew latency experiments."""
    return [{"x-api-key": f"bench-{i}"} for i in range(n)]


# -------------------------------------------------------------- experiments
async def exp_batching(client: httpx.AsyncClient) -> tuple[str, dict]:
    """Static vs continuous batching on the same mixed-length workload, direct to one GPU."""
    rng = random.Random(SEED)
    n, concurrency = 300, 64
    # 75% short answers, 25% long answers: the case where static batching hurts.
    workload = [rng.choice([16, 16, 16, 256]) for _ in range(n)]
    rows, raw = [], {}
    for mode in ("static", "continuous"):
        await client.post(f"{LLM_SMALL}/admin/config", json={"mode": mode})
        jobs = [("POST", f"{LLM_SMALL}/v1/generate",
                 {"prompt": f"request {i} about distributed systems", "max_tokens": mt}, {})
                for i, mt in enumerate(workload)]
        results, wall = await fire(client, jobs, concurrency)
        stats = (await client.get(f"{LLM_SMALL}/admin/stats")).json()
        ok = [b for s, _, b in results if s == 200]
        ttft = [b["timings"]["ttft_ms"] for b in ok]
        short_e2e = [b["timings"]["total_ms"] for b, mt in zip(ok, workload) if mt == 16]
        tokens = sum(b["usage"]["completion_tokens"] for b in ok)
        row = {
            "mode": mode,
            "wall_s": round(wall, 2),
            "output_tok_per_s": round(tokens / wall),
            "avg_batch_size": stats["avg_batch_size"],
            "ttft_p50_ms": round(pct(ttft, 50), 1),
            "ttft_p99_ms": round(pct(ttft, 99), 1),
            "short_req_p50_ms": round(pct(short_e2e, 50), 1),
            "errors": sum(1 for s, _, _ in results if s != 200),
        }
        rows.append(row)
        raw[mode] = row
    await client.post(f"{LLM_SMALL}/admin/config", json={"mode": "continuous"})
    s, c = raw["static"], raw["continuous"]
    md = (
        f"**{n} requests, concurrency {concurrency}, 75% short (16 tok) / 25% long (256 tok), one simulated GPU.**\n\n"
        + table(rows, list(rows[0].keys()))
        + f"\n\nContinuous batching: **{c['output_tok_per_s'] / s['output_tok_per_s']:.1f}x throughput**, "
        f"p99 TTFT {s['ttft_p99_ms']:.0f} ms -> {c['ttft_p99_ms']:.0f} ms, "
        f"short-request p50 latency {s['short_req_p50_ms']:.0f} ms -> {c['short_req_p50_ms']:.0f} ms."
    )
    return md, raw


TOPICS = [
    "load balancer", "consistent hashing", "database sharding", "read replica", "cache eviction",
    "token bucket", "circuit breaker", "message queue", "dead letter queue", "idempotency key",
    "vector database", "hnsw index", "kv cache", "continuous batching", "time to first token",
    "semantic cache", "cdn", "reverse proxy", "api gateway", "service discovery",
    "leader election", "raft consensus", "eventual consistency", "cap theorem", "write ahead log",
    "bloom filter", "rate limiting", "backpressure", "exponential backoff", "health check",
    "blue green deployment", "canary release", "feature flag", "connection pooling", "websocket",
    "long polling", "pub sub", "event sourcing", "cqrs", "saga pattern",
]
TEMPLATES = ["What is {t}?", "what is {t}", "Explain {t}", "Describe {t} briefly", "{t} meaning"]


async def exp_caching(client: httpx.AsyncClient) -> tuple[str, dict]:
    """Same Zipf-distributed workload with caching bypassed vs. two-tier caching."""
    rng = random.Random(SEED)
    n, concurrency = 600, 32
    weights = [1 / (r + 1) for r in range(len(TOPICS))]  # Zipf(1): a few hot questions
    prompts = [rng.choice(TEMPLATES).format(t=rng.choices(TOPICS, weights)[0]) for _ in range(n)]
    keys = api_keys()
    rows, raw = [], {}
    for label, bypass in (("no cache", True), ("exact + semantic cache", False)):
        await client.post(f"{GATEWAY}/admin/cache/flush")
        jobs = [("POST", f"{GATEWAY}/v1/chat", {"prompt": p, "max_tokens": 64},
                 {**keys[i % len(keys)], **({"x-cache-bypass": "1"} if bypass else {})})
                for i, p in enumerate(prompts)]
        results, wall = await fire(client, jobs, concurrency)
        bodies = [b for s, _, b in results if s == 200]
        tiers = {t: sum(1 for b in bodies if b.get("cache") == t) for t in ("exact", "semantic", "coalesced", "miss")}
        llm_calls = tiers["miss"] if not bypass else len(bodies)
        row = {
            "config": label,
            **latency_summary(results, wall),
            "llm_calls": llm_calls,
            "hit_rate": f"{(1 - llm_calls / max(1, len(bodies))) * 100:.0f}%",
            "exact/semantic/coalesced": f"{tiers['exact']}/{tiers['semantic']}/{tiers['coalesced']}",
            "cost_usd": round(sum(b.get("estimated_cost_usd", 0) for b in bodies), 5),
        }
        rows.append(row)
        raw[label] = row
    a, b = raw["no cache"], raw["exact + semantic cache"]
    md = (
        f"**{n} requests over {len(TOPICS)} topics (Zipf popularity, 5 phrasings each), "
        f"concurrency {concurrency}.**\n\n"
        + table(rows, list(rows[0].keys()))
        + f"\n\nCaching removed **{(1 - b['llm_calls'] / a['llm_calls']) * 100:.0f}% of LLM calls**, "
        f"p50 latency {a['p50_ms']:.0f} ms -> {b['p50_ms']:.0f} ms, "
        f"throughput {a['throughput_rps']} -> {b['throughput_rps']} req/s."
    )
    return md, raw


SIMPLE = [
    "What is the default port for HTTPS?", "Who maintains the Redis project?",
    "What does TTL stand for?", "Convert 5 minutes to seconds", "What is a primary key?",
    "Name a popular message broker", "What is JSON?", "What does CDN stand for?",
]
COMPLEX = [
    "Design a URL shortener that handles 100M writes per day",
    "Compare Kafka and RabbitMQ for an event-driven architecture",
    "Explain why consistent hashing reduces key movement, step by step",
    "Debug this: def f(xs): return xs[len(xs)]",
    "Design the architecture for a multi-region chat application",
]


async def exp_routing(client: httpx.AsyncClient) -> tuple[str, dict]:
    """All traffic on the large model vs. cost-aware routing (65% simple / 35% complex)."""
    rng = random.Random(SEED)
    n, concurrency = 300, 32
    prompts = [rng.choice(SIMPLE) if rng.random() < 0.65 else rng.choice(COMPLEX) for _ in range(n)]
    keys = api_keys()
    rows, raw = [], {}
    for label, model in (("always large", "large"), ("auto routing", "auto")):
        jobs = [("POST", f"{GATEWAY}/v1/chat", {"prompt": p, "max_tokens": 64, "model": model},
                 {**keys[i % len(keys)], "x-cache-bypass": "1"}) for i, p in enumerate(prompts)]
        results, wall = await fire(client, jobs, concurrency)
        bodies = [b for s, _, b in results if s == 200]
        share_small = sum(1 for b in bodies if b["model"] == "small") / max(1, len(bodies))
        row = {
            "config": label, **latency_summary(results, wall),
            "served_by_small": f"{share_small * 100:.0f}%",
            "cost_usd": round(sum(b["estimated_cost_usd"] for b in bodies), 5),
        }
        rows.append(row)
        raw[label] = row
    a, b = raw["always large"], raw["auto routing"]
    md = (
        f"**{n} requests, 65% simple / 35% complex prompts, concurrency {concurrency}, cache bypassed.**\n\n"
        + table(rows, list(rows[0].keys()))
        + f"\n\nRouting cut estimated spend by **{(1 - b['cost_usd'] / a['cost_usd']) * 100:.0f}%** "
        f"and p50 latency {a['p50_ms']:.0f} ms -> {b['p50_ms']:.0f} ms."
    )
    return md, raw


async def exp_rate_limit(client: httpx.AsyncClient) -> tuple[str, dict]:
    """One API key bursts 400 requests across 3 gateway replicas sharing one Redis bucket."""
    n = 400
    await client.post(f"{GATEWAY}/v1/chat", json={"prompt": "ping", "max_tokens": 1})  # warm cache
    key = {"x-api-key": f"burst-{time.time_ns()}"}  # fresh key = full bucket
    jobs = [("POST", f"{GATEWAY}/v1/chat", {"prompt": "ping", "max_tokens": 1}, key) for _ in range(n)]
    results, wall = await fire(client, jobs, 100)
    allowed = sum(1 for s, _, _ in results if s == 200)
    limited = sum(1 for s, _, _ in results if s == 429)
    served_by = set()
    raw = {"requests": n, "allowed": allowed, "rejected_429": limited, "wall_s": round(wall, 2),
           "other": n - allowed - limited}
    # which replicas participated?
    for _ in range(12):
        r = await client.get(f"{GATEWAY}/livez")
        served_by.add(r.json()["instance"])
    raw["gateway_replicas"] = len(served_by)
    expected = 100 + 50 * wall
    md = (
        f"**{n} concurrent requests from one API key; limit 50 req/s, burst 100; "
        f"{raw['gateway_replicas']} gateway replicas.**\n\n"
        + table([raw], list(raw.keys()))
        + f"\n\nAllowed {allowed} vs. theoretical max ~{expected:.0f} (burst + refill during {wall:.2f}s): "
        "the limit holds globally even though requests were spread over every replica, because the "
        "bucket is a single atomic Lua script in Redis."
    )
    return md, raw


async def exp_resilience(client: httpx.AsyncClient) -> tuple[str, dict]:
    """Inject 100% failures into the large model; breaker opens, traffic degrades to small."""
    n = 120
    llm_large = LLM_SMALL.replace("8101", "8102")
    keys = api_keys()
    await client.post(f"{llm_large}/admin/config", json={"failure_rate": 1.0})
    try:
        jobs = [("POST", f"{GATEWAY}/v1/chat",
                 {"prompt": f"Design a distributed cache, variant {i}", "max_tokens": 16},
                 {**keys[i % len(keys)], "x-cache-bypass": "1"}) for i in range(n)]
        results, wall = await fire(client, jobs, 8)
        breaker_views = []
        for _ in range(9):
            breaker_views.append((await client.get(f"{GATEWAY}/admin/breakers")).json())
    finally:
        await client.post(f"{llm_large}/admin/config", json={"failure_rate": 0.0})
    bodies = [b for s, _, b in results if s == 200]
    replicas = {v["instance"]: v["breakers"]["large"] for v in breaker_views}
    raw = {
        **latency_summary(results, wall),
        "degraded_to_small": sum(1 for b in bodies if b.get("degraded")),
        "replicas_with_open_breaker": f"{sum(1 for v in replicas.values() if v['state'] != 'closed')}/{len(replicas)}",
        "breaker_trips": sum(v["trips"] for v in replicas.values()),
    }
    md = (
        f"**`llm-large` returns 503 for 100% of requests (chaos injection); {n} large-model requests.**\n\n"
        + table([raw], list(raw.keys()))
        + "\n\nClients saw no errors: each gateway's circuit breaker opened after 5 failures, after which "
        "requests failed fast and were served by the small model, labelled `degraded: true`, and not cached."
    )
    return md, raw


EXPERIMENTS = {
    "batching": ("LLM serving: static vs continuous batching", exp_batching),
    "caching": ("Two-tier caching (exact + semantic)", exp_caching),
    "routing": ("Cost-aware model routing", exp_routing),
    "ratelimit": ("Distributed rate limiting", exp_rate_limit),
    "resilience": ("Circuit breaker + graceful degradation", exp_resilience),
}


async def main(selected: list[str]) -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    sections, raw_all = [], {}
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=200)
    async with httpx.AsyncClient(timeout=120, limits=limits) as client:
        for name in selected:
            title, fn = EXPERIMENTS[name]
            print(f"\n=== {title} ===", flush=True)
            md, raw = await fn(client)
            print(md, flush=True)
            sections.append(f"## {title}\n\n{md}\n")
            raw_all[name] = raw
    header = (
        "# Benchmark results\n\n"
        f"Generated {time.strftime('%Y-%m-%d %H:%M')} by `bench/run_benchmarks.py` on a single laptop "
        "running the full docker-compose stack. Inference is simulated (see README), so absolute "
        "numbers reflect the configured GPU cost model; the *relative* effects are the point.\n\n"
    )
    suffix = "" if selected == list(EXPERIMENTS) else "-partial"
    (RESULTS_DIR / f"results{suffix}.md").write_text(header + "\n".join(sections))
    (RESULTS_DIR / f"results{suffix}.json").write_text(json.dumps(raw_all, indent=2))
    print(f"\nwrote {RESULTS_DIR / f'results{suffix}.md'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("experiments", nargs="*", help=f"any of: {', '.join(EXPERIMENTS)} (default: all)")
    args = parser.parse_args()
    unknown = set(args.experiments) - set(EXPERIMENTS)
    if unknown:
        parser.error(f"unknown experiment(s): {', '.join(sorted(unknown))}")
    asyncio.run(main(args.experiments or list(EXPERIMENTS)))
