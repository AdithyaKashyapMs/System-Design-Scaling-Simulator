# AI Platform at Scale

**A working, observable LLM-serving platform built to demonstrate system design: load balancing, distributed rate limiting, two-tier semantic caching, cost-aware model routing, circuit breakers, continuous-batching inference, RAG over a vector database, and async ingestion, all measured with reproducible benchmarks.**

It runs in two modes from the same code: **real models** (Qwen 2.5 0.5B / 1.5B and nomic-embed-text, served by Ollama on the Apple GPU) or a **simulated GPU** for CI and machines without Ollama.

One `docker compose up` starts 14 containers. Every design decision below has a benchmark that shows its effect, and a **live control room** at http://localhost:8088 lets you drive traffic, break things, and watch the system react.

### The control room

![Control room: live architecture map, KPIs and traffic controls running real models](docs/images/control-room.png)

![Request trace waterfall and paid-vs-free success rates under overload](docs/images/trace-and-tiers.png)

- **Live architecture map.** Animated requests flow nginx → gateway replicas → models or cache. Nodes turn red when a circuit breaker opens.
- **KPIs with sparklines:** throughput, p99 latency, cache hit rate, tokens/s, $/hour, error rate.
- **Real-time charts:** latency percentiles, request outcomes, cache tiers, tokens/s per model, TTFT p99, load per replica. Each has hover tooltips and a table view.
- **GPU panels:** live batch slots, queue depth and KV-cache utilisation for each model.
- **Traffic generator:** presets (realistic, viral question, reasoning-heavy, RAG), an arrival-rate slider, and a one-API-key mode that trips the rate limiter.
- **Chaos lab:** take the large model down, switch static/continuous batching, flush caches.
- **Request tracing:** click any request in the live feed to see its waterfall across gateway → Redis → embeddings → pgvector → inference queue → prefill → decode. Shareable as `/?trace=<id>`.
- **Paid vs free tiers:** a paid-user slider and a live success-rate chart per tier.
- **Playground:** streaming chat and RAG with cited sources, plus a live request feed.

Built as plain HTML/CSS/JS with hand-written SVG charts (no build step, no CDN), served by nginx, light and dark themes.

![CI](https://github.com/AdithyaKashyapMs/System-Design-Scaling-Simulator/actions/workflows/ci.yml/badge.svg)

---

## Architecture

```mermaid
flowchart LR
    C[Clients / Locust] --> N[nginx<br/>L7 load balancer<br/>least_conn + DNS re-resolve]
    N --> G1[Gateway 1]
    N --> G2[Gateway 2]
    N --> G3[Gateway 3]

    subgraph Gateway["API gateway (FastAPI, stateless, x3)"]
      direction TB
      RL[Token-bucket<br/>rate limiter] --> CA[L1 exact cache<br/>L2 semantic cache<br/>single-flight]
      CA --> RT[Cost-aware<br/>model router]
      RT --> CB[Circuit breakers<br/>+ fallback]
    end
    G1 & G2 & G3 -.-> Gateway

    CB --> S[llm-small<br/>continuous batching<br/>KV-cache budget]
    CB --> L[llm-large<br/>continuous batching<br/>KV-cache budget]

    G1 & G2 & G3 <--> R[(Redis<br/>rate limits, L1 cache,<br/>job status, Streams)]
    G1 & G2 & G3 <--> P[(Postgres + pgvector<br/>HNSW: chunks,<br/>semantic cache)]

    G1 & G2 & G3 -- XADD --> R
    R -- XREADGROUP --> W[Ingest workers x2<br/>chunk, embed, upsert]
    W --> P

    PR[Prometheus] -. scrape .-> G1 & S & L
    G1 & S & L & W -. OTLP spans .-> J[Jaeger]
    GR[Grafana] --> PR
```

| Request path | What happens |
|---|---|
| `POST /v1/chat` | rate limit → L1 exact cache → L2 semantic cache → single-flight → route small/large → circuit breaker → inference (JSON or SSE stream) → async cache fill |
| `POST /v1/rag` | rate limit → embed question → HNSW top-k in pgvector → grounded prompt → route → inference → answer + cited sources |
| `POST /v1/documents` | rate limit → `202 Accepted` + job id → Redis Stream → worker chunks, embeds and stores idempotently |

---

## Results

Measured on one laptop with `make bench` in simulator mode ([full report](bench/results/results.md)), so the experiments are reproducible on any machine. Focus on the relative effects; the real-model numbers are in [Real models](#real-models-ollama).

<!-- RESULTS:START -->
| Experiment | Baseline | With the technique | Effect |
|---|---|---|---|
| **Continuous batching** (300 mixed-length requests, 1 GPU) | static batching: 407 tok/s, short-request p50 9.6 s | 833 tok/s, short-request p50 2.2 s | **2.0x throughput, 4.4x lower latency for short requests** |
| **Two-tier caching** (600 Zipf-distributed requests, 5 phrasings per topic) | 600 LLM calls, p50 2,189 ms, 14 req/s | 85 LLM calls, p50 47 ms, 78 req/s | **86% fewer LLM calls, 47x lower p50, 5.4x throughput** |
| **Cost-aware routing** (65% simple / 35% complex) | all on large model: $0.0647, p50 8.9 s | 65% on small: $0.0266, p50 1.4 s | **59% lower spend, 6.5x lower p50** |
| **Distributed rate limiting** (400 burst requests, one key, spread over 2 replicas) | limit 50 req/s, burst 100 | 166 allowed vs ~169 theoretical max | **exact global limit across replicas** |
| **Circuit breaker + fallback** (large model 100% failing) | without fallback: every request fails | 120/120 served by small, `degraded: true` | **0 client errors during a full backend outage** |
<!-- RESULTS:END -->

---

## Design decisions and trade-offs

**Load balancing: least-connections, not round-robin.** LLM requests vary 100x in duration (a 16-token answer vs. a 2,000-token essay), so round-robin piles long requests onto unlucky replicas. nginx re-resolves the gateway's DNS every 5 s. Without that, scaling or redeploying the gateway leaves nginx sending traffic to dead IPs (I hit this bug while building the project; see `services/nginx/nginx.conf`).

**Rate limiting: token bucket in Redis via a Lua script.** The gateway has 3 replicas, so an in-process limiter would allow 3x the limit. The refill-and-take runs as one atomic Lua script, so there are no read-modify-write races between replicas, and it uses Redis' `TIME`, so there is no clock skew between replicas. If Redis is down the limiter **fails open**, because briefly losing rate limiting beats a total outage.

**Caching: L1 exact + L2 semantic + single-flight.**
- L1 is a Redis key on the normalised prompt (`"What is X?"` = `"what is x"`): O(1), sub-millisecond.
- L2 is an embedding nearest-neighbour search over past prompts in pgvector (HNSW), so `"Explain load balancers"` reuses the answer to `"What is a load balancer?"`. The similarity threshold (0.90) trades hit rate against the risk of a wrong answer. L2 hits are promoted to L1.
- Single-flight: concurrent identical misses share one LLM call, which prevents a cache stampede when a hot key expires (`coalesced` in the benchmark).
- Degraded (fallback) answers are never cached, so a temporary outage doesn't poison the cache with low-quality answers. RAG answers aren't cached because the corpus changes.
- Redis runs `volatile-lru`, so under memory pressure it evicts only TTL'd keys (cache entries, rate-limit buckets) and never the ingestion stream or job records.

**Model routing.** A large model costs about 15x more per token here, and real price ratios are similar. A transparent heuristic (reasoning keywords matched as whole words, code markers, prompt length) sends simple traffic to the small model. The `RouteDecision` interface could be backed by a trained classifier.

**Resilience: per-replica circuit breakers with graceful degradation.** After 5 consecutive failures a breaker opens and calls fail fast, then a single half-open probe tests recovery. Breakers are deliberately per-replica: they react to what that replica sees, need no coordination, and keep working when Redis is down. If `large` is unavailable the request falls back to `small` and is labelled `degraded: true`. Streams can only fall back before the first byte.

**Inference: continuous batching under a KV-cache budget.** Each inference server is a simulated GPU (see [`engine.py`](services/inference/inference/engine.py)):
- Decode steps are memory-bandwidth-bound (large fixed cost + small per-sequence cost), so batching raises throughput.
- Prefill stalls decoding.
- Every sequence reserves KV memory for `prompt + max_tokens`, and admission stops when the budget is full, so memory, not batch size, limits concurrency.
- Static batching makes short requests wait for the longest one in the batch. Continuous (iteration-level) batching, as in vLLM, lets sequences join and leave on every step.
- A bounded queue sheds load with `503 + Retry-After`, and client disconnects free their KV reservation.

**RAG and async ingestion.**
- Uploads return `202` immediately. Chunking and embedding happen in workers reading a Redis Streams consumer group.
- Delivery is **at-least-once** (XACK only after the DB commit) and processing is **idempotent** (`documents.job_id UNIQUE`), so a crash between commit and ack doesn't duplicate chunks.
- Crashed workers' messages are reclaimed with `XAUTOCLAIM`. Poison messages go to a dead-letter stream after 3 attempts.
- Retrieval uses an HNSW index (approximate nearest-neighbour search instead of a full scan).

**Priority tiers: protect paying customers under overload.** API keys starting `paid-` are paid. The gateway decides the tier (clients can't set it), gives paid keys 4x the rate limit, and passes the tier to the inference servers. Each inference queue (1) admits waiting paid requests before free ones and (2) lets free requests fill only 25% of the queue. Once that share is full, free requests are shed **immediately** with `503 + Retry-After`, which is kinder than a 30 s timeout and doesn't waste GPU time. Free requests are deprioritised, not starved: they run whenever no paid request is waiting. **At 2x real overload, paid success was 97.2% while free was 12.2%.**

**Distributed tracing (OpenTelemetry → Jaeger).** Every request is a trace. Auto-instrumented clients (FastAPI, httpx, Redis, asyncpg) are combined with manual spans for rate limiting, cache lookup and vector search, and the inference servers emit `queue wait`, `prefill → first token` and `decode` spans. Context crosses process boundaries three ways: the W3C `traceparent` header over HTTP; the Redis Stream message, so a document upload's trace **continues into the worker after the queue**; and an `X-Trace-Id` response header the UI uses to fetch the waterfall.

**Observability.** Prometheus discovers every gateway replica through DNS service discovery (scraping through the load balancer would hit a random replica). Grafana is pre-provisioned with 12 panels: RPS by status, p50/p99 latency, cache hit tiers, routing mix, TTFT p50/p99, tokens/s, batch size and queue depth, KV-cache utilisation, breaker state, 429s and degradations, $/hour, and vector-search latency.

---

## Real models (Ollama)

| | Real-model mode (`.env`) | Simulator mode (default, CI) |
|---|---|---|
| Small model | `qwen2.5:0.5b` on the Apple GPU (Metal) | GPU cost model, placeholder tokens |
| Large model | `qwen2.5:1.5b` | GPU cost model, ~3x slower per step |
| Embeddings | `nomic-embed-text` (768-d) | deterministic feature hashing (768-d) |
| Everything else | identical: nginx, gateways, Redis, pgvector, workers, breakers, caches, metrics | identical |

The inference service stays in front of Ollama and still owns admission control, a bounded queue, load shedding, chaos injection, streaming, and TTFT/TPOT metrics. Ollama only does the matrix maths. The gateway, UI and load generator don't know which mode they are in. Every stored vector is tagged with the embedding model that produced it, so vectors from different models are never compared.

```bash
brew install ollama && brew services start ollama
make models      # pulls ~1.7 GB of models, enables 4-way parallel decoding
cp .env.example .env
make down up seed
```

**Measured on an 8 GB M3 MacBook Air (warm):**

| | |
|---|---|
| Small model | ~1 s per answer, 60–120 tok/s |
| Large model | ~4 s per answer, ~30 tok/s |
| RAG (embed + HNSW search + generate) | ~1.5 s |
| Semantic cache hit on a paraphrase | ~0.3 s instead of 1–15 s |
| 4 concurrent requests after enabling `OLLAMA_NUM_PARALLEL=4` | all done in ~1.1 s, vs 2.4 s when Ollama ran them one at a time |

**What real models taught me (and what I changed):**
- **Hidden queues.** Ollama first ran one request at a time while my server assumed 4 slots, so the queue sat inside Ollama where metrics and load shedding couldn't see it. Parallelism now matches (`OLLAMA_PARALLEL`), and extra requests wait in a short, visible queue that sheds with 503.
- **Head-of-line blocking on a shared GPU.** Under load, the tiny embedding calls for semantic-cache lookups queued behind long generations, so requests that *would have hit the cache* took minutes. The lookup now has a **500 ms latency budget**: if the embedding model is busy, the cache is skipped. A cache must never make a request slower.
- **Deadlines.** Every LLM call has a **30 s end-to-end deadline**. Past it the gateway returns 504 and cancels the generation, which frees the GPU slot, and a late request doesn't fall back to another model (that would only make it later).
- **Zombie requests.** When the gateway's deadline fired, the inference server didn't notice the caller had gone and kept generating answers nobody would read, holding GPU slots and starving live requests. The inference server now watches for disconnects and cancels the work, which also aborts the generation inside Ollama. **At the same 3 req/s load, success went from 72% to 98.9%.**
- **Semantic-cache false positives.** "Summarise incident **a3f9c1**" and "…incident **7be204**" embed as almost the same sentence, so the semantic cache returned incident A's answer for incident B. That's a correctness bug, not a stale answer. Prompts containing identifiers (ticket IDs, hashes, years, order numbers) now use the exact cache only.
- **"Busy" is not "broken".** Deliberate load shedding (503) was counted as a backend failure, so circuit breakers tripped and then rejected *everyone*, including the paid tier the shedding was protecting. Shed responses now carry `X-Load-Shed` and don't count against the breaker (0 trips afterwards, down from repeated trips).
- **Priority inversion via request coalescing.** Concurrent identical misses share one LLM call. A paid request riding on a *free* leader's call inherited that call's shedding. Paid requests now only follow paid leaders; free ones can ride along on either.
- **A bug only tracing could find.** Paid requests were still being shed as free. The trace showed inference rejecting a paid request in 0.3 ms as `free`: the chat handler's `tier` variable (customer tier) was overwritten by the *cache* tier (`"miss"`), which normalised to `free`. Each function was correct in isolation; the bug only existed end to end. **After the fix: paid 97.2% vs free 12.2% success at 2x overload (before: paid 54.9%, free 40.2%).**
- **Capacity.** A laptop GPU serves about 4 req/s on the small model and 1 req/s on the large one. Above that the right behaviour is fast shedding plus caching, not an ever-growing queue.
- **Semantic cache threshold.** With real embeddings, paraphrases score 0.92–0.97, but "design a chat app for 5M users" vs "for 100M users" scores 0.85. Those need different answers, so the 0.90 threshold correctly keeps them apart.

---

## Quick start

Requirements: Docker Desktop and Python 3.11+.

```bash
make up          # build + start 14 containers (simulated models unless .env says otherwise)
make seed        # ingest the system-design knowledge base (RAG demo)
make smoke       # 15 end-to-end checks
make dev bench   # local venv, then run all 5 experiments -> bench/results/results.md
```

| URL | |
|---|---|
| **http://localhost:8088** | **Control room**: live architecture map, KPIs, charts, GPU panels, traffic generator, chaos lab, playground |
| http://localhost:8088/docs | API (OpenAPI UI), through nginx |
| http://localhost:3001 | Grafana dashboard "AI Platform at Scale" |
| http://localhost:9090 | Prometheus |
| http://localhost:16686 | Jaeger (distributed traces) |
| http://localhost:8101/admin/stats | `llm-small` scheduler stats (`8102` for large) |

Host ports are configurable: `API_PORT`, `GRAFANA_PORT`, `PROMETHEUS_PORT`, `POSTGRES_PORT`, `LLM_SMALL_PORT`, `LLM_LARGE_PORT`.

### Try it

```bash
# chat: run it twice and watch "cache" go miss -> exact; rephrase it to get "semantic"
curl -s localhost:8088/v1/chat -H 'content-type: application/json' \
  -d '{"prompt": "What is a load balancer?", "max_tokens": 32}'

# complex prompt -> routed to the large model
curl -s localhost:8088/v1/chat -H 'content-type: application/json' \
  -d '{"prompt": "Design a URL shortener for 100M users"}'

# token streaming (SSE)
curl -N localhost:8088/v1/chat -H 'content-type: application/json' \
  -d '{"prompt": "stream please", "max_tokens": 20, "stream": true}'

# RAG with cited sources
curl -s localhost:8088/v1/rag -H 'content-type: application/json' \
  -d '{"question": "How does continuous batching improve GPU throughput?"}'

# chaos: make the large model fail and watch the breakers open in Grafana
curl -s localhost:8102/admin/config -H 'content-type: application/json' -d '{"failure_rate": 1.0}'

# scale the gateway with no nginx restart
docker compose up -d --scale gateway=5 --no-recreate
```

Interactive load: `pip install locust==2.32.4 && make loadtest`, then open http://localhost:8089 and watch Grafana.

---

## Project structure

```text
services/
  common/aicommon/      embeddings, chunking, token counting (shared, dependency-free)
  gateway/gateway/      main.py (API), rate_limiter.py, cache.py, router.py,
                        circuit_breaker.py, llm_client.py, metrics.py
  inference/inference/  engine.py (batching scheduler), server.py (HTTP/SSE)
  worker/worker/        Redis Streams consumer: chunk -> embed -> pgvector
  nginx/ postgres/ prometheus/ grafana/
bench/run_benchmarks.py 5 reproducible experiments
scripts/                seed_docs.py, smoke_test.py
loadtest/locustfile.py
tests/                  unit tests (engine scheduling, breaker, router, cache keys, embeddings)
simulator/              the original single-file, in-process scaling simulator
docker-compose.yml
```

## Testing

- `make test`: 31 unit tests (including the Ollama engine against a fake Ollama server, paid-before-free scheduling, priority-slot cancellation, the identifier guard, and "shedding doesn't trip the breaker") for the logic that is easy to get subtly wrong: continuous vs. static batching, KV-cache admission, cancellation freeing KV, breaker state transitions with a fake clock, routing (including a regression test for substring matches like "im**prove**" → "prove"), cache-key normalisation, chunk overlap and embedding similarity.
- `make smoke`: 15 end-to-end checks against the running stack (miss → exact hit, routing, SSE, ingestion → RAG, 429s, paid tier, a trace in Jaeger, and a trace that crosses the ingestion queue into the worker). Passes in both real-model and simulator mode.
- CI runs both, including `docker compose up --wait` on GitHub Actions.

## The original simulator

[`simulator/system_design_simulator.py`](simulator/system_design_simulator.py) is where this project started: a single-file, in-process simulator that walks from one server to a distributed architecture using threads (`make simulator`). The platform above rebuilds those ideas as real networked services and adds the AI-serving layer.

## Roadmap

- Postgres read replica with replication-lag-aware reads (read-your-writes for job status)
- Token-based quotas (tokens per minute) in addition to requests per second
- Prefix (prompt) caching and chunked prefill in the inference scheduler
- Autoscaling inference replicas on queue depth / KV-cache utilisation
- Real embedding model behind the same interface, plus a recall@k evaluation for retrieval
- OpenTelemetry traces across nginx → gateway → inference

## License

MIT
