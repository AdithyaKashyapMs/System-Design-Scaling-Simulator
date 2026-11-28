"""API gateway: rate limiting, caching, routing, resilience and RAG in front of the LLM fleet."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import socket
import time
import uuid
from contextlib import asynccontextmanager
from typing import Literal, Optional

import asyncpg
import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from opentelemetry import trace
from opentelemetry.instrumentation.asyncpg import AsyncPGInstrumentor
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.redis import RedisInstrumentor
from prometheus_client import make_asgi_app
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from redis.exceptions import RedisError

from aicommon.embedder import Embedder
from aicommon.embeddings import is_zero, to_pgvector
from aicommon.telemetry import current_trace_id, inject, setup_tracing
from gateway import metrics as m
from gateway.cache import ExactCache, SemanticCache, cache_key, has_identifiers
from gateway.circuit_breaker import STATE_VALUE, CircuitBreaker
from gateway.config import settings
from gateway.llm_client import Backend, BackendClientError, BackendUnavailable, DeadlineExceeded, LLMClient
from gateway.rate_limiter import RedisTokenBucket
from gateway.router import route

log = logging.getLogger("gateway")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

HOSTNAME = socket.gethostname()
INGEST_STREAM = "ingest"

# Tracing: every request becomes a trace spanning Redis, pgvector, the embedding
# model and the inference servers (auto-instrumented clients + manual spans).
TRACER = setup_tracing("gateway")
HTTPXClientInstrumentor().instrument()
AsyncPGInstrumentor().instrument()
RedisInstrumentor().instrument()


def tier_for(api_key: str) -> str:
    """Customer tier. A real system would look the key up; here the prefix decides."""
    return "paid" if api_key.startswith("paid-") else "free"


def _outcome(status: int) -> str:
    if status < 400:
        return "ok"
    return {429: "rate_limited", 503: "shed", 504: "timeout"}.get(
        status, "server_error" if status >= 500 else "client_error")


class State:
    redis: Redis
    pool: asyncpg.Pool
    limiter: RedisTokenBucket
    exact: ExactCache
    semantic: SemanticCache
    llm: LLMClient
    embedder: Embedder
    background: set[asyncio.Task]
    inflight: dict[str, asyncio.Future]


state = State()


async def _connect_db(retries: int = 30) -> asyncpg.Pool:
    for attempt in range(retries):
        try:
            return await asyncpg.create_pool(settings.database_url, min_size=2, max_size=20)
        except (OSError, asyncpg.PostgresError) as e:
            log.warning("database not ready (%s), retry %d", e, attempt + 1)
            await asyncio.sleep(1)
    raise RuntimeError("could not connect to database")


@asynccontextmanager
async def lifespan(_: FastAPI):
    state.redis = Redis.from_url(settings.redis_url, decode_responses=True)
    state.pool = await _connect_db()
    state.limiter = RedisTokenBucket(state.redis, settings.rate_limit_rps, settings.rate_limit_burst)
    state.exact = ExactCache(state.redis, settings.exact_cache_ttl_s)
    state.embedder = Embedder.from_env()
    state.semantic = SemanticCache(
        state.pool, settings.semantic_threshold, settings.semantic_ttl_s, state.embedder.name
    )
    state.llm = LLMClient(
        {
            name: Backend(
                name, url,
                CircuitBreaker(f"llm-{name}", settings.breaker_failure_threshold, settings.breaker_recovery_s),
            )
            for name, url in (("small", settings.llm_small_url), ("large", settings.llm_large_url))
        },
        settings.llm_timeout_s,
        settings.request_deadline_s,
    )
    state.background = set()
    state.inflight = {}
    _publish_breakers()
    yield
    await state.llm.close()
    await state.embedder.close()
    await state.pool.close()
    await state.redis.aclose()


app = FastAPI(title="AI Platform Gateway", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


@app.middleware("http")
async def observe(request: Request, call_next):
    if request.url.path.startswith("/metrics"):
        return await call_next(request)
    start = time.perf_counter()
    status = 500
    try:
        response = await call_next(request)
        status = response.status_code
    finally:
        route_obj = request.scope.get("route")
        path = getattr(route_obj, "path", "unmatched")
        m.REQUESTS.labels(path, str(status)).inc()
        m.LATENCY.labels(path).observe(time.perf_counter() - start)
        tier = getattr(request.state, "tier", None)
        if tier:
            m.TIER_REQUESTS.labels(tier, _outcome(status)).inc()
    response.headers["X-Served-By"] = HOSTNAME
    trace_id = current_trace_id()
    if trace_id:
        response.headers["X-Trace-Id"] = trace_id
    if getattr(request.state, "tier", None):
        response.headers["X-Tier"] = request.state.tier
    remaining = getattr(request.state, "ratelimit_remaining", None)
    if remaining is not None:
        response.headers["X-RateLimit-Remaining"] = str(remaining)
    return response


FastAPIInstrumentor.instrument_app(app, excluded_urls="metrics,livez,healthz,admin", exclude_spans=["receive", "send"])


# --------------------------------------------------------------------- helpers
def _spawn(coro) -> None:
    """Fire-and-forget work that must not add latency to the response."""
    task = asyncio.create_task(coro)
    state.background.add(task)
    task.add_done_callback(state.background.discard)


def _publish_breakers() -> None:
    for name, backend in state.llm.backends.items():
        m.BREAKER_STATE.labels(name).set(STATE_VALUE[backend.breaker.state])


def _account(model: str, usage: dict) -> float:
    prompt_toks = usage.get("prompt_tokens", 0)
    completion_toks = usage.get("completion_tokens", 0)
    m.TOKENS.labels(model, "prompt").inc(prompt_toks)
    m.TOKENS.labels(model, "completion").inc(completion_toks)
    cost = (prompt_toks + completion_toks) / 1000 * settings.cost_per_1k_tokens[model]
    m.COST.labels(model).inc(cost)
    return round(cost, 8)


def _sse(obj) -> str:
    return f"data: {json.dumps(obj)}\n\n"


def _unavailable(e: Exception) -> HTTPException:
    if isinstance(e, DeadlineExceeded):
        return HTTPException(504, str(e))
    return HTTPException(503, f"no model available: {e}", headers={"Retry-After": "2"})


async def rate_limit(request: Request, x_api_key: Optional[str] = Header(None)) -> str:
    api_key = x_api_key or "anonymous"
    tier = tier_for(api_key)
    request.state.tier = tier
    trace.get_current_span().set_attribute("customer.tier", tier)
    multiplier = settings.paid_rate_multiplier if tier == "paid" else 1.0
    try:
        with TRACER.start_as_current_span("rate limit"):
            decision = await state.limiter.acquire(api_key, multiplier=multiplier)
    except RedisError as e:
        # Fail open: losing rate limiting briefly beats a full outage.
        log.warning("rate limiter unavailable, failing open: %s", e)
        return api_key
    request.state.ratelimit_remaining = int(decision.remaining)
    if not decision.allowed:
        m.RATE_LIMITED.inc()
        raise HTTPException(
            429, "rate limit exceeded",
            headers={
                "Retry-After": str(max(1, math.ceil(decision.retry_after_s))),
                "X-RateLimit-Remaining": "0",
            },
        )
    return api_key


async def _cache_lookup(prompt: str, model: str, max_tokens: int, key: str):
    """Returns (payload, tier, similarity). Cache failures never fail the request."""
    with TRACER.start_as_current_span("cache lookup") as span:
        result = await _cache_lookup_inner(prompt, model, max_tokens, key)
        span.set_attribute("cache.result", result[1])
        return result


async def _cache_lookup_inner(prompt: str, model: str, max_tokens: int, key: str):
    try:
        hit = await state.exact.get(key)
        if hit:
            m.CACHE.labels("exact_hit").inc()
            return hit, "exact", 1.0
        if has_identifiers(prompt):
            m.CACHE.labels("semantic_skipped_ids").inc()  # see has_identifiers()
            return None, "miss", None
        try:
            emb = await asyncio.wait_for(state.embedder.embed_one(prompt, "query"),
                                         settings.semantic_embed_budget_s)
        except TimeoutError:
            m.CACHE.labels("skipped_slow").inc()  # embedding model busy: don't wait for it
            return None, "miss", None
        if not is_zero(emb):
            found = await state.semantic.lookup(emb, model, max_tokens)
            if found:
                hit, similarity = found
                m.CACHE.labels("semantic_hit").inc()
                _spawn(state.exact.put(key, hit))  # promote to L1
                return hit, "semantic", round(similarity, 4)
        m.CACHE.labels("miss").inc()
    except (RedisError, asyncpg.PostgresError, OSError, httpx.HTTPError, ValueError) as e:
        m.CACHE.labels("error").inc()
        log.warning("cache lookup failed: %s", e)
    return None, "miss", None


async def _cache_store(prompt: str, model: str, max_tokens: int, key: str, payload: dict) -> None:
    try:
        await state.exact.put(key, payload)
        if has_identifiers(prompt):
            return  # never let an identifier-specific answer match other prompts
        emb = await state.embedder.embed_one(prompt, "query")
        if not is_zero(emb):
            await state.semantic.put(prompt, emb, model, max_tokens, payload)
    except Exception as e:  # noqa: BLE001 - best effort
        log.warning("cache store failed: %s", e)


async def _generate_coalesced(key: str, model: str, prompt: str, max_tokens: int, tier: str):
    """Single-flight: concurrent identical cache misses share one LLM call (prevents stampedes).

    Returns ((response, model_used, degraded), was_follower).

    Leaders are tracked per tier to avoid priority inversion: a paid request
    must never wait on a free request's call (which may be shed first), while
    a free request may happily ride along on a paid one.
    """
    candidates = [f"paid:{key}"] if tier == "paid" else [f"paid:{key}", f"free:{key}"]
    for slot in candidates:
        existing = state.inflight.get(slot)
        if existing is not None:
            m.CACHE.labels("coalesced").inc()
            return await asyncio.shield(existing), True
    slot = f"{tier}:{key}"
    fut: asyncio.Future = asyncio.get_running_loop().create_future()
    fut.add_done_callback(lambda f: f.cancelled() or f.exception())  # mark exception retrieved
    state.inflight[slot] = fut
    try:
        result = await state.llm.generate(model, prompt, max_tokens, tier)
        fut.set_result(result)
        return result, False
    except BaseException as e:
        if not fut.done():
            fut.set_exception(e if isinstance(e, Exception) else BackendUnavailable("cancelled"))
        raise
    finally:
        state.inflight.pop(slot, None)


# ----------------------------------------------------------------------- chat
class ChatRequest(BaseModel):
    prompt: str = Field(min_length=1, max_length=20_000)
    max_tokens: int = Field(64, ge=1, le=1024)
    model: Literal["auto", "small", "large"] = "auto"
    stream: bool = False


@app.post("/v1/chat")
async def chat(body: ChatRequest, request: Request, _: str = Depends(rate_limit)):
    started = time.perf_counter()
    decision = route(body.prompt, None if body.model == "auto" else body.model)
    m.ROUTES.labels(decision.model).inc()
    route_info = {"model": decision.model, "score": decision.score, "reasons": decision.reasons}
    tier = request.state.tier  # customer tier (paid/free); not the cache tier
    trace.get_current_span().set_attributes(
        {"llm.route": decision.model, "llm.route_reasons": ",".join(decision.reasons)}
    )
    bypass = request.headers.get("x-cache-bypass") == "1"
    key = cache_key(body.prompt, decision.model, body.max_tokens)

    def elapsed_ms() -> float:
        return round((time.perf_counter() - started) * 1000, 2)

    if bypass:
        m.CACHE.labels("bypass").inc()
    else:
        cached, cache_tier, similarity = await _cache_lookup(body.prompt, decision.model, body.max_tokens, key)
        if cached:
            resp = {
                **cached, "cache": cache_tier, "similarity": similarity, "route": route_info,
                "degraded": False, "estimated_cost_usd": 0.0, "latency_ms": elapsed_ms(),
            }
            if body.stream:
                return _stream_cached(resp)
            return resp

    if body.stream:
        return await _stream_chat(body, decision.model, route_info, key, bypass, tier)

    follower = False
    try:
        if bypass:
            result = await state.llm.generate(decision.model, body.prompt, body.max_tokens, tier)
        else:
            result, follower = await _generate_coalesced(key, decision.model, body.prompt, body.max_tokens, tier)
    except (BackendUnavailable, DeadlineExceeded) as e:
        raise _unavailable(e)
    except BackendClientError as e:
        raise HTTPException(e.status, e.detail)
    finally:
        _publish_breakers()

    response, used, degraded = result
    if degraded:
        m.DEGRADED.labels(decision.model, used).inc()
    cost = 0.0 if follower else _account(used, response["usage"])
    payload = {
        "id": uuid.uuid4().hex, "model": used, "text": response["text"],
        "usage": response["usage"], "timings": response["timings"],
    }
    # Never cache a degraded answer under the large model's key.
    if not degraded and not bypass and not follower:
        _spawn(_cache_store(body.prompt, decision.model, body.max_tokens, key, payload))
    return {
        **payload, "cache": "coalesced" if follower else "miss", "route": route_info,
        "degraded": degraded, "estimated_cost_usd": cost, "latency_ms": elapsed_ms(),
    }


def _stream_cached(resp: dict) -> StreamingResponse:
    async def events():
        yield _sse({"meta": {k: resp[k] for k in ("model", "cache", "similarity", "route", "degraded")}})
        yield _sse({"token": resp["text"]})
        yield _sse({"done": True, "usage": resp["usage"], "estimated_cost_usd": 0.0})
        yield "data: [DONE]\n\n"

    return StreamingResponse(events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


async def _stream_chat(body: ChatRequest, model: str, route_info: dict, key: str, bypass: bool, tier: str):
    try:
        lines, used, degraded = await state.llm.stream(model, body.prompt, body.max_tokens, tier)
    except (BackendUnavailable, DeadlineExceeded) as e:
        raise _unavailable(e)
    except BackendClientError as e:
        raise HTTPException(e.status, e.detail)
    finally:
        _publish_breakers()
    if degraded:
        m.DEGRADED.labels(model, used).inc()

    async def events():
        yield _sse({"meta": {"model": used, "cache": "miss", "route": route_info, "degraded": degraded}})
        tokens: list[str] = []
        final: Optional[dict] = None
        async for line in lines:  # consume fully so the backend's breaker records success
            if not line.startswith("data: ") or line == "data: [DONE]":
                continue
            event = json.loads(line[6:])
            if "token" in event:
                tokens.append(event["token"])
                yield f"{line}\n\n"
            elif event.get("done"):
                final = event
        _publish_breakers()
        if final is None:
            yield _sse({"error": "stream interrupted"})
            return
        cost = _account(used, final["usage"])
        payload = {
            "id": uuid.uuid4().hex, "model": used, "text": "".join(tokens),
            "usage": final["usage"], "timings": final["timings"],
        }
        if not degraded and not bypass:
            _spawn(_cache_store(body.prompt, model, body.max_tokens, key, payload))
        yield _sse({"done": True, "usage": final["usage"], "timings": final["timings"], "estimated_cost_usd": cost})
        yield "data: [DONE]\n\n"

    return StreamingResponse(
        events(), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ------------------------------------------------------------------------ RAG
class RagRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2_000)
    top_k: int = Field(4, ge=1, le=20)
    max_tokens: int = Field(128, ge=1, le=1024)


RETRIEVE_SQL = """
SELECT c.id, c.document_id, d.title, c.content,
       1 - (c.embedding <=> $1::vector) AS score
FROM chunks c JOIN documents d ON d.id = c.document_id
WHERE c.embedding_model = $3
ORDER BY c.embedding <=> $1::vector
LIMIT $2
"""


@app.post("/v1/rag")
async def rag(body: RagRequest, request: Request, _: str = Depends(rate_limit)):
    try:
        emb = await asyncio.wait_for(state.embedder.embed_one(body.question, "query"), 5.0)
    except TimeoutError:
        raise HTTPException(503, "embedding model busy, try again", headers={"Retry-After": "2"})
    except (httpx.HTTPError, ValueError) as e:
        raise HTTPException(503, f"embedding model unavailable: {e}", headers={"Retry-After": "2"})
    if is_zero(emb):
        raise HTTPException(422, "question has no searchable terms")

    t0 = time.perf_counter()
    with TRACER.start_as_current_span("vector search", attributes={"rag.top_k": body.top_k}):
        rows = await state.pool.fetch(RETRIEVE_SQL, to_pgvector(emb), body.top_k, state.embedder.name)
    retrieval_s = time.perf_counter() - t0
    m.RETRIEVAL.observe(retrieval_s)
    if not rows:
        return {"answer": None, "sources": [], "detail": "knowledge base is empty; POST /v1/documents first"}

    context = "\n\n".join(f"[{i + 1}] {r['content']}" for i, r in enumerate(rows))
    prompt = (
        "Answer the question using only the numbered context passages and cite them.\n\n"
        f"Context:\n{context}\n\nQuestion: {body.question}"
    )
    decision = route(body.question)  # route on the question, not the padded prompt
    m.ROUTES.labels(decision.model).inc()

    t1 = time.perf_counter()
    try:
        response, used, degraded = await state.llm.generate(decision.model, prompt, body.max_tokens,
                                                            request.state.tier)
    except (BackendUnavailable, DeadlineExceeded) as e:
        raise _unavailable(e)
    except BackendClientError as e:
        raise HTTPException(e.status, e.detail)
    finally:
        _publish_breakers()
    if degraded:
        m.DEGRADED.labels(decision.model, used).inc()

    return {
        "answer": response["text"],
        "model": used,
        "degraded": degraded,
        "sources": [
            {
                "document_id": r["document_id"], "title": r["title"], "chunk_id": r["id"],
                "score": round(float(r["score"]), 4), "snippet": r["content"][:200],
            }
            for r in rows
        ],
        "usage": response["usage"],
        "retrieval_ms": round(retrieval_s * 1000, 2),
        "generation_ms": round((time.perf_counter() - t1) * 1000, 2),
        "estimated_cost_usd": _account(used, response["usage"]),
    }


# ------------------------------------------------------------- async ingestion
class DocumentIn(BaseModel):
    title: str = Field(min_length=1, max_length=300)
    text: str = Field(min_length=1, max_length=500_000)


@app.post("/v1/documents", status_code=202)
async def ingest(doc: DocumentIn, _: str = Depends(rate_limit)):
    job_id = uuid.uuid4().hex
    job_key = f"job:{job_id}"
    async with state.redis.pipeline(transaction=True) as pipe:
        pipe.hset(job_key, mapping={"status": "queued", "title": doc.title, "submitted_at": str(time.time())})
        pipe.expire(job_key, 86_400)
        # The trace context rides along in the message so the worker's
        # processing joins this request's trace, across the queue.
        pipe.xadd(INGEST_STREAM, {"job_id": job_id, "title": doc.title, "text": doc.text, **inject()},
                  maxlen=100_000, approximate=True)
        await pipe.execute()
    return {"job_id": job_id, "status": "queued", "status_url": f"/v1/jobs/{job_id}"}


@app.get("/v1/jobs/{job_id}")
async def job_status(job_id: str):
    job = await state.redis.hgetall(f"job:{job_id}")
    if not job:
        raise HTTPException(404, "unknown job")
    return {"job_id": job_id, **job}


# ----------------------------------------------------------------- operations
@app.get("/livez")
async def livez():
    return {"status": "ok", "instance": HOSTNAME}


@app.get("/healthz")
async def healthz():
    checks = {}
    try:
        checks["redis"] = bool(await state.redis.ping())
    except RedisError:
        checks["redis"] = False
    try:
        checks["postgres"] = await state.pool.fetchval("SELECT 1") == 1
    except (asyncpg.PostgresError, OSError):
        checks["postgres"] = False
    checks["breakers"] = {n: b.breaker.state for n, b in state.llm.backends.items()}
    healthy = checks["redis"] and checks["postgres"]
    if not healthy:
        raise HTTPException(503, checks)
    return {"status": "ok", "instance": HOSTNAME, "checks": checks}


def _require_admin() -> None:
    if not settings.admin_enabled:
        raise HTTPException(404)


@app.post("/admin/cache/flush", dependencies=[Depends(_require_admin)])
async def flush_cache():
    deleted = await state.exact.flush()
    await state.semantic.flush()
    return {"exact_keys_deleted": deleted, "semantic_cache": "truncated"}


@app.get("/admin/breakers", dependencies=[Depends(_require_admin)])
async def breakers():
    return {
        "instance": HOSTNAME,
        "breakers": {
            n: {"state": b.breaker.state, "trips": b.breaker.trips,
                "consecutive_failures": b.breaker.consecutive_failures}
            for n, b in state.llm.backends.items()
        },
    }
