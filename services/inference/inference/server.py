"""HTTP front-end for one model: the simulated GPU engine (ENGINE=sim) or a real
model served by Ollama (ENGINE=ollama). Admission, shedding, chaos, streaming
and metrics are identical for both."""

from __future__ import annotations

import asyncio
import json
import os
import random
import time
from contextlib import asynccontextmanager
from typing import AsyncIterator, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse
from opentelemetry import context as otel_context
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app
from pydantic import BaseModel, Field

from aicommon.telemetry import setup_tracing
from aicommon.text import count_tokens, words
from inference.engine import (
    EngineConfig,
    InferenceEngine,
    QueueFullError,
    RequestTooLargeError,
    Sequence,
)
from inference.ollama_engine import BackendError, OllamaEngine
from inference.priority import normalise_tier


def _env(name: str, default, cast=str):
    return cast(os.environ.get(name, default))


CONFIG = EngineConfig(
    model=_env("MODEL_NAME", "small"),
    mode=_env("BATCH_MODE", "continuous"),
    max_batch_size=_env("MAX_BATCH_SIZE", 16, int),
    kv_cache_tokens=_env("KV_CACHE_TOKENS", 16384, int),
    prefill_ms_per_token=_env("PREFILL_MS_PER_TOKEN", 0.05, float),
    decode_base_ms=_env("DECODE_BASE_MS", 12.0, float),
    decode_ms_per_seq=_env("DECODE_MS_PER_SEQ", 0.8, float),
    max_queue=_env("MAX_QUEUE", 512, int),
)
FAILURE_RATE = {"value": _env("FAILURE_RATE", 0.0, float)}
MODEL = CONFIG.model
ENGINE = _env("ENGINE", "sim")
OLLAMA_URL = _env("OLLAMA_URL", "http://localhost:11434")
OLLAMA_MODEL = _env("OLLAMA_MODEL", "qwen2.5:0.5b")
MAX_CONCURRENCY = _env("MAX_CONCURRENCY", 4, int)

TRACER = setup_tracing(f"llm-{MODEL}")
HTTPXClientInstrumentor().instrument()  # spans for the calls into Ollama

LATENCY_BUCKETS = (0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 8, 16, 32)
TTFT = Histogram("llm_ttft_seconds", "Time to first token", ["model"], buckets=LATENCY_BUCKETS)
TPOT = Histogram(
    "llm_tpot_seconds", "Time per output token", ["model"],
    buckets=(0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.2, 0.5),
)
E2E = Histogram("llm_request_seconds", "End-to-end generation time", ["model"], buckets=LATENCY_BUCKETS)
TOKENS = Counter("llm_tokens_generated_total", "Output tokens generated", ["model"])
REQUESTS = Counter("llm_requests_total", "Generation requests", ["model", "outcome"])
QUEUE_DEPTH = Gauge("llm_queue_depth", "Sequences waiting for admission", ["model"])
BATCH_SIZE = Gauge("llm_batch_size", "Sequences in the running batch", ["model"])
KV_UTIL = Gauge("llm_kv_cache_utilization", "Fraction of KV cache reserved", ["model"])


_last_tokens = {"value": 0}


def _update_gauges(engine: InferenceEngine) -> None:
    # Count tokens as they are decoded, not when a request finishes, so
    # tokens/s is accurate even for long generations still in flight.
    current = engine.tokens_generated
    delta = current - _last_tokens["value"] if current >= _last_tokens["value"] else current  # stats reset
    if delta:
        TOKENS.labels(MODEL).inc(delta)
    _last_tokens["value"] = current
    QUEUE_DEPTH.labels(MODEL).set(engine.queue_depth)
    BATCH_SIZE.labels(MODEL).set(engine.running)
    KV_UTIL.labels(MODEL).set(engine.kv_utilization)


engine: Optional[InferenceEngine] = None
ollama: Optional[OllamaEngine] = None


def _publish_ollama() -> None:
    QUEUE_DEPTH.labels(MODEL).set(ollama.waiting)
    BATCH_SIZE.labels(MODEL).set(ollama.running)
    KV_UTIL.labels(MODEL).set(ollama.running / ollama.max_concurrency)


@asynccontextmanager
async def lifespan(_: FastAPI):
    global engine, ollama
    task = None
    if ENGINE == "ollama":
        ollama = OllamaEngine(OLLAMA_URL, OLLAMA_MODEL, MAX_CONCURRENCY, CONFIG.max_queue)
        task = asyncio.create_task(ollama.warm_up())
    else:
        engine = InferenceEngine(CONFIG, on_step=_update_gauges)
        task = asyncio.create_task(engine.run_forever())
    yield
    task.cancel()
    if ollama:
        await ollama.close()


app = FastAPI(title=f"LLM server ({MODEL}, {ENGINE})", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())
FastAPIInstrumentor.instrument_app(app, excluded_urls="healthz,metrics,admin", exclude_spans=["receive", "send"])


class GenerateRequest(BaseModel):
    prompt: str = Field(min_length=1, max_length=100_000)
    max_tokens: int = Field(64, ge=1, le=2048)
    stream: bool = False


class AdminConfig(BaseModel):
    mode: Optional[str] = Field(None, pattern="^(static|continuous)$")
    failure_rate: Optional[float] = Field(None, ge=0, le=1)
    max_batch_size: Optional[int] = Field(None, ge=1, le=512)


def _timings(seq: Sequence) -> dict:
    ms = lambda v: round(v * 1000, 2) if v is not None else None  # noqa: E731
    return {
        "queue_ms": ms(seq.admitted_at - seq.arrival if seq.admitted_at else None),
        "ttft_ms": ms(seq.ttft),
        "tpot_ms": ms(seq.tpot),
        "total_ms": ms(seq.finished_at - seq.arrival if seq.finished_at else None),
    }


async def _sim_generate(seq: Sequence, prompt: str, prompt_tokens: int) -> AsyncIterator[dict]:
    """Placeholder text: words from the prompt, emitted at the simulated GPU's pace."""
    vocab = words(prompt) or ["ok"]
    try:
        while (idx := await seq.stream.get()) is not None:
            word = vocab[idx % len(vocab)]
            yield {"token": word if idx == 0 else f" {word}"}
        yield {"done": True, "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": seq.generated},
               "timings": _timings(seq)}
    finally:
        engine.cancel(seq)  # no-op if finished; frees KV if the client went away


def _trace_phases(done: dict, parent, tier: str) -> None:
    """Record where the time went as child spans of this request.

    The engines report phase durations; they are converted to absolute span
    times here, so both engines produce identical traces.
    """
    t = done["timings"]
    end = time.time_ns()
    start = end - int((t.get("total_ms") or 0) * 1e6)
    admitted = start + int((t.get("queue_ms") or 0) * 1e6)
    attrs = {"llm.model": MODEL, "llm.engine": ENGINE, "llm.tier": tier,
             "llm.prompt_tokens": done["usage"].get("prompt_tokens", 0),
             "llm.completion_tokens": done["usage"].get("completion_tokens", 0)}

    def span(name, a, b, extra=None):
        sp = TRACER.start_span(name, context=parent, start_time=a, attributes={**attrs, **(extra or {})})
        sp.end(end_time=max(a, b))

    span("queue wait", start, admitted, {"llm.queue_ms": t.get("queue_ms") or 0})
    if t.get("ttft_ms") is not None:
        first = start + int(t["ttft_ms"] * 1e6)
        span("prefill → first token", admitted, first, {"llm.ttft_ms": t["ttft_ms"]})
        span("decode", first, end, {"llm.tpot_ms": t.get("tpot_ms") or 0})


def _observe(done: dict) -> None:
    t = done["timings"]
    if t.get("ttft_ms") is not None:
        TTFT.labels(MODEL).observe(t["ttft_ms"] / 1000)
    if t.get("tpot_ms") is not None:
        TPOT.labels(MODEL).observe(t["tpot_ms"] / 1000)
    if t.get("total_ms") is not None:
        E2E.labels(MODEL).observe(t["total_ms"] / 1000)
    REQUESTS.labels(MODEL, "ok").inc()


class ClientGone(Exception):
    """The caller hung up (e.g. the gateway's deadline fired)."""


async def _unless_disconnected(request: Request, coro):
    """Run ``coro`` but cancel it as soon as the client disconnects.

    Without this, a request whose caller already gave up keeps its GPU slot
    (or its place in the queue) and generates an answer nobody will read:
    under overload these zombie requests starve the live ones.
    """
    task = asyncio.ensure_future(coro)
    try:
        while True:
            done, _ = await asyncio.wait({task}, timeout=0.25)
            if done:
                return task.result()
            if await request.is_disconnected():
                task.cancel()
                REQUESTS.labels(MODEL, "client_gone").inc()
                raise ClientGone()
    finally:
        if not task.done():
            task.cancel()


def _shed(e: Exception, tier: str) -> HTTPException:
    REQUESTS.labels(MODEL, f"shed_{tier}").inc()
    return HTTPException(503, f"overloaded: {e}", headers={"Retry-After": "1", "X-Load-Shed": tier})


@app.post("/v1/generate")
async def generate(req: GenerateRequest, request: Request):
    if random.random() < FAILURE_RATE["value"]:
        REQUESTS.labels(MODEL, "injected_failure").inc()
        raise HTTPException(503, "injected failure (chaos testing)")

    # The gateway is authoritative for the tier; clients cannot set it.
    tier = normalise_tier(request.headers.get("x-priority"))
    parent = otel_context.get_current()
    if ENGINE == "ollama":
        try:
            ollama.check_admission(tier)
        except QueueFullError as e:
            raise _shed(e, tier)
        agen = ollama.generate(req.prompt, req.max_tokens, tier)
    else:
        prompt_tokens = count_tokens(req.prompt)
        try:
            seq = engine.submit(prompt_tokens, req.max_tokens, tier)
        except QueueFullError as e:
            raise _shed(e, tier)
        except RequestTooLargeError as e:
            REQUESTS.labels(MODEL, "too_large").inc()
            raise HTTPException(413, str(e))
        agen = _sim_generate(seq, req.prompt, prompt_tokens)

    # Wait for the first event before choosing a status code: a backend that
    # fails before producing anything gets a real 503 (so the gateway's breaker
    # and fallback work) instead of a 200 with a broken stream.
    try:
        first = await _unless_disconnected(request, agen.__anext__())
    except BackendError as e:
        REQUESTS.labels(MODEL, "backend_error").inc()
        raise HTTPException(503, str(e))
    except ClientGone:
        await agen.aclose()
        raise HTTPException(499, "client closed request")

    async def events() -> AsyncIterator[dict]:
        try:
            event = first
            while True:
                if "token" in event and ENGINE == "ollama":
                    TOKENS.labels(MODEL).inc()
                    _publish_ollama()
                if event.get("done"):
                    _observe(event)
                    _trace_phases(event, parent, tier)
                    if ENGINE == "ollama":
                        _publish_ollama()
                yield event
                try:
                    event = await agen.__anext__()
                except StopAsyncIteration:
                    return
        finally:
            await agen.aclose()

    if req.stream:
        async def sse():
            try:
                async for ev in events():
                    if ev.get("done"):
                        ev = {**ev, "model": MODEL}
                    yield f"data: {json.dumps(ev)}\n\n"
                yield "data: [DONE]\n\n"
            except BackendError as e:
                REQUESTS.labels(MODEL, "backend_error").inc()
                yield f"data: {json.dumps({'error': str(e)})}\n\n"

        return StreamingResponse(sse(), media_type="text/event-stream")

    pieces: list[str] = []
    done: dict = {}

    async def collect() -> None:
        async for ev in events():
            if "token" in ev:
                pieces.append(ev["token"])
            elif ev.get("done"):
                done.update(ev)

    try:
        await _unless_disconnected(request, collect())
    except BackendError as e:
        REQUESTS.labels(MODEL, "backend_error").inc()
        raise HTTPException(503, str(e))
    except ClientGone:
        raise HTTPException(499, "client closed request")
    return {"model": MODEL, "text": "".join(pieces).strip(), "usage": done["usage"], "timings": done["timings"]}


@app.get("/healthz")
async def healthz():
    # Liveness only: a down backend surfaces as 503s on /v1/generate, which is
    # what the gateway's circuit breaker is for.
    out = {"status": "ok", "model": MODEL, "engine": ENGINE}
    if ollama:
        out["backend_ok"] = await ollama.health()
    return out


@app.get("/admin/stats")
async def stats():
    common = {"model": MODEL, "engine": ENGINE, "failure_rate": FAILURE_RATE["value"]}
    if ollama:
        return {
            **common,
            "backend_model": ollama.backend_model,
            "mode": "ollama",
            "waiting_by_tier": dict(ollama.waiting_tiers),
            "max_batch_size": ollama.max_concurrency,
            "queue_depth": ollama.waiting,
            "running": ollama.running,
            "kv_utilization": round(ollama.running / ollama.max_concurrency, 4),
            "tokens_generated": ollama.tokens_generated,
            "completed": ollama.completed,
            "avg_batch_size": round(ollama.avg_batch_size, 2),
        }
    return {
        **common,
        "mode": engine.config.mode,
        "waiting_by_tier": engine.waiting_by_tier(),
        "max_batch_size": engine.config.max_batch_size,
        "queue_depth": engine.queue_depth,
        "running": engine.running,
        "kv_utilization": round(engine.kv_utilization, 4),
        "tokens_generated": engine.tokens_generated,
        "completed": engine.completed,
        "avg_batch_size": round(engine.avg_batch_size, 2),
    }


@app.post("/admin/config")
async def configure(cfg: AdminConfig):
    if cfg.failure_rate is not None:
        FAILURE_RATE["value"] = cfg.failure_rate
    if engine:
        if cfg.mode is not None:
            engine.config.mode = cfg.mode
        if cfg.max_batch_size is not None:
            engine.config.max_batch_size = cfg.max_batch_size
        engine.reset_stats()
    else:
        ollama.reset_stats()
    return await stats()
