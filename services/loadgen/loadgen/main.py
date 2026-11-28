"""Server-side traffic generator driven from the control-room UI.

Browsers cap concurrent HTTP/1.1 connections per host (~6), so realistic load
has to come from a service. This one fires an open-loop request stream (fixed
arrival rate, independent of response time, like real users) at nginx.
"""

from __future__ import annotations

import asyncio
import random
import time
from collections import deque
from contextlib import asynccontextmanager
from typing import Optional

import httpx
from fastapi import FastAPI
from pydantic import BaseModel, Field

TARGET = "http://nginx:80"
MAX_IN_FLIGHT = 200  # beyond this the generator itself becomes the bottleneck

HOT_TOPICS = [
    "load balancer", "consistent hashing", "database sharding", "read replica", "cache eviction",
    "token bucket", "circuit breaker", "message queue", "vector database", "kv cache",
    "continuous batching", "semantic cache", "api gateway", "rate limiting", "backpressure",
]
TEMPLATES = ["What is {t}?", "Explain {t}", "Describe {t} briefly", "what is {t}", "{t} meaning"]
COMPLEX = [
    "Design a URL shortener that handles {n}M writes per day",
    "Compare Kafka and RabbitMQ for an event-driven architecture with {n} services",
    "Design the architecture for a chat app with {n}M daily users",
    "Explain why consistent hashing reduces key movement when adding {n} nodes, step by step",
    "Design a rate limiter for an API serving {n}K requests per second",
]
RAG_QUESTIONS = [
    "How does continuous batching improve GPU throughput?",
    "What is a cache stampede and how is it prevented?",
    "How do consumer groups work in a message queue?",
    "Why use least connections instead of round robin?",
    "What happens when a circuit breaker is half-open?",
    "How does consistent hashing reduce key movement?",
]


class Mix(BaseModel):
    simple: float = Field(55, ge=0)
    complex: float = Field(20, ge=0)
    unique: float = Field(10, ge=0)
    rag: float = Field(15, ge=0)


class StartRequest(BaseModel):
    rps: float = Field(20, gt=0, le=200)
    mix: Mix = Mix()
    single_key: bool = False
    paid_share: float = Field(0.2, ge=0, le=1)  # fraction of users on the paid tier


class Generator:
    def __init__(self) -> None:
        self.config: Optional[StartRequest] = None
        self.task: Optional[asyncio.Task] = None
        self.client: Optional[httpx.AsyncClient] = None
        self.events: deque = deque(maxlen=80)
        self.reset()

    def reset(self) -> None:
        self.sent = 0
        self.completed = 0
        self.in_flight = 0
        self.by_status: dict[str, int] = {}
        self.by_tier: dict[str, dict[str, int]] = {}
        self.skipped = 0
        self.started_at: Optional[float] = None
        self._recent: deque = deque()  # completion timestamps for achieved-rps

    @property
    def running(self) -> bool:
        return self.task is not None and not self.task.done()

    def _pick(self, rng: random.Random) -> tuple[str, str, dict]:
        mix = self.config.mix
        kinds = ["simple", "complex", "unique", "rag"]
        weights = [mix.simple, mix.complex, mix.unique, mix.rag]
        if sum(weights) == 0:
            weights = [1, 0, 0, 0]
        kind = rng.choices(kinds, weights)[0]
        if kind == "simple":
            weights_z = [1 / (i + 1) for i in range(len(HOT_TOPICS))]  # Zipf: some questions are viral
            topic = rng.choices(HOT_TOPICS, weights_z)[0]
            return kind, "/v1/chat", {"prompt": rng.choice(TEMPLATES).format(t=topic), "max_tokens": 48}
        if kind == "complex":
            # Half are common design questions (cacheable), half are one-off
            # reasoning tasks that always reach the large model.
            if rng.random() < 0.5:
                prompt = rng.choice(COMPLEX).format(n=rng.choice([1, 5, 10, 50, 100]))
            else:
                prompt = f"Debug production incident {rng.getrandbits(40):x} and design a remediation plan"
            return kind, "/v1/chat", {"prompt": prompt, "max_tokens": 96}
        if kind == "unique":
            prompt = f"Summarise incident report {rng.getrandbits(40):x} for the on-call engineer"
            return kind, "/v1/chat", {"prompt": prompt, "max_tokens": 64}
        return kind, "/v1/rag", {"question": rng.choice(RAG_QUESTIONS), "top_k": 3, "max_tokens": 64}

    async def _one(self, kind: str, path: str, body: dict, key: str) -> None:
        self.in_flight += 1
        t0 = time.perf_counter()
        tier = "paid" if key.startswith("paid-") else "free"
        event = {"t": time.time(), "kind": kind, "path": path, "tier": tier}
        try:
            r = await self.client.post(TARGET + path, json=body, headers={"x-api-key": key})
            event["status"] = r.status_code
            event["served_by"] = r.headers.get("x-served-by")
            event["trace_id"] = r.headers.get("x-trace-id")
            if r.status_code == 200:
                data = r.json()
                event["model"] = data.get("model")
                event["cache"] = data.get("cache", "rag" if path == "/v1/rag" else None)
                event["degraded"] = data.get("degraded", False)
        except httpx.HTTPError as e:
            event["status"] = 0
            event["error"] = type(e).__name__
        finally:
            self.in_flight -= 1
        event["latency_ms"] = round((time.perf_counter() - t0) * 1000, 1)
        self.completed += 1
        code = str(event["status"])
        self.by_status[code] = self.by_status.get(code, 0) + 1
        tier_stats = self.by_tier.setdefault(tier, {"sent": 0, "ok": 0})
        tier_stats["sent"] += 1
        tier_stats["ok"] += event["status"] == 200
        self._recent.append(time.monotonic())
        self.events.appendleft(event)

    async def _run(self) -> None:
        rng = random.Random()
        interval = 1 / self.config.rps
        next_at = time.perf_counter()
        pending: set[asyncio.Task] = set()
        while True:
            now = time.perf_counter()
            if now < next_at:
                await asyncio.sleep(next_at - now)
            next_at += interval
            if self.in_flight >= MAX_IN_FLIGHT:
                self.skipped += 1
                continue
            kind, path, body = self._pick(rng)
            if self.config.single_key:
                key = "loadgen-single"
            else:
                prefix = "paid-" if rng.random() < self.config.paid_share else ""
                key = f"{prefix}loadgen-{rng.randrange(500)}"
            task = asyncio.create_task(self._one(kind, path, body, key))
            pending.add(task)
            task.add_done_callback(pending.discard)
            self.sent += 1

    def achieved_rps(self) -> float:
        cutoff = time.monotonic() - 5
        while self._recent and self._recent[0] < cutoff:
            self._recent.popleft()
        return round(len(self._recent) / 5, 1)


gen = Generator()


async def _cancel_run() -> None:
    if gen.running:
        gen.task.cancel()
        try:
            await gen.task
        except asyncio.CancelledError:
            pass


@asynccontextmanager
async def lifespan(_: FastAPI):
    gen.client = httpx.AsyncClient(
        timeout=httpx.Timeout(45, connect=3),
        limits=httpx.Limits(max_connections=MAX_IN_FLIGHT, max_keepalive_connections=200),
    )
    yield
    if gen.running:
        gen.task.cancel()
    await gen.client.aclose()


app = FastAPI(title="Load generator", lifespan=lifespan)


@app.post("/start")
async def start(req: StartRequest):
    await _cancel_run()
    gen.config = req
    gen.reset()
    gen.started_at = time.time()
    gen.task = asyncio.create_task(gen._run())
    return await status()


@app.post("/stop")
async def stop():
    await _cancel_run()
    return await status()


@app.get("/status")
async def status():
    return {
        "running": gen.running,
        "config": gen.config.model_dump() if gen.config else None,
        "started_at": gen.started_at,
        "sent": gen.sent,
        "completed": gen.completed,
        "in_flight": gen.in_flight,
        "skipped": gen.skipped,
        "by_status": gen.by_status,
        "by_tier": gen.by_tier,
        "achieved_rps": gen.achieved_rps(),
        "events": list(gen.events)[:40],
    }


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}
