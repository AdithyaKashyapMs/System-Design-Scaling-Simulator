"""Real inference backed by a local Ollama server.

The inference service keeps owning everything a production serving layer owns
(admission control, bounded queueing, load shedding, fault injection, TTFT /
TPOT metrics, streaming); Ollama only does the matrix maths. On Apple Silicon
Ollama runs on the GPU via Metal, which is why it runs on the host and the
containers reach it through host.docker.internal.

Concurrency: Ollama decodes up to OLLAMA_NUM_PARALLEL sequences per model at
once (it batches them internally). ``max_concurrency`` should match it; extra
requests wait in *our* queue, where they are visible and can be shed, instead
of piling up invisibly inside Ollama.
"""

from __future__ import annotations

import json
import time
from typing import AsyncIterator, Optional

import httpx

from inference.engine import QueueFullError
from inference.priority import DEFAULT_FREE_SHARE, PrioritySlots, admission_error

SYSTEM_PROMPT = (
    "You are a concise assistant for software and system design questions. "
    "Answer directly in at most three sentences. If context passages are given, "
    "answer only from them and cite them like [1]."
)


class BackendError(Exception):
    """Ollama failed or is unreachable (HTTP 503 upstream)."""


class OllamaEngine:
    def __init__(self, url: str, model: str, max_concurrency: int, max_queue: int,
                 temperature: float = 0.2, free_queue_share: float = DEFAULT_FREE_SHARE) -> None:
        self.url = url.rstrip("/")
        self.backend_model = model
        self.max_concurrency = max_concurrency
        self.max_queue = max_queue
        self.temperature = temperature
        self.free_queue_share = free_queue_share
        self._slots = PrioritySlots(max_concurrency)
        self.waiting_tiers = {"paid": 0, "free": 0}
        self._http: Optional[httpx.AsyncClient] = None
        self.waiting = 0
        self.running = 0
        self.reset_stats()

    def reset_stats(self) -> None:
        self.tokens_generated = 0
        self.completed = 0
        self._batch_size_sum = 0

    @property
    def avg_batch_size(self) -> float:
        return self._batch_size_sum / self.tokens_generated if self.tokens_generated else 0.0

    @property
    def http(self) -> httpx.AsyncClient:
        if self._http is None:
            self._http = httpx.AsyncClient(timeout=httpx.Timeout(120, connect=3))
        return self._http

    async def close(self) -> None:
        if self._http is not None:
            await self._http.aclose()

    async def warm_up(self) -> None:
        """Load the weights into memory now, not on the first user request."""
        try:
            await self.http.post(f"{self.url}/api/generate",
                                 json={"model": self.backend_model, "prompt": "", "keep_alive": "60m"})
        except httpx.HTTPError:
            pass  # reported on the first real request instead

    async def health(self) -> bool:
        try:
            r = await self.http.get(f"{self.url}/api/version", timeout=2)
            return r.status_code == 200
        except httpx.HTTPError:
            return False

    def check_admission(self, tier: str = "free") -> None:
        reason = admission_error(tier, self.waiting, self.max_queue, self.free_queue_share)
        if reason:
            raise QueueFullError(reason)

    async def generate(self, prompt: str, max_tokens: int, tier: str = "free") -> AsyncIterator[dict]:
        """Yields {"token": str} events, then one {"done": True, "usage", "timings"} event."""
        arrival = time.perf_counter()
        self.waiting += 1
        self.waiting_tiers[tier] += 1
        try:
            await self._slots.acquire(tier)
        finally:
            self.waiting -= 1
            self.waiting_tiers[tier] -= 1
        admitted = time.perf_counter()
        self.running += 1
        first_token_at = None
        final: dict = {}
        produced = 0
        try:
            body = {
                "model": self.backend_model,
                "prompt": prompt,
                "system": SYSTEM_PROMPT,
                "stream": True,
                "keep_alive": "60m",
                "options": {"num_predict": max_tokens, "temperature": self.temperature},
            }
            try:
                async with self.http.stream("POST", f"{self.url}/api/generate", json=body) as resp:
                    if resp.status_code != 200:
                        detail = (await resp.aread()).decode(errors="replace")[:200]
                        raise BackendError(f"ollama returned {resp.status_code}: {detail}")
                    async for line in resp.aiter_lines():
                        if not line:
                            continue
                        chunk = json.loads(line)
                        if chunk.get("error"):
                            raise BackendError(chunk["error"])
                        piece = chunk.get("response", "")
                        if piece:
                            if first_token_at is None:
                                first_token_at = time.perf_counter()
                            produced += 1
                            self.tokens_generated += 1
                            self._batch_size_sum += self.running
                            yield {"token": piece}
                        if chunk.get("done"):
                            final = chunk
            except httpx.HTTPError as e:
                raise BackendError(f"ollama unreachable: {e!r}") from e
        finally:
            self.running -= 1
            self._slots.release()

        finished = time.perf_counter()
        self.completed += 1
        completion = final.get("eval_count", produced)
        eval_s = final.get("eval_duration", 0) / 1e9
        ms = lambda v: round(v * 1000, 2) if v is not None else None  # noqa: E731
        yield {
            "done": True,
            "usage": {"prompt_tokens": final.get("prompt_eval_count", 0), "completion_tokens": completion},
            "timings": {
                "queue_ms": ms(admitted - arrival),
                "ttft_ms": ms(first_token_at - arrival if first_token_at else None),
                "tpot_ms": ms(eval_s / completion if completion and eval_s else None),
                "total_ms": ms(finished - arrival),
            },
        }
