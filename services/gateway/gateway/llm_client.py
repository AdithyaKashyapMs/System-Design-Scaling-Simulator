"""Calls to inference backends, guarded by circuit breakers, with graceful degradation."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import AsyncIterator

import httpx

from gateway.circuit_breaker import CircuitBreaker


class BackendUnavailable(Exception):
    pass


class DeadlineExceeded(Exception):
    """The request ran out of its end-to-end time budget (HTTP 504). No fallback:
    retrying elsewhere would only make an already-late answer later."""


class BackendClientError(Exception):
    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status = status
        self.detail = detail


@dataclass
class Backend:
    name: str
    url: str
    breaker: CircuitBreaker


# If the preferred model is unavailable, which model may serve instead.
FALLBACK = {"large": "small", "small": None}


class LLMClient:
    def __init__(self, backends: dict[str, Backend], timeout_s: float, deadline_s: float = 30.0) -> None:
        self.backends = backends
        self.deadline_s = deadline_s
        self.http = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_s, connect=2.0),
            limits=httpx.Limits(max_connections=500, max_keepalive_connections=100),
        )

    async def close(self) -> None:
        await self.http.aclose()

    def _check_response(self, backend: Backend, resp: httpx.Response) -> None:
        if resp.status_code == 503 and resp.headers.get("x-load-shed"):
            # Deliberate backpressure: the backend is healthy, just full. Counting
            # it as a failure would trip the breaker and reject *everyone*
            # (including the paid tier the shedding was protecting).
            backend.breaker.record_success()
            raise BackendUnavailable(f"{backend.name} shed load ({resp.headers['x-load-shed']} tier)")
        if resp.status_code >= 500:
            backend.breaker.record_failure()
            raise BackendUnavailable(f"{backend.name} returned {resp.status_code}")
        if resp.status_code >= 400:
            # The request was bad, the backend is healthy.
            backend.breaker.record_success()
            raise BackendClientError(resp.status_code, resp.text)

    async def _generate_once(self, backend: Backend, prompt: str, max_tokens: int, tier: str) -> dict:
        if not backend.breaker.allow_request():
            raise BackendUnavailable(f"{backend.name} circuit open")
        try:
            resp = await asyncio.wait_for(
                self.http.post(f"{backend.url}/v1/generate", json={"prompt": prompt, "max_tokens": max_tokens},
                               headers={"x-priority": tier}),
                self.deadline_s,
            )
        except TimeoutError as e:
            backend.breaker.record_failure()  # slow is a symptom of overload
            raise DeadlineExceeded(f"{backend.name} exceeded {self.deadline_s:.0f}s deadline") from e
        except httpx.HTTPError as e:
            backend.breaker.record_failure()
            raise BackendUnavailable(f"{backend.name}: {e!r}") from e
        self._check_response(backend, resp)
        backend.breaker.record_success()
        return resp.json()

    async def generate(self, model: str, prompt: str, max_tokens: int, tier: str = "free") -> tuple[dict, str, bool]:
        """Returns (response, model_used, degraded)."""
        candidate: str | None = model
        last_error: Exception | None = None
        while candidate:
            try:
                result = await self._generate_once(self.backends[candidate], prompt, max_tokens, tier)
                return result, candidate, candidate != model
            except BackendUnavailable as e:
                last_error = e
                candidate = FALLBACK[candidate]
        raise BackendUnavailable(str(last_error))

    async def stream(self, model: str, prompt: str, max_tokens: int,
                     tier: str = "free") -> tuple[AsyncIterator[str], str, bool]:
        """Open an SSE stream. Fallback is only possible before the first byte."""
        candidate: str | None = model
        last_error: Exception | None = None
        while candidate:
            backend = self.backends[candidate]
            if not backend.breaker.allow_request():
                last_error = BackendUnavailable(f"{candidate} circuit open")
                candidate = FALLBACK[candidate]
                continue
            req = self.http.build_request(
                "POST", f"{backend.url}/v1/generate",
                json={"prompt": prompt, "max_tokens": max_tokens, "stream": True},
                headers={"x-priority": tier},
            )
            try:
                resp = await asyncio.wait_for(self.http.send(req, stream=True), self.deadline_s)
            except TimeoutError as e:
                backend.breaker.record_failure()
                raise DeadlineExceeded(f"{candidate} produced no first token within {self.deadline_s:.0f}s") from e
            except httpx.HTTPError as e:
                backend.breaker.record_failure()
                last_error = e
                candidate = FALLBACK[candidate]
                continue
            if resp.status_code >= 400:
                await resp.aread()
                await resp.aclose()
                try:
                    self._check_response(backend, resp)
                except BackendUnavailable as e:
                    last_error = e
                    candidate = FALLBACK[candidate]
                    continue
            return self._lines(backend, resp), candidate, candidate != model
        raise BackendUnavailable(str(last_error))

    @staticmethod
    async def _lines(backend: Backend, resp: httpx.Response) -> AsyncIterator[str]:
        ok = False
        try:
            async for line in resp.aiter_lines():
                if line:
                    yield line
            ok = True
        except httpx.HTTPError:
            pass
        finally:
            await resp.aclose()
            if ok:
                backend.breaker.record_success()
            else:
                backend.breaker.record_failure()
