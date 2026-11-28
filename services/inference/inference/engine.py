"""Simulated LLM inference engine with static or continuous batching.

The cost model mirrors how transformer serving behaves on a GPU:

* Prefill processes the whole prompt in one pass; cost grows with prompt tokens.
  Newly admitted sequences are prefilled before the next decode step, which
  stalls decoding for everyone in the batch (no chunked prefill).
* Decode produces exactly one token per running sequence per step. A step is
  memory-bandwidth bound, so its time is a large fixed cost (reading the
  weights) plus a small per-sequence cost. Bigger batches therefore give much
  higher tokens/sec at a modest per-token latency cost.
* Every sequence reserves KV-cache memory for prompt + max_new_tokens. The
  scheduler only admits a sequence when its worst-case KV footprint fits, so
  memory, not just batch size, limits concurrency.

Scheduling modes:

* ``static``: a batch is formed only when the GPU is idle and runs until every
  sequence in it finishes. Short requests wait for the longest one
  (head-of-line blocking), and new arrivals wait for the whole batch.
* ``continuous`` (iteration-level scheduling, as in Orca/vLLM): after every
  decode step, finished sequences leave and waiting ones join immediately.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Optional

from inference.priority import DEFAULT_FREE_SHARE, admission_error


class QueueFullError(Exception):
    """The waiting queue is at capacity; the caller should shed load (HTTP 503)."""


class RequestTooLargeError(Exception):
    """prompt + max_new_tokens can never fit in the KV cache (HTTP 413)."""


@dataclass
class EngineConfig:
    model: str = "small"
    mode: str = "continuous"
    max_batch_size: int = 16
    kv_cache_tokens: int = 16384
    prefill_ms_per_token: float = 0.05
    decode_base_ms: float = 12.0
    decode_ms_per_seq: float = 0.8
    max_queue: int = 512
    free_queue_share: float = DEFAULT_FREE_SHARE


@dataclass
class Sequence:
    seq_id: int
    prompt_tokens: int
    max_new_tokens: int
    arrival: float
    tier: str = "free"
    generated: int = 0
    admitted_at: Optional[float] = None
    first_token_at: Optional[float] = None
    finished_at: Optional[float] = None
    cancelled: bool = False
    # Receives token indices, then None when generation ends.
    stream: asyncio.Queue = field(default_factory=asyncio.Queue)

    @property
    def kv_reservation(self) -> int:
        return self.prompt_tokens + self.max_new_tokens

    @property
    def ttft(self) -> Optional[float]:
        if self.first_token_at is None:
            return None
        return self.first_token_at - self.arrival

    @property
    def tpot(self) -> Optional[float]:
        """Mean time per output token after the first."""
        if self.finished_at is None or self.first_token_at is None or self.generated < 2:
            return None
        return (self.finished_at - self.first_token_at) / (self.generated - 1)


class InferenceEngine:
    def __init__(
        self,
        config: EngineConfig,
        clock: Callable[[], float] = time.perf_counter,
        on_step: Optional[Callable[["InferenceEngine"], None]] = None,
    ) -> None:
        self.config = config
        self._clock = clock
        self._on_step = on_step
        self._waiting: deque[Sequence] = deque()
        self._running: list[Sequence] = []
        self._kv_used = 0
        self._next_id = 0
        self._wakeup = asyncio.Event()
        self.reset_stats()

    # ----------------------------------------------------------------- stats
    def reset_stats(self) -> None:
        self.tokens_generated = 0
        self.completed = 0
        self.steps = 0
        self.batch_size_sum = 0

    @property
    def queue_depth(self) -> int:
        return len(self._waiting)

    @property
    def running(self) -> int:
        return len(self._running)

    @property
    def kv_utilization(self) -> float:
        return self._kv_used / self.config.kv_cache_tokens

    @property
    def avg_batch_size(self) -> float:
        return self.batch_size_sum / self.steps if self.steps else 0.0

    # ------------------------------------------------------------- admission
    def waiting_by_tier(self) -> dict[str, int]:
        paid = sum(1 for s in self._waiting if s.tier == "paid")
        return {"paid": paid, "free": len(self._waiting) - paid}

    def submit(self, prompt_tokens: int, max_new_tokens: int, tier: str = "free") -> Sequence:
        if prompt_tokens + max_new_tokens > self.config.kv_cache_tokens:
            raise RequestTooLargeError(
                f"request needs {prompt_tokens + max_new_tokens} KV tokens, "
                f"capacity is {self.config.kv_cache_tokens}"
            )
        reason = admission_error(tier, len(self._waiting), self.config.max_queue, self.config.free_queue_share)
        if reason:
            raise QueueFullError(reason)
        self._next_id += 1
        seq = Sequence(self._next_id, prompt_tokens, max_new_tokens, self._clock(), tier)
        if tier == "paid":
            # Paid requests queue ahead of every free one (FIFO among paid).
            pos = next((i for i, s in enumerate(self._waiting) if s.tier != "paid"), len(self._waiting))
            self._waiting.insert(pos, seq)
        else:
            self._waiting.append(seq)
        self._wakeup.set()
        return seq

    def cancel(self, seq: Sequence) -> None:
        """Stop generating for a client that went away, freeing its KV reservation."""
        if seq.finished_at is not None:
            return
        try:
            self._waiting.remove(seq)
        except ValueError:
            seq.cancelled = True  # running: released on the next step

    def _admit(self) -> list[Sequence]:
        cfg = self.config
        if cfg.mode == "static" and self._running:
            return []
        admitted: list[Sequence] = []
        while self._waiting and len(self._running) < cfg.max_batch_size:
            seq = self._waiting[0]
            if self._kv_used + seq.kv_reservation > cfg.kv_cache_tokens:
                break  # FIFO: don't let small requests starve a big one
            self._waiting.popleft()
            self._kv_used += seq.kv_reservation
            seq.admitted_at = self._clock()
            self._running.append(seq)
            admitted.append(seq)
        return admitted

    def _release(self, seq: Sequence) -> None:
        self._kv_used -= seq.kv_reservation

    # ------------------------------------------------------------- execution
    async def step(self) -> bool:
        """Run one scheduler iteration. Returns False when there was nothing to do."""
        cfg = self.config
        admitted = self._admit()
        if admitted:
            prefill_ms = sum(s.prompt_tokens for s in admitted) * cfg.prefill_ms_per_token
            await asyncio.sleep(prefill_ms / 1000)

        active = []
        for seq in self._running:
            if seq.cancelled:
                self._release(seq)
                seq.finished_at = self._clock()
                seq.stream.put_nowait(None)
            else:
                active.append(seq)
        self._running = active
        if not self._running:
            return bool(admitted)

        step_ms = cfg.decode_base_ms + cfg.decode_ms_per_seq * len(self._running)
        await asyncio.sleep(step_ms / 1000)

        now = self._clock()
        self.steps += 1
        self.batch_size_sum += len(self._running)
        still_running = []
        for seq in self._running:
            if seq.cancelled:
                self._release(seq)
                seq.finished_at = now
                seq.stream.put_nowait(None)
                continue
            seq.generated += 1
            self.tokens_generated += 1
            if seq.first_token_at is None:
                seq.first_token_at = now
            seq.stream.put_nowait(seq.generated - 1)
            if seq.generated >= seq.max_new_tokens:
                seq.finished_at = now
                seq.stream.put_nowait(None)
                self._release(seq)
                self.completed += 1
            else:
                still_running.append(seq)
        self._running = still_running
        if self._on_step:
            self._on_step(self)
        return True

    async def run_forever(self) -> None:
        while True:
            busy = await self.step()
            if not busy:
                self._wakeup.clear()
                if not self._waiting:
                    if self._on_step:
                        self._on_step(self)
                    await self._wakeup.wait()
