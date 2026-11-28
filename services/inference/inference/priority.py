"""Priority-aware admission shared by both inference engines.

Two tiers: ``paid`` and ``free``. Under overload the system should degrade the
free tier first and keep its promises to paying customers. Two mechanisms:

1. **Ordering** - waiting paid requests are always admitted before waiting
   free ones (FIFO within a tier).
2. **Reserved queue capacity** - free requests may only occupy a small share
   of the waiting queue (``free_share``). Once that share is full, new free
   requests are shed immediately with 503 while paid requests can still queue.
   Shedding early is kinder than queueing: a free user gets a fast "try
   again" instead of a 30 s timeout, and the GPU is not wasted on them.

Starvation: free requests still run whenever no paid request is waiting, so
they are deprioritised, not starved, at any load the hardware can sustain.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
from typing import Optional

TIERS = ("paid", "free")
RANK = {"paid": 0, "free": 1}
DEFAULT_FREE_SHARE = 0.25


def normalise_tier(value: Optional[str]) -> str:
    return value if value in RANK else "free"


def admission_error(tier: str, waiting: int, max_queue: int, free_share: float) -> Optional[str]:
    """Reason to shed this request now, or None to admit it to the queue."""
    if waiting >= max_queue:
        return f"queue full ({waiting} waiting)"
    if tier == "free" and waiting >= max(1, int(max_queue * free_share)):
        return f"free-tier share of the queue is full ({waiting} waiting); paid capacity reserved"
    return None


class PrioritySlots:
    """An async semaphore that wakes the highest-priority waiter first."""

    def __init__(self, slots: int) -> None:
        self._available = slots
        self._heap: list[tuple[int, int, asyncio.Future]] = []
        self._order = itertools.count()

    @property
    def waiting(self) -> int:
        return sum(1 for _, _, f in self._heap if not f.done())

    async def acquire(self, tier: str) -> None:
        if self._available > 0 and not self.waiting:
            self._available -= 1
            return
        fut = asyncio.get_running_loop().create_future()
        heapq.heappush(self._heap, (RANK[tier], next(self._order), fut))
        try:
            await fut
        except asyncio.CancelledError:
            if fut.done() and not fut.cancelled():
                self.release()  # we were handed a slot just as we were cancelled
            raise

    def release(self) -> None:
        while self._heap:
            _, _, fut = heapq.heappop(self._heap)
            if not fut.done():
                fut.set_result(None)  # hand the slot straight to the best waiter
                return
        self._available += 1
