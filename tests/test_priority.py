"""Paid-before-free scheduling and reserved queue capacity."""

import asyncio

import pytest

from inference.engine import EngineConfig, InferenceEngine, QueueFullError
from inference.priority import PrioritySlots, admission_error

FAST = dict(prefill_ms_per_token=0.0, decode_base_ms=1.0, decode_ms_per_seq=0.0)


def test_admission_policy_reserves_queue_for_paid():
    assert admission_error("free", waiting=1, max_queue=8, free_share=0.25) is None
    assert "free-tier" in admission_error("free", waiting=2, max_queue=8, free_share=0.25)
    assert admission_error("paid", waiting=7, max_queue=8, free_share=0.25) is None
    assert "queue full" in admission_error("paid", waiting=8, max_queue=8, free_share=0.25)


def test_sim_engine_admits_paid_before_earlier_free():
    async def main():
        engine = InferenceEngine(EngineConfig(max_batch_size=1, max_queue=10, free_queue_share=1.0, **FAST))
        free1 = engine.submit(1, 1, "free")
        free2 = engine.submit(1, 1, "free")
        paid = engine.submit(1, 1, "paid")
        assert engine.waiting_by_tier() == {"paid": 1, "free": 2}
        order = []
        for _ in range(3):
            admitted = engine._admit()
            order += admitted
            await engine.step()
        assert order == [paid, free1, free2]

    asyncio.run(main())


def test_sim_engine_sheds_free_first_under_overload():
    async def main():
        engine = InferenceEngine(EngineConfig(max_queue=8, free_queue_share=0.25, **FAST))
        engine.submit(1, 1, "free")
        engine.submit(1, 1, "free")
        with pytest.raises(QueueFullError, match="free-tier"):
            engine.submit(1, 1, "free")
        for _ in range(6):
            engine.submit(1, 1, "paid")  # paid still gets in
        with pytest.raises(QueueFullError, match="queue full"):
            engine.submit(1, 1, "paid")

    asyncio.run(main())


def test_priority_slots_wake_paid_first_and_survive_cancellation():
    async def main():
        slots = PrioritySlots(1)
        await slots.acquire("free")                    # slot taken
        order = []

        async def waiter(name, tier):
            await slots.acquire(tier)
            order.append(name)
            slots.release()

        free = asyncio.create_task(waiter("free", "free"))
        await asyncio.sleep(0)
        cancelled = asyncio.create_task(waiter("cancelled", "paid"))
        paid = asyncio.create_task(waiter("paid", "paid"))
        await asyncio.sleep(0)
        assert slots.waiting == 3
        cancelled.cancel()                             # gives up while queued
        await asyncio.sleep(0)
        slots.release()
        await asyncio.gather(free, paid)
        assert order == ["paid", "free"]               # paid jumped ahead; no slot leaked
        await asyncio.wait_for(slots.acquire("free"), 0.1)

    asyncio.run(main())
