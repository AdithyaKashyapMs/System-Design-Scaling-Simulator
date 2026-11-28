import asyncio
import random

import pytest

from inference.engine import EngineConfig, InferenceEngine, QueueFullError, RequestTooLargeError

FAST = dict(prefill_ms_per_token=0.0, decode_base_ms=2.0, decode_ms_per_seq=0.1)


async def _drain(seq):
    out = []
    while (tok := await seq.stream.get()) is not None:
        out.append(tok)
    return out


def _run_workload(mode: str, lengths: list[int], max_batch: int = 8):
    async def main():
        engine = InferenceEngine(EngineConfig(mode=mode, max_batch_size=max_batch, **FAST))
        runner = asyncio.create_task(engine.run_forever())
        seqs = [engine.submit(10, n) for n in lengths]
        loop = asyncio.get_running_loop()
        start = loop.time()
        outputs = await asyncio.gather(*(_drain(s) for s in seqs))
        elapsed = loop.time() - start
        runner.cancel()
        return engine, seqs, outputs, elapsed

    return asyncio.run(main())


def test_generates_exact_token_counts():
    engine, seqs, outputs, _ = _run_workload("continuous", [1, 5, 12])
    assert [len(o) for o in outputs] == [1, 5, 12]
    assert outputs[2] == list(range(12))
    assert engine.completed == 3
    assert engine.kv_utilization == 0


def test_continuous_batching_beats_static_on_mixed_lengths():
    rng = random.Random(7)
    lengths = [rng.choice([4, 4, 4, 60]) for _ in range(32)]
    s_engine, s_seqs, _, _ = _run_workload("static", lengths)
    c_engine, c_seqs, _, _ = _run_workload("continuous", lengths)
    # Static batching wastes slots waiting for the longest sequence...
    assert c_engine.steps < s_engine.steps
    assert c_engine.avg_batch_size > s_engine.avg_batch_size
    # ...so short requests finish much sooner under continuous batching.
    mean_ttft = lambda seqs: sum(s.ttft for s in seqs) / len(seqs)  # noqa: E731
    assert mean_ttft(c_seqs) < mean_ttft(s_seqs)


def test_kv_cache_budget_limits_concurrency():
    async def main():
        cfg = EngineConfig(max_batch_size=100, kv_cache_tokens=100, **FAST)
        engine = InferenceEngine(cfg)
        seqs = [engine.submit(20, 20) for _ in range(5)]  # 40 KV tokens each
        await engine.step()
        assert engine.running == 2  # 3rd would need 120 > 100
        assert engine.queue_depth == 3
        assert engine.kv_utilization == pytest.approx(0.8)
        for s in seqs:
            s.cancelled = True
        await engine.step()
        assert engine.kv_utilization <= 0.8

    asyncio.run(main())


def test_rejects_oversized_and_overflowing_requests():
    async def main():
        engine = InferenceEngine(EngineConfig(kv_cache_tokens=100, max_queue=2, free_queue_share=1.0, **FAST))
        with pytest.raises(RequestTooLargeError):
            engine.submit(90, 20)
        engine.submit(1, 1)
        engine.submit(1, 1)
        with pytest.raises(QueueFullError):
            engine.submit(1, 1)

    asyncio.run(main())


def test_cancel_frees_kv_reservation():
    async def main():
        engine = InferenceEngine(EngineConfig(**FAST))
        waiting = engine.submit(10, 1000)
        engine.cancel(waiting)
        assert engine.queue_depth == 0
        running = engine.submit(10, 1000)
        await engine.step()
        assert engine.kv_utilization > 0
        engine.cancel(running)
        await engine.step()
        assert engine.kv_utilization == 0
        assert await running.stream.get() == 0  # one token emitted before cancel

    asyncio.run(main())
