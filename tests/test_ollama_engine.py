"""OllamaEngine against a fake Ollama server (no model needed)."""

import asyncio
import json

import httpx
import pytest

from aicommon.embedder import Embedder
from inference.engine import QueueFullError
from inference.ollama_engine import BackendError, OllamaEngine


def ndjson(*chunks):
    return "\n".join(json.dumps(c) for c in chunks) + "\n"


def fake_ollama(chunks=None, status=200, delay=0.0):
    async def handler(request: httpx.Request) -> httpx.Response:
        if delay:
            await asyncio.sleep(delay)
        if request.url.path == "/api/embed":
            n = len(json.loads(request.content)["input"])
            return httpx.Response(200, json={"embeddings": [[3.0, 4.0] + [0.0] * 766] * n})
        body = ndjson(*(chunks or [
            {"response": "Hello", "done": False},
            {"response": " world", "done": False},
            {"response": "", "done": True, "prompt_eval_count": 7, "eval_count": 2, "eval_duration": 20_000_000},
        ]))
        return httpx.Response(status, text=body)

    return httpx.MockTransport(handler)


def make_engine(transport, max_concurrency=2, max_queue=4):
    eng = OllamaEngine("http://ollama", "qwen2.5:0.5b", max_concurrency, max_queue)
    eng._http = httpx.AsyncClient(transport=transport)
    return eng


async def collect(agen):
    return [ev async for ev in agen]


def test_streams_tokens_then_usage_and_timings():
    async def main():
        eng = make_engine(fake_ollama())
        events = await collect(eng.generate("hi", 16))
        assert [e["token"] for e in events if "token" in e] == ["Hello", " world"]
        done = events[-1]
        assert done["usage"] == {"prompt_tokens": 7, "completion_tokens": 2}
        assert done["timings"]["tpot_ms"] == 10.0
        assert done["timings"]["ttft_ms"] is not None
        assert eng.running == 0 and eng.completed == 1 and eng.tokens_generated == 2

    asyncio.run(main())


def test_backend_error_surfaces_and_frees_the_slot():
    async def main():
        eng = make_engine(fake_ollama(status=500))
        with pytest.raises(BackendError):
            await collect(eng.generate("hi", 16))
        assert eng.running == 0
        eng = make_engine(fake_ollama(chunks=[{"error": "model not found"}]))
        with pytest.raises(BackendError, match="model not found"):
            await collect(eng.generate("hi", 16))

    asyncio.run(main())


def test_concurrency_cap_queues_then_sheds():
    async def main():
        eng = make_engine(fake_ollama(delay=0.05), max_concurrency=1, max_queue=1)
        first = asyncio.create_task(collect(eng.generate("a", 4)))
        await asyncio.sleep(0.01)
        second = asyncio.create_task(collect(eng.generate("b", 4)))
        await asyncio.sleep(0.01)
        assert eng.running == 1 and eng.waiting == 1      # second waits in OUR queue
        with pytest.raises(QueueFullError):
            eng.check_admission()                          # third is shed
        await asyncio.gather(first, second)
        assert eng.waiting == 0 and eng.running == 0

    asyncio.run(main())


def test_embedder_normalises_and_tags_model():
    async def main():
        emb = Embedder("ollama", "http://ollama", "nomic-embed-text", dim=768)
        emb._http = httpx.AsyncClient(transport=fake_ollama())
        [v] = await emb.embed(["hello"], "query")
        assert v[:2] == [0.6, 0.8]
        assert emb.name == "ollama:nomic-embed-text"
        assert Embedder("hash").name == "hash-768"

    asyncio.run(main())
