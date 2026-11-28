"""Document ingestion worker: Redis Streams consumer group -> chunk -> embed -> pgvector.

Delivery guarantees
-------------------
* At-least-once: a message is XACKed only after the database commit. If a
  worker crashes mid-job the message stays in the group's pending list and
  another worker reclaims it with XAUTOCLAIM after ``CLAIM_IDLE_MS``.
* Idempotent: ``documents.job_id`` is UNIQUE, so a redelivered job that was
  already committed is detected and simply acknowledged.
* Poison messages: after ``MAX_DELIVERIES`` attempts the message is moved to a
  dead-letter stream instead of being retried forever.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
import time

import asyncpg
from opentelemetry.instrumentation.asyncpg import AsyncPGInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from aicommon.chunking import chunk_text
from aicommon.embedder import Embedder
from aicommon.embeddings import to_pgvector
from aicommon.telemetry import extract, setup_tracing

log = logging.getLogger("worker")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://ai:ai@localhost:5432/ai")
STREAM = "ingest"
DLQ_STREAM = "ingest:dlq"
GROUP = "ingest-workers"
CONSUMER = socket.gethostname()
MAX_DELIVERIES = int(os.environ.get("MAX_DELIVERIES", "3"))
CLAIM_IDLE_MS = int(os.environ.get("CLAIM_IDLE_MS", "30000"))
CHUNK_WORDS = int(os.environ.get("CHUNK_WORDS", "120"))
CHUNK_OVERLAP = int(os.environ.get("CHUNK_OVERLAP", "20"))
EMBED_BATCH = 32
EMBEDDER = Embedder.from_env()
TRACER = setup_tracing("worker")
AsyncPGInstrumentor().instrument()
HTTPXClientInstrumentor().instrument()


async def ensure_group(redis: Redis) -> None:
    try:
        await redis.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise


async def delivery_count(redis: Redis, msg_id: str) -> int:
    pending = await redis.xpending_range(STREAM, GROUP, min=msg_id, max=msg_id, count=1)
    return int(pending[0]["times_delivered"]) if pending else 1


async def process(pool: asyncpg.Pool, job_id: str, title: str, text: str) -> tuple[int, int]:
    chunks = chunk_text(text, CHUNK_WORDS, CHUNK_OVERLAP)
    # Embed (slow, network) before opening the transaction so a slow model never
    # holds database locks. The title gives each chunk its document's context.
    vectors: list[list[float]] = []
    for start in range(0, len(chunks), EMBED_BATCH):
        batch = chunks[start : start + EMBED_BATCH]
        vectors += await EMBEDDER.embed([f"{title}. {c}" for c in batch], "document")
    rows = [(i, c, to_pgvector(v)) for i, (c, v) in enumerate(zip(chunks, vectors))]
    async with pool.acquire() as conn, conn.transaction():
        doc_id = await conn.fetchval(
            "INSERT INTO documents (job_id, title) VALUES ($1, $2) "
            "ON CONFLICT (job_id) DO NOTHING RETURNING id",
            job_id, title,
        )
        if doc_id is None:  # redelivery of an already-committed job
            doc_id = await conn.fetchval("SELECT id FROM documents WHERE job_id = $1", job_id)
            count = await conn.fetchval("SELECT count(*) FROM chunks WHERE document_id = $1", doc_id)
            return doc_id, count
        await conn.executemany(
            "INSERT INTO chunks (document_id, chunk_index, content, embedding_model, embedding) "
            "VALUES ($1, $2, $3, $4, $5::vector)",
            [(doc_id, i, c, EMBEDDER.name, v) for i, c, v in rows],
        )
    return doc_id, len(rows)


async def handle(redis: Redis, pool: asyncpg.Pool, msg_id: str, fields: dict) -> None:
    job_id = fields.get("job_id", "unknown")
    job_key = f"job:{job_id}"
    attempts = await delivery_count(redis, msg_id)
    if attempts > MAX_DELIVERIES:
        log.error("job %s exceeded %d deliveries, dead-lettering", job_id, MAX_DELIVERIES)
        await redis.xadd(DLQ_STREAM, {**fields, "original_id": msg_id, "attempts": attempts})
        await redis.hset(job_key, mapping={"status": "failed", "error": "max deliveries exceeded"})
        await redis.xack(STREAM, GROUP, msg_id)
        return

    await redis.hset(job_key, mapping={"status": "processing", "worker": CONSUMER, "attempts": attempts})
    started = time.perf_counter()
    # Continue the trace of the HTTP request that enqueued this job.
    parent = extract({k: v for k, v in fields.items() if k in ("traceparent", "tracestate")})
    try:
        with TRACER.start_as_current_span("ingest job", context=parent, attributes={
            "job.id": job_id, "job.attempt": attempts, "messaging.system": "redis-streams",
        }):
            doc_id, n_chunks = await process(pool, job_id, fields["title"], fields["text"])
    except Exception as e:  # noqa: BLE001 - leave pending for retry
        log.exception("job %s failed (attempt %d)", job_id, attempts)
        await redis.hset(job_key, mapping={"status": "retrying", "error": repr(e)})
        return
    await redis.hset(job_key, mapping={
        "status": "done", "document_id": doc_id, "chunks": n_chunks,
        "processing_ms": round((time.perf_counter() - started) * 1000, 2),
    })
    await redis.xack(STREAM, GROUP, msg_id)
    log.info("job %s done: document %s, %d chunks", job_id, doc_id, n_chunks)


async def run() -> None:
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    pool = None
    for attempt in range(30):
        try:
            pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=4)
            break
        except (OSError, asyncpg.PostgresError) as e:
            log.warning("database not ready (%s), retry %d", e, attempt + 1)
            await asyncio.sleep(1)
    if pool is None:
        raise RuntimeError("could not connect to database")
    await ensure_group(redis)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    log.info("worker %s consuming %s as group %s (embeddings: %s)", CONSUMER, STREAM, GROUP, EMBEDDER.name)
    last_claim = 0.0
    while not stop.is_set():
        # Reclaim messages whose consumer died before acknowledging them.
        if time.monotonic() - last_claim > CLAIM_IDLE_MS / 2000:
            last_claim = time.monotonic()
            claimed = await redis.xautoclaim(STREAM, GROUP, CONSUMER, min_idle_time=CLAIM_IDLE_MS, count=10)
            for msg_id, fields in (claimed[1] if claimed else []):
                if fields:
                    await handle(redis, pool, msg_id, fields)

        batches = await redis.xreadgroup(GROUP, CONSUMER, {STREAM: ">"}, count=10, block=2000)
        for _stream, messages in batches or []:
            for msg_id, fields in messages:
                await handle(redis, pool, msg_id, fields)

    log.info("worker %s shutting down", CONSUMER)
    await pool.close()
    await redis.aclose()


if __name__ == "__main__":
    asyncio.run(run())
