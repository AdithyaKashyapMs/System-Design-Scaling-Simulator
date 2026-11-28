"""Two-tier response cache.

L1 (exact): Redis key = hash of the normalised prompt + model + max_tokens.
    O(1), sub-millisecond, but misses any rephrasing.
L2 (semantic): nearest-neighbour search over prompt embeddings in pgvector
    (HNSW index). Catches paraphrases ("what is caching" vs "explain caching")
    at the cost of an ANN query and the risk of false positives, which the
    similarity threshold controls.

An L2 hit is written back into L1 so the next identical prompt is O(1).
"""

from __future__ import annotations

import hashlib
import json
import re
from typing import TYPE_CHECKING, Optional

from aicommon.embeddings import to_pgvector

if TYPE_CHECKING:
    import asyncpg
    from redis.asyncio import Redis

_WS = re.compile(r"\s+")
# Tokens that look like identifiers: anything 4+ chars containing a digit
# ("INC-4821", "a3f9c1", "2024", "100M") or a long hex string.
_IDENTIFIER = re.compile(r"\b(?=[\w-]*\d)[\w-]{4,}\b|\b[0-9a-f]{6,}\b", re.IGNORECASE)


def has_identifiers(prompt: str) -> bool:
    """True if the prompt names a specific thing (order, ticket, year, hash...).

    Embedding models largely ignore such tokens, so "summarise incident a3f9c1"
    and "summarise incident 7be204" embed as almost the same sentence. A semantic
    cache would return incident A's answer for incident B: a correctness bug, not
    just a stale answer. These prompts use the exact cache only.
    """
    return bool(_IDENTIFIER.search(prompt))


def normalize_prompt(prompt: str) -> str:
    return _WS.sub(" ", prompt.strip().lower()).rstrip(" ?.!")


def cache_key(prompt: str, model: str, max_tokens: int) -> str:
    digest = hashlib.sha256(f"{model}|{max_tokens}|{normalize_prompt(prompt)}".encode()).hexdigest()
    return f"cache:exact:{digest}"


class ExactCache:
    def __init__(self, redis: "Redis", ttl_s: int) -> None:
        self.redis = redis
        self.ttl_s = ttl_s

    async def get(self, key: str) -> Optional[dict]:
        raw = await self.redis.get(key)
        return json.loads(raw) if raw else None

    async def put(self, key: str, value: dict) -> None:
        await self.redis.set(key, json.dumps(value), ex=self.ttl_s)

    async def flush(self) -> int:
        deleted = 0
        async for key in self.redis.scan_iter(match="cache:exact:*", count=500):
            deleted += await self.redis.delete(key)
        return deleted


class SemanticCache:
    def __init__(self, pool: "asyncpg.Pool", threshold: float, ttl_s: int, embedding_model: str) -> None:
        self.pool = pool
        self.embedding_model = embedding_model
        self.threshold = threshold
        self.ttl_s = ttl_s

    async def lookup(self, embedding: list[float], model: str, max_tokens: int) -> Optional[tuple[dict, float]]:
        row = await self.pool.fetchrow(
            """
            SELECT response, 1 - (embedding <=> $1::vector) AS similarity
            FROM semantic_cache
            WHERE model = $2 AND max_tokens = $3 AND embedding_model = $5
              AND created_at > now() - make_interval(secs => $4)
            ORDER BY embedding <=> $1::vector
            LIMIT 1
            """,
            to_pgvector(embedding), model, max_tokens, float(self.ttl_s), self.embedding_model,
        )
        if row is None or row["similarity"] < self.threshold:
            return None
        return json.loads(row["response"]), float(row["similarity"])

    async def put(self, prompt: str, embedding: list[float], model: str, max_tokens: int, response: dict) -> None:
        await self.pool.execute(
            """
            INSERT INTO semantic_cache (model, max_tokens, prompt, response, embedding_model, embedding)
            VALUES ($1, $2, $3, $4::jsonb, $5, $6::vector)
            """,
            model, max_tokens, prompt, json.dumps(response), self.embedding_model, to_pgvector(embedding),
        )

    async def flush(self) -> None:
        await self.pool.execute("TRUNCATE semantic_cache")
