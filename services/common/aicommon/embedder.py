"""Pluggable embedding backends.

* ``hash``   - deterministic feature hashing (no model, used in CI / simulator mode)
* ``ollama`` - a real neural embedding model served by Ollama (e.g. nomic-embed-text)

Both produce L2-normalised vectors of the same dimension so the pgvector schema
is shared. Vectors from different models live in different spaces and must
never be compared, so every stored row is tagged with ``Embedder.name`` and all
searches filter on it.
"""

from __future__ import annotations

import math
import os

from aicommon.embeddings import DIM
from aicommon.embeddings import embed as hash_embed

# nomic-embed-text is trained with task prefixes; using them measurably
# improves retrieval quality.
PREFIXES = {"query": "search_query: ", "document": "search_document: "}


def _normalise(vec: list[float]) -> list[float]:
    norm = math.sqrt(sum(x * x for x in vec))
    return [x / norm for x in vec] if norm else vec


class Embedder:
    def __init__(self, backend: str, ollama_url: str = "", model: str = "", dim: int = DIM) -> None:
        if backend not in ("hash", "ollama"):
            raise ValueError(f"unknown embedding backend {backend!r}")
        self.backend = backend
        self.ollama_url = ollama_url.rstrip("/")
        self.model = model
        self.dim = dim
        self.name = f"ollama:{model}" if backend == "ollama" else f"hash-{dim}"
        self._http = None

    @classmethod
    def from_env(cls) -> Embedder:
        return cls(
            backend=os.environ.get("EMBEDDINGS", "hash"),
            ollama_url=os.environ.get("OLLAMA_URL", "http://localhost:11434"),
            model=os.environ.get("EMBEDDING_MODEL", "nomic-embed-text"),
            dim=int(os.environ.get("EMBEDDING_DIM", str(DIM))),
        )

    async def embed(self, texts: list[str], kind: str = "query") -> list[list[float]]:
        if self.backend == "hash":
            return [hash_embed(t, self.dim) for t in texts]
        import httpx  # only needed for the real backend

        if self._http is None:
            self._http = httpx.AsyncClient(timeout=httpx.Timeout(60, connect=3))
        prefix = PREFIXES.get(kind, "")
        resp = await self._http.post(
            f"{self.ollama_url}/api/embed",
            json={"model": self.model, "input": [prefix + t for t in texts], "keep_alive": "60m"},
        )
        resp.raise_for_status()
        vectors = resp.json()["embeddings"]
        for v in vectors:
            if len(v) != self.dim:
                raise ValueError(f"{self.model} returned {len(v)} dims, schema expects {self.dim}")
        return [_normalise(v) for v in vectors]

    async def embed_one(self, text: str, kind: str = "query") -> list[float]:
        return (await self.embed([text], kind))[0]

    async def close(self) -> None:
        if self._http is not None:
            await self._http.aclose()
