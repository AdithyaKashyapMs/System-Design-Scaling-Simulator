"""Deterministic feature-hashing embeddings.

This is a stand-in for a neural embedding model (e.g. sentence-transformers):
unigrams and bigrams are hashed into a fixed number of signed buckets and the
vector is L2-normalised, so cosine similarity reflects lexical overlap. It is
fast, needs no GPU or model download, and exercises exactly the same storage
and ANN-search path (pgvector + HNSW) a real model would. Swap `embed()` for a
real model and nothing else in the system changes.
"""

from __future__ import annotations

import hashlib
import math

from aicommon.text import content_terms

DIM = 768  # matches nomic-embed-text, so both backends share one schema


def _bucket(feature: str, dim: int) -> tuple[int, float]:
    digest = hashlib.blake2b(feature.encode(), digest_size=8).digest()
    value = int.from_bytes(digest, "big")
    sign = 1.0 if (value >> 63) & 1 else -1.0
    return value % dim, sign


def embed(text: str, dim: int = DIM) -> list[float]:
    """Return an L2-normalised embedding. All-zero if the text has no content words."""
    terms = content_terms(text)
    vec = [0.0] * dim
    for term in terms:
        i, s = _bucket(term, dim)
        vec[i] += s
    for a, b in zip(terms, terms[1:]):
        i, s = _bucket(f"{a}_{b}", dim)
        vec[i] += 0.5 * s
    norm = math.sqrt(sum(x * x for x in vec))
    if norm == 0:
        return vec
    return [x / norm for x in vec]


def is_zero(vec: list[float]) -> bool:
    return not any(vec)


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0 or nb == 0:
        return 0.0
    return dot / (na * nb)


def to_pgvector(vec: list[float]) -> str:
    """Serialise for a `$1::vector` parameter (pgvector text format)."""
    return "[" + ",".join(f"{x:.6f}" for x in vec) + "]"
