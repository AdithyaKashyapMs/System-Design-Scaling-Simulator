"""Document chunking for RAG ingestion."""

from __future__ import annotations


def chunk_text(text: str, chunk_words: int = 120, overlap: int = 20) -> list[str]:
    """Split text into overlapping word windows.

    Overlap keeps sentences that straddle a boundary retrievable from either side.
    """
    if chunk_words <= 0:
        raise ValueError("chunk_words must be positive")
    if not 0 <= overlap < chunk_words:
        raise ValueError("overlap must be in [0, chunk_words)")
    tokens = text.split()
    if not tokens:
        return []
    step = chunk_words - overlap
    chunks = []
    for start in range(0, len(tokens), step):
        chunks.append(" ".join(tokens[start : start + chunk_words]))
        if start + chunk_words >= len(tokens):
            break
    return chunks
