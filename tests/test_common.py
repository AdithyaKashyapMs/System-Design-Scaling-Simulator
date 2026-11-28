import math

import pytest

from aicommon.chunking import chunk_text
from aicommon.embeddings import DIM, cosine, embed, is_zero, to_pgvector
from aicommon.text import content_terms, count_tokens


def test_embedding_is_normalised_and_deterministic():
    v = embed("consistent hashing distributes keys across shards")
    assert len(v) == DIM
    assert math.isclose(sum(x * x for x in v), 1.0, rel_tol=1e-9)
    assert v == embed("consistent hashing distributes keys across shards")


def test_paraphrases_are_closer_than_unrelated_text():
    a = embed("How does a load balancer distribute traffic across servers?")
    b = embed("how do load balancers distribute server traffic")
    c = embed("best recipe for chocolate cake")
    assert cosine(a, b) > 0.6
    assert cosine(a, b) > cosine(a, c) + 0.4


def test_stopword_only_text_embeds_to_zero():
    assert is_zero(embed("what is the"))


def test_pgvector_format():
    s = to_pgvector([0.5, -0.25])
    assert s == "[0.500000,-0.250000]"


def test_content_terms_strip_stopwords_and_plurals():
    assert content_terms("What are the caches for servers?") == ["cache", "server"]


def test_count_tokens_approximates_words():
    assert count_tokens("one two three four five six seven eight nine ten") == 13
    assert count_tokens("") == 1


def test_chunking_overlaps_and_covers_everything():
    text = " ".join(f"w{i}" for i in range(250))
    chunks = chunk_text(text, chunk_words=100, overlap=20)
    assert len(chunks) == 3
    assert chunks[0].split()[-20:] == chunks[1].split()[:20]
    assert chunks[-1].split()[-1] == "w249"


def test_chunking_edge_cases():
    assert chunk_text("") == []
    assert chunk_text("short text") == ["short text"]
    with pytest.raises(ValueError):
        chunk_text("x", chunk_words=10, overlap=10)
