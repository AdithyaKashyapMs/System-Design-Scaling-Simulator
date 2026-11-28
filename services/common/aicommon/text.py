"""Tokenisation helpers.

Real LLMs use BPE tokenizers; for capacity planning a word-based approximation
(~1.3 tokens per word for English) is accurate enough and keeps the project
free of model downloads.
"""

from __future__ import annotations

import re

_WORD_RE = re.compile(r"[a-z0-9]+")

STOPWORDS = frozenset(
    "a an the is are was were be been of to in on for and or but with what how why "
    "do does did can could should would i you we it this that these those me my your "
    "please tell about as at by from into".split()
    # Instruction verbs carry intent, not topic; dropping them lets
    # "explain load balancers" and "what is a load balancer" match.
    + "explain describe define meaning mean give show briefly quick summary".split()
)


def words(text: str) -> list[str]:
    """Lower-cased alphanumeric words."""
    return _WORD_RE.findall(text.lower())


def content_terms(text: str) -> list[str]:
    """Words with stopwords removed and a light plural-stripping stem."""
    out = []
    for w in words(text):
        if w in STOPWORDS:
            continue
        if len(w) > 3 and w.endswith("s") and not w.endswith("ss"):
            w = w[:-1]
        out.append(w)
    return out


def count_tokens(text: str) -> int:
    """Approximate LLM token count (~1.3 tokens per whitespace-separated word)."""
    return max(1, round(len(text.split()) * 1.3))
