"""Cost-aware model routing.

Most production traffic is simple (lookups, short rewrites, chit-chat) and a
small model answers it well at a fraction of the cost and latency. Only
prompts that look like they need reasoning go to the large model.

This is a transparent heuristic router; the same interface could be backed by
a trained classifier.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Optional

from aicommon.text import count_tokens

MODELS = ("small", "large")

COMPLEX_HINTS = (
    "design", "architect", "architecture", "explain why", "compare", "trade-off",
    "tradeoff", "step by step", "analyze", "analyse", "prove", "debug", "optimize",
    "implement", "write code", "refactor", "plan",
)
# Whole words only: "improve" must not match "prove", "planet" must not match "plan".
_HINT_RE = re.compile(r"\b(" + "|".join(re.escape(h) for h in COMPLEX_HINTS) + r")\b")
CODE_MARKERS = ("```", "def ", "class ", "=>", "{", "();")

LONG_PROMPT_TOKENS = 200
LARGE_THRESHOLD = 2


@dataclass
class RouteDecision:
    model: str
    score: int
    reasons: list[str] = field(default_factory=list)


def route(prompt: str, force: Optional[str] = None) -> RouteDecision:
    if force in MODELS:
        return RouteDecision(force, 0, ["forced"])

    score = 0
    reasons: list[str] = []
    lower = prompt.lower()

    if count_tokens(prompt) > LONG_PROMPT_TOKENS:
        score += 2
        reasons.append("long_prompt")
    hints = sorted(set(_HINT_RE.findall(lower)))
    if hints:
        score += 2
        reasons.append("reasoning:" + ",".join(hints))
    if any(m in lower for m in CODE_MARKERS):
        score += 2
        reasons.append("code")
    if prompt.count("?") > 1:
        score += 1
        reasons.append("multi_question")

    model = "large" if score >= LARGE_THRESHOLD else "small"
    return RouteDecision(model, score, reasons or ["simple"])
