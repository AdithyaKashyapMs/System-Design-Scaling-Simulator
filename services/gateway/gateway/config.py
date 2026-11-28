from __future__ import annotations

import os
from dataclasses import dataclass, field


def _bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    redis_url: str = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
    database_url: str = os.environ.get("DATABASE_URL", "postgresql://ai:ai@localhost:5432/ai")
    llm_small_url: str = os.environ.get("LLM_SMALL_URL", "http://localhost:8101")
    llm_large_url: str = os.environ.get("LLM_LARGE_URL", "http://localhost:8102")
    llm_timeout_s: float = float(os.environ.get("LLM_TIMEOUT_S", "30"))
    # End-to-end budget for one LLM call (queueing + generation). Past it the
    # client gets 504 and the generation is cancelled, freeing the GPU slot.
    request_deadline_s: float = float(os.environ.get("REQUEST_DEADLINE_S", "30"))
    # A cache must never make a request slower: if embedding the prompt for the
    # semantic lookup takes longer than this, skip L2 and treat it as a miss.
    semantic_embed_budget_s: float = float(os.environ.get("SEMANTIC_EMBED_BUDGET_S", "0.5"))

    rate_limit_rps: float = float(os.environ.get("RATE_LIMIT_RPS", "50"))
    rate_limit_burst: int = int(os.environ.get("RATE_LIMIT_BURST", "100"))
    # Paid API keys (prefix "paid-") get this multiple of the free rate limit,
    # and their requests are scheduled first by the inference servers.
    paid_rate_multiplier: float = float(os.environ.get("PAID_RATE_MULTIPLIER", "4"))

    exact_cache_ttl_s: int = int(os.environ.get("EXACT_CACHE_TTL_S", "3600"))
    semantic_threshold: float = float(os.environ.get("SEMANTIC_THRESHOLD", "0.90"))
    semantic_ttl_s: int = int(os.environ.get("SEMANTIC_TTL_S", "3600"))

    breaker_failure_threshold: int = int(os.environ.get("BREAKER_FAILURE_THRESHOLD", "5"))
    breaker_recovery_s: float = float(os.environ.get("BREAKER_RECOVERY_S", "10"))

    admin_enabled: bool = _bool(os.environ.get("ADMIN_ENABLED", "false"))

    # Illustrative $ per 1K tokens (input+output), roughly the ratio between a
    # small and a frontier model. Used for cost-aware routing metrics.
    cost_per_1k_tokens: dict = field(
        default_factory=lambda: {"small": 0.0002, "large": 0.003}
    )


settings = Settings()
