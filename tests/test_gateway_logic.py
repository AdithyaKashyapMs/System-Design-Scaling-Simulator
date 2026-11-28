from gateway.cache import cache_key, normalize_prompt
from gateway.circuit_breaker import CLOSED, HALF_OPEN, OPEN, CircuitBreaker
from gateway.router import route


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


# ------------------------------------------------------------ circuit breaker
def test_breaker_opens_after_threshold_and_recovers():
    clock = FakeClock()
    cb = CircuitBreaker("x", failure_threshold=3, recovery_timeout_s=10, clock=clock)
    for _ in range(3):
        assert cb.allow_request()
        cb.record_failure()
    assert cb.state == OPEN
    assert not cb.allow_request()

    clock.t = 10.0
    assert cb.allow_request()           # one probe allowed
    assert cb.state == HALF_OPEN
    assert not cb.allow_request()       # second concurrent probe rejected
    cb.record_success()
    assert cb.state == CLOSED
    assert cb.trips == 1


def test_breaker_failed_probe_reopens():
    clock = FakeClock()
    cb = CircuitBreaker("x", failure_threshold=1, recovery_timeout_s=5, clock=clock)
    cb.allow_request()
    cb.record_failure()
    clock.t = 5.0
    assert cb.allow_request()
    cb.record_failure()
    assert cb.state == OPEN
    assert cb.trips == 2
    clock.t = 9.0
    assert not cb.allow_request()       # timer restarted at t=5


def test_success_resets_consecutive_failures():
    cb = CircuitBreaker("x", failure_threshold=3)
    cb.record_failure()
    cb.record_failure()
    cb.record_success()
    cb.record_failure()
    assert cb.state == CLOSED


# --------------------------------------------------------------------- router
def test_router_sends_simple_prompts_to_small():
    assert route("What is the capital of France?").model == "small"
    assert route("hello there").model == "small"
    # regression: substring matches ("im-prove", "planet") must not trigger reasoning
    assert route("How does continuous batching improve GPU throughput?").model == "small"
    assert route("How big is the planet Mars?").model == "small"


def test_router_sends_reasoning_and_code_to_large():
    assert route("Design a URL shortener for 100M users").model == "large"
    assert route("Compare Kafka and RabbitMQ trade-offs").model == "large"
    assert route("Why does this fail? ```def f(): return 1/0```").model == "large"
    assert route("word " * 300).model == "large"


def test_router_force_overrides():
    d = route("Design a distributed cache", force="small")
    assert d.model == "small" and d.reasons == ["forced"]


# ---------------------------------------------------------------------- cache
def test_normalization_makes_trivial_variants_share_a_key():
    assert normalize_prompt("  What is   Caching? ") == normalize_prompt("what is caching")
    assert cache_key("What is caching?", "small", 64) == cache_key("what is  caching", "small", 64)


def test_cache_key_separates_models_and_lengths():
    base = cache_key("q", "small", 64)
    assert base != cache_key("q", "large", 64)
    assert base != cache_key("q", "small", 128)


def test_prompts_with_identifiers_bypass_the_semantic_cache():
    from gateway.cache import has_identifiers

    # would embed almost identically, but need different answers
    assert has_identifiers("Summarise incident report a3f9c1 for the on-call engineer")
    assert has_identifiers("What happened to order ORD-48213?")
    assert has_identifiers("Explain the 2024 outage")
    # generic questions stay eligible for semantic matching
    assert not has_identifiers("What is a load balancer?")
    assert not has_identifiers("Explain consistent hashing step by step")
    assert not has_identifiers("Design a chat app for 5M users")


def test_load_shedding_does_not_trip_the_breaker():
    import httpx
    import pytest

    from gateway.llm_client import Backend, BackendUnavailable, LLMClient

    cb = CircuitBreaker("llm-small", failure_threshold=2)
    client = LLMClient({"small": Backend("small", "http://x", cb)}, timeout_s=1)
    shed = httpx.Response(503, headers={"x-load-shed": "free"})
    broken = httpx.Response(503)
    for _ in range(5):
        with pytest.raises(BackendUnavailable):
            client._check_response(client.backends["small"], shed)
    assert cb.state == CLOSED            # busy is not broken
    for _ in range(2):
        with pytest.raises(BackendUnavailable):
            client._check_response(client.backends["small"], broken)
    assert cb.state == OPEN              # a real failure still trips it
