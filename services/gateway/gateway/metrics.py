from prometheus_client import Counter, Gauge, Histogram

REQUESTS = Counter("gateway_requests_total", "HTTP requests", ["route", "status"])
LATENCY = Histogram(
    "gateway_request_latency_seconds", "HTTP request latency", ["route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 4, 8, 16, 32),
)
CACHE = Counter("gateway_cache_lookups_total", "Cache lookups by outcome", ["result"])
ROUTES = Counter("gateway_route_decisions_total", "Model routing decisions", ["model"])
DEGRADED = Counter("gateway_degraded_responses_total", "Requests served by a fallback model", ["requested", "served"])
RATE_LIMITED = Counter("gateway_rate_limited_total", "Requests rejected by the rate limiter")
TIER_REQUESTS = Counter("gateway_tier_requests_total", "API requests by customer tier and outcome",
                        ["tier", "outcome"])
BREAKER_STATE = Gauge("gateway_circuit_breaker_state", "0=closed 1=half_open 2=open", ["backend"])
TOKENS = Counter("gateway_tokens_total", "Tokens processed", ["model", "kind"])
COST = Counter("gateway_estimated_cost_usd_total", "Estimated LLM spend", ["model"])
RETRIEVAL = Histogram(
    "gateway_retrieval_latency_seconds", "Vector search latency",
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25),
)
