"""Distributed token-bucket rate limiter backed by Redis.

All gateway replicas share one bucket per API key. The refill-and-take runs in
a single Lua script so it is atomic (no read-modify-write race between
replicas) and uses Redis' own clock (no skew between replica clocks).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from redis.asyncio import Redis

TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local rate = tonumber(ARGV[1])
local capacity = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000

local state = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil then
  tokens = capacity
  ts = now
end

tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)
local allowed = 0
local retry_after = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_after = (cost - tokens) / rate
end

redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', key, math.ceil(capacity / rate) + 1)
return {allowed, tostring(tokens), tostring(retry_after)}
"""


@dataclass
class RateDecision:
    allowed: bool
    remaining: float
    retry_after_s: float


class RedisTokenBucket:
    def __init__(self, redis: "Redis", rate: float, capacity: int) -> None:
        self.rate = rate
        self.capacity = capacity
        self._script = redis.register_script(TOKEN_BUCKET_LUA)

    async def acquire(self, api_key: str, cost: int = 1, multiplier: float = 1.0) -> RateDecision:
        """``multiplier`` scales both rate and burst (e.g. 4x for the paid tier)."""
        allowed, remaining, retry = await self._script(
            keys=[f"ratelimit:{api_key}"], args=[self.rate * multiplier, int(self.capacity * multiplier), cost]
        )
        return RateDecision(bool(int(allowed)), float(remaining), float(retry))
