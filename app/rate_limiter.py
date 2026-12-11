import time
import redis

TOKEN_BUCKET_LUA = """
-- KEYS[1] = rate limit bucket key
-- ARGV[1] = capacity (max tokens)
-- ARGV[2] = refill_rate (tokens per second)
-- ARGV[3] = now (epoch seconds, float)
-- ARGV[4] = requested_tokens (usually 1)
-- ARGV[5] = ttl_seconds

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])
local ttl = tonumber(ARGV[5])

local data = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(data[1])
local last_refill = tonumber(data[2])

if tokens == nil then
    tokens = capacity
    last_refill = now
else
    local elapsed = math.max(0, now - last_refill)
    tokens = math.min(capacity, tokens + (elapsed * refill_rate))
    last_refill = now
end

local allowed = 0
local retry_after = 0

if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
else
    local deficit = requested - tokens
    if refill_rate > 0 then
        retry_after = math.ceil(deficit / refill_rate)
    else
        retry_after = 60
    end
end

redis.call("HMSET", key, "tokens", tokens, "last_refill", last_refill)
redis.call("EXPIRE", key, ttl)

return {allowed, math.floor(tokens), retry_after}
"""


class RateLimiter:
    def __init__(self, redis_client: redis.Redis, capacity: int = 20, refill_rate: float = 0.5):
        self.redis = redis_client
        self.capacity = capacity
        self.refill_rate = refill_rate
        self._script = self.redis.register_script(TOKEN_BUCKET_LUA)

    def allow_request(self, client_id: str, cost: int = 1) -> tuple[bool, int, int]:
        key = f"ratelimit:bucket:{client_id}"
        now = time.time()
        ttl = max(60, int(self.capacity / max(self.refill_rate, 0.1)) * 2)
        allowed, remaining, retry_after = self._script(
            keys=[key],
            args=[self.capacity, self.refill_rate, now, cost, ttl],
        )
        return bool(int(allowed)), int(remaining), int(retry_after)