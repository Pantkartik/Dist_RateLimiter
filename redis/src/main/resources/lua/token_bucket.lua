-- Atomic token bucket. Time comes from Redis (TIME) so client clock skew cannot matter.
-- KEYS[1] = bucket key
-- ARGV[1] = limit (tokens per window), ARGV[2] = window in microseconds,
-- ARGV[3] = burst (capacity),          ARGV[4] = permits requested
-- Tokens are stored as integers in units of 1/window_us token (same exact scaling as the
-- in-process TokenBucketLimiter), so refill = elapsed_us * limit loses no precision.
-- Returns {allowed (0/1), remaining tokens, retry_after_ms}.
local limit     = tonumber(ARGV[1])
local window_us = tonumber(ARGV[2])
local burst     = tonumber(ARGV[3])
local permits   = tonumber(ARGV[4])

local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])

local cap  = burst * window_us
local cost = permits * window_us

local h      = redis.call('HMGET', KEYS[1], 's', 't')
local scaled = tonumber(h[1])
local last   = tonumber(h[2])
if scaled == nil or last == nil then
  scaled = cap
  last = now
end

local elapsed = now - last
if elapsed < 0 then elapsed = 0 end
local needed = math.floor((cap - scaled) / limit) + 1
if elapsed > needed then elapsed = needed end
scaled = math.min(cap, scaled + elapsed * limit)
if now > last then last = now end

local allowed = 0
local retry_ms = 0
if permits > burst then
  retry_ms = math.ceil(window_us / 1000)
elseif cost <= scaled then
  scaled = scaled - cost
  allowed = 1
else
  retry_ms = math.ceil((cost - scaled) / limit / 1000)
  if retry_ms < 1 then retry_ms = 1 end
end

redis.call('HSET', KEYS[1], 's', string.format('%.0f', scaled), 't', string.format('%.0f', last))
-- Idle keys expire once the bucket would be full again (plus a second of slack).
redis.call('PEXPIRE', KEYS[1], math.ceil(cap / limit / 1000) + 1000)

return {allowed, math.floor(scaled / window_us), retry_ms}
