-- Atomic token bucket. Time comes from Redis (TIME) so client clock skew cannot matter.
-- KEYS[1] = bucket key
-- ARGV[1] = limit (tokens per window), ARGV[2] = window in microseconds,
-- ARGV[3] = burst (capacity),          ARGV[4] = min permits, ARGV[5] = max permits
-- Takes as many permits as are available up to max, or nothing if fewer than min are available.
-- min == max is the ordinary all-or-nothing request.
-- Tokens are stored as integers in units of 1/window_us token (same exact scaling as the
-- in-process TokenBucketLimiter), so refill = elapsed_us * limit loses no precision.
-- Returns {granted permits (0 = denied), remaining tokens, retry_after_ms}.
local limit     = tonumber(ARGV[1])
local window_us = tonumber(ARGV[2])
local burst     = tonumber(ARGV[3])
local min_p     = tonumber(ARGV[4])
local max_p     = tonumber(ARGV[5])

local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])

local cap  = burst * window_us
if max_p > burst then max_p = burst end
if max_p < min_p then max_p = min_p end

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

local granted = 0
local retry_ms = 0
local min_cost = min_p * window_us
if min_p > burst then
  retry_ms = math.ceil(window_us / 1000)         -- can never succeed
elseif min_cost <= scaled then
  local avail = math.floor(scaled / window_us)   -- whole permits available
  granted = math.min(max_p, avail)
  scaled = scaled - granted * window_us
else
  retry_ms = math.ceil((min_cost - scaled) / limit / 1000)
  if retry_ms < 1 then retry_ms = 1 end
end

redis.call('HSET', KEYS[1], 's', string.format('%.0f', scaled), 't', string.format('%.0f', last))
-- Idle keys expire once the bucket would be full again (plus a second of slack).
redis.call('PEXPIRE', KEYS[1], math.ceil(cap / limit / 1000) + 1000)

return {granted, math.floor(scaled / window_us), retry_ms}
