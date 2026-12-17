package limiter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// All scripts read the clock with redis TIME, so every gateway instance
// shares one clock and skew between machines cannot loosen the limit.
// Times are in milliseconds, which Lua numbers represent exactly.
// Each script returns {allowed (0|1), remaining, wait_ms}: wait_ms is the
// retry delay when rejected and the reset time when allowed.

const luaNow = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
`

// KEYS[1] = key prefix, ARGV = limit, window_ms
var fixedWindowScript = redis.NewScript(luaNow + `
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local win = math.floor(now / window)
local key = KEYS[1] .. ':' .. string.format('%d', win)
local reset = window - (now - win * window)
local count = tonumber(redis.call('GET', key) or '0')
if count >= limit then
  return {0, 0, reset}
end
count = redis.call('INCR', key)
if count == 1 then
  redis.call('PEXPIRE', key, window + 1000)
end
return {1, limit - count, reset}
`)

// KEYS[1] = sorted set key, ARGV = limit, window_ms, unique member id
var slidingLogScript = redis.NewScript(luaNow + `
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local count = redis.call('ZCARD', KEYS[1])
if count >= limit then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local wait = tonumber(oldest[2]) + window - now
  if wait < 1 then wait = 1 end
  return {0, 0, wait}
end
redis.call('ZADD', KEYS[1], now, ARGV[3])
redis.call('PEXPIRE', KEYS[1], window + 1000)
local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
return {1, limit - count - 1, tonumber(oldest[2]) + window - now}
`)

// KEYS[1] = key prefix, ARGV = limit, window_ms
var slidingWindowScript = redis.NewScript(luaNow + `
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cur = math.floor(now / window)
local curKey = KEYS[1] .. ':' .. string.format('%d', cur)
local prevKey = KEYS[1] .. ':' .. string.format('%d', cur - 1)
local prev = tonumber(redis.call('GET', prevKey) or '0')
local count = tonumber(redis.call('GET', curKey) or '0')
local elapsed = now - cur * window
local estimate = prev * (window - elapsed) / window + count
if estimate + 1 > limit then
  local wait = window - elapsed
  if prev > 0 and count + 1 <= limit then
    local needElapsed = window * (1 - (limit - count - 1) / prev)
    wait = math.ceil(needElapsed) - elapsed
  end
  if wait < 1 then wait = 1 end
  return {0, 0, wait}
end
count = redis.call('INCR', curKey)
if count == 1 then
  redis.call('PEXPIRE', curKey, 2 * window + 1000)
end
local remaining = math.floor(limit - (prev * (window - elapsed) / window + count))
if remaining < 0 then remaining = 0 end
return {1, remaining, window - elapsed}
`)

// KEYS[1] = hash key, ARGV = capacity, limit, window_ms (refill limit per window)
var tokenBucketScript = redis.NewScript(luaNow + `
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2]) / tonumber(ARGV[3])
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end
if now > ts then
  tokens = math.min(capacity, tokens + (now - ts) * rate)
end
local allowed = 0
local wait
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
  wait = math.ceil((capacity - tokens) / rate)
else
  wait = math.ceil((1 - tokens) / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', string.format('%d', now))
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate) + 1000)
return {allowed, math.floor(tokens), wait}
`)

// Redis is a limiter whose state lives in Redis, shared by every gateway
// instance. Tested with a single node; not yet with Redis Cluster. Keys use a
// {hash tag} so all keys of one client land in the same cluster slot.
type Redis struct {
	client redis.UniversalClient
	prefix string
}

// NewRedis creates a Redis-backed limiter. prefix namespaces all keys.
func NewRedis(client redis.UniversalClient, prefix string) *Redis {
	if prefix == "" {
		prefix = "rl"
	}
	return &Redis{client: client, prefix: prefix}
}

// Allow implements Limiter.
func (l *Redis) Allow(ctx context.Context, key string, r Rule) (Result, error) {
	if err := r.Validate(); err != nil {
		return Result{}, err
	}
	windowMs := r.Window.Milliseconds()
	redisKey := fmt.Sprintf("%s:{%s}:%s", l.prefix, key, r.Algorithm)

	var (
		script *redis.Script
		args   []any
	)
	switch r.Algorithm {
	case FixedWindow:
		script, args = fixedWindowScript, []any{r.Limit, windowMs}
	case SlidingLog:
		script, args = slidingLogScript, []any{r.Limit, windowMs, uniqueID()}
	case SlidingWindow:
		script, args = slidingWindowScript, []any{r.Limit, windowMs}
	case TokenBucket:
		script, args = tokenBucketScript, []any{r.Capacity(), r.Limit, windowMs}
	}

	// Run uses EVALSHA and falls back to EVAL if the script is not cached.
	raw, err := script.Run(ctx, l.client, []string{redisKey}, args...).Int64Slice()
	if err != nil {
		return Result{}, fmt.Errorf("redis %s: %w", r.Algorithm, err)
	}
	if len(raw) != 3 {
		return Result{}, fmt.Errorf("redis %s: unexpected reply %v", r.Algorithm, raw)
	}
	wait := time.Duration(raw[2]) * time.Millisecond
	res := Result{Allowed: raw[0] == 1, Limit: r.Limit, Remaining: raw[1], ResetAfter: wait}
	if !res.Allowed {
		res.RetryAfter = wait
	}
	return res, nil
}

// uniqueID makes sliding-log set members unique, so two requests in the
// same millisecond are both recorded.
func uniqueID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// NaiveRedisFixedWindow is a deliberately broken fixed-window limiter that
// reads the counter, checks it in Go, then writes it back: three separate
// round trips. Under concurrency, many requests read the same value and all
// get through. It exists only to demonstrate the race the Lua scripts fix
// (see cmd/burst and the race test). Never use it for real traffic.
type NaiveRedisFixedWindow struct {
	Client redis.UniversalClient
	Prefix string
}

// Allow implements Limiter, incorrectly.
func (l *NaiveRedisFixedWindow) Allow(ctx context.Context, key string, r Rule) (Result, error) {
	w := r.Window.Milliseconds()
	win := time.Now().UnixMilli() / w
	k := fmt.Sprintf("%s:naive:{%s}:%d", l.Prefix, key, win)
	count, err := l.Client.Get(ctx, k).Int64()
	if err != nil && err != redis.Nil {
		return Result{}, err
	}
	if count >= r.Limit {
		return Result{Allowed: false, Limit: r.Limit}, nil
	}
	// Race: another instance may have written between our GET and this SET.
	if err := l.Client.Set(ctx, k, count+1, r.Window+time.Second).Err(); err != nil {
		return Result{}, err
	}
	return Result{Allowed: true, Limit: r.Limit, Remaining: r.Limit - count - 1}, nil
}
