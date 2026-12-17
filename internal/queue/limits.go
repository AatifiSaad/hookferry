package queue

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Both limits run as Lua scripts. Redis runs a script as one step, so two
// processes cannot both see "one slot left" and both take it. The scripts use
// the Redis clock, so servers whose clocks disagree still share one view.

// Token bucket: holds up to `burst` tokens and refills at `rate` per second.
var tokenBucket = redis.NewScript(`
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local b = redis.call('HMGET', KEYS[1], 'tokens', 'at')
local tokens = tonumber(b[1]) or burst
local at = tonumber(b[2]) or now
tokens = math.min(burst, tokens + math.max(0, now - at) * rate)
local allowed, wait = 0, 0
if tokens >= 1 then
  tokens, allowed = tokens - 1, 1
else
  wait = math.ceil((1 - tokens) / rate * 1000)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'at', string.format('%.6f', now))
redis.call('EXPIRE', KEYS[1], math.ceil(burst / rate) + 1)
return {allowed, wait}`)

// Slots: a sorted set with one member per request in progress, scored by its
// expiry time. Slots held by a crashed worker expire instead of leaking, which
// is why this is not a plain counter.
var takeSlot = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[1]) then return 0 end
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[2]), ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return 1`)

// RateLimiter limits how many events each account may send per second.
type RateLimiter struct {
	rdb         *redis.Client
	rate, burst int
}

func NewRateLimiter(rdb *redis.Client, rate, burst int) *RateLimiter {
	return &RateLimiter{rdb: rdb, rate: rate, burst: burst}
}

// Allow takes one token. When there is none, wait says when to try again.
func (l *RateLimiter) Allow(ctx context.Context, account string) (ok bool, wait time.Duration, err error) {
	res, err := tokenBucket.Run(ctx, l.rdb, []string{"rate:" + account}, l.rate, l.burst).Int64Slice()
	if err != nil {
		return false, 0, err
	}
	return res[0] == 1, time.Duration(res[1]) * time.Millisecond, nil
}

// Slots limits how many requests are open to one endpoint at the same time,
// across all workers. Without it, a single slow endpoint could occupy every
// worker and delay all other customers.
type Slots struct {
	rdb   *redis.Client
	limit int
	ttl   time.Duration
}

func NewSlots(rdb *redis.Client, limit int, ttl time.Duration) *Slots {
	return &Slots{rdb: rdb, limit: limit, ttl: ttl}
}

func (s *Slots) Take(ctx context.Context, endpoint, delivery string) (bool, error) {
	n, err := takeSlot.Run(ctx, s.rdb, []string{"slots:" + endpoint}, s.limit, s.ttl.Milliseconds(), delivery).Int()
	return n == 1, err
}

func (s *Slots) Free(ctx context.Context, endpoint, delivery string) error {
	return s.rdb.ZRem(ctx, "slots:"+endpoint, delivery).Err()
}
