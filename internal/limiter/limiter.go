// Package limiter implements rate limiting algorithms with two backends:
// an in-memory backend (single instance) and a Redis backend (shared across
// many gateway instances, made race-free with atomic Lua scripts).
package limiter

import (
	"context"
	"fmt"
	"time"
)

// Algorithm names a rate limiting algorithm.
type Algorithm string

const (
	// FixedWindow counts requests per fixed time window. Cheap, but allows
	// up to 2x the limit in a burst straddling a window boundary.
	FixedWindow Algorithm = "fixed_window"
	// SlidingLog stores a timestamp per request. Exact, but memory grows
	// with the number of requests in the window.
	SlidingLog Algorithm = "sliding_log"
	// SlidingWindow weights the previous window's count by how much of it
	// still overlaps the sliding window. Near-exact with O(1) memory.
	SlidingWindow Algorithm = "sliding_window"
	// TokenBucket refills tokens at a steady rate up to a burst capacity.
	// Allows short bursts while enforcing an average rate.
	TokenBucket Algorithm = "token_bucket"
)

// Algorithms lists every supported algorithm.
var Algorithms = []Algorithm{FixedWindow, SlidingLog, SlidingWindow, TokenBucket}

// Rule describes one limit: Limit requests per Window using Algorithm.
// Burst is only used by TokenBucket (bucket capacity); it defaults to Limit.
type Rule struct {
	Algorithm Algorithm
	Limit     int64
	Window    time.Duration
	Burst     int64
}

// Validate reports whether the rule is usable.
func (r Rule) Validate() error {
	switch r.Algorithm {
	case FixedWindow, SlidingLog, SlidingWindow, TokenBucket:
	default:
		return fmt.Errorf("unknown algorithm %q", r.Algorithm)
	}
	if r.Limit <= 0 {
		return fmt.Errorf("limit must be > 0, got %d", r.Limit)
	}
	if r.Window < time.Millisecond {
		return fmt.Errorf("window must be >= 1ms, got %s", r.Window)
	}
	if r.Burst < 0 {
		return fmt.Errorf("burst must be >= 0, got %d", r.Burst)
	}
	return nil
}

// Capacity is the token bucket size (Burst, or Limit when Burst is unset).
func (r Rule) Capacity() int64 {
	if r.Burst > 0 {
		return r.Burst
	}
	return r.Limit
}

// Result is the outcome of one Allow call.
type Result struct {
	Allowed bool
	// Limit is the rule's limit, for the X-RateLimit-Limit header.
	Limit int64
	// Remaining is how many more requests would be allowed right now.
	Remaining int64
	// RetryAfter is how long to wait before retrying (rejections only).
	RetryAfter time.Duration
	// ResetAfter is when the limit fully or partly resets.
	ResetAfter time.Duration
}

// Limiter decides whether a request identified by key may proceed under rule.
type Limiter interface {
	Allow(ctx context.Context, key string, rule Rule) (Result, error)
}
