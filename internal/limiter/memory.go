package limiter

import (
	"context"
	"hash/fnv"
	"math"
	"sync"
	"time"
)

const memoryShards = 64

// Memory is an in-process limiter. State lives in a sharded map so that
// requests for different keys rarely contend on the same mutex. It is used
// when running a single instance, and as the fallback when Redis is down.
type Memory struct {
	now    func() time.Time
	shards [memoryShards]memShard
	stop   chan struct{}
	once   sync.Once
}

type memShard struct {
	mu sync.Mutex
	m  map[string]*memEntry
}

type memEntry struct {
	expires time.Time

	// fixed_window and sliding_window
	window    int64 // index of the current window
	count     int64
	prevCount int64

	// sliding_log: request timestamps (unix nanos), oldest first
	log []int64

	// token_bucket
	tokens float64
	last   time.Time
}

// MemoryOption configures a Memory limiter.
type MemoryOption func(*Memory)

// WithClock replaces time.Now, for tests.
func WithClock(now func() time.Time) MemoryOption {
	return func(m *Memory) { m.now = now }
}

// NewMemory creates an in-memory limiter and starts a janitor goroutine that
// evicts idle keys. Call Close to stop it.
func NewMemory(opts ...MemoryOption) *Memory {
	m := &Memory{now: time.Now, stop: make(chan struct{})}
	for _, o := range opts {
		o(m)
	}
	for i := range m.shards {
		m.shards[i].m = make(map[string]*memEntry)
	}
	go m.janitor(time.Minute)
	return m
}

// Close stops the janitor.
func (m *Memory) Close() { m.once.Do(func() { close(m.stop) }) }

func (m *Memory) janitor(every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-t.C:
			now := m.now()
			for i := range m.shards {
				s := &m.shards[i]
				s.mu.Lock()
				for k, e := range s.m {
					if now.After(e.expires) {
						delete(s.m, k)
					}
				}
				s.mu.Unlock()
			}
		}
	}
}

// Len returns the number of tracked keys (for tests and metrics).
func (m *Memory) Len() int {
	n := 0
	for i := range m.shards {
		m.shards[i].mu.Lock()
		n += len(m.shards[i].m)
		m.shards[i].mu.Unlock()
	}
	return n
}

// Allow implements Limiter.
func (m *Memory) Allow(_ context.Context, key string, r Rule) (Result, error) {
	if err := r.Validate(); err != nil {
		return Result{}, err
	}
	fullKey := string(r.Algorithm) + ":" + key
	h := fnv.New32a()
	h.Write([]byte(fullKey))
	s := &m.shards[h.Sum32()%memoryShards]

	s.mu.Lock()
	defer s.mu.Unlock()

	now := m.now()
	e, ok := s.m[fullKey]
	if !ok {
		e = &memEntry{window: math.MinInt64, tokens: float64(r.Capacity()), last: now}
		s.m[fullKey] = e
	}

	var res Result
	switch r.Algorithm {
	case FixedWindow:
		res = memFixedWindow(e, r, now)
	case SlidingLog:
		res = memSlidingLog(e, r, now)
	case SlidingWindow:
		res = memSlidingWindow(e, r, now)
	case TokenBucket:
		res = memTokenBucket(e, r, now)
	}
	res.Limit = r.Limit
	e.expires = now.Add(2*r.Window + time.Second)
	return res, nil
}

func memFixedWindow(e *memEntry, r Rule, now time.Time) Result {
	w := int64(r.Window)
	ns := now.UnixNano()
	win := floorDiv(ns, w)
	if e.window != win {
		e.window, e.count = win, 0
	}
	reset := time.Duration(w - (ns - win*w))
	if e.count >= r.Limit {
		return Result{Allowed: false, RetryAfter: reset, ResetAfter: reset}
	}
	e.count++
	return Result{Allowed: true, Remaining: r.Limit - e.count, ResetAfter: reset}
}

func memSlidingLog(e *memEntry, r Rule, now time.Time) Result {
	w := int64(r.Window)
	ns := now.UnixNano()
	// Drop timestamps that have left the window.
	cut := 0
	for cut < len(e.log) && e.log[cut] <= ns-w {
		cut++
	}
	if cut > 0 {
		e.log = append(e.log[:0], e.log[cut:]...)
	}
	if int64(len(e.log)) >= r.Limit {
		retry := time.Duration(e.log[0] + w - ns)
		return Result{Allowed: false, RetryAfter: retry, ResetAfter: retry}
	}
	e.log = append(e.log, ns)
	return Result{
		Allowed:    true,
		Remaining:  r.Limit - int64(len(e.log)),
		ResetAfter: time.Duration(e.log[0] + w - ns),
	}
}

func memSlidingWindow(e *memEntry, r Rule, now time.Time) Result {
	w := int64(r.Window)
	ns := now.UnixNano()
	cur := floorDiv(ns, w)
	if e.window != cur {
		if e.window == cur-1 {
			e.prevCount = e.count
		} else {
			e.prevCount = 0
		}
		e.window, e.count = cur, 0
	}
	elapsed := ns - cur*w
	allowed, remaining, wait := slidingWindowDecision(e.prevCount, e.count, r.Limit, elapsed, w)
	if !allowed {
		return Result{Allowed: false, RetryAfter: time.Duration(wait), ResetAfter: time.Duration(wait)}
	}
	e.count++
	return Result{Allowed: true, Remaining: remaining, ResetAfter: time.Duration(w - elapsed)}
}

// slidingWindowDecision applies the sliding window counter formula:
//
//	estimate = prev * (window - elapsed) / window + cur
//
// It returns whether one more request fits, the remaining count after
// admitting it, and (when rejected) how long until one more request fits.
// All durations are in the same unit as elapsed and window.
func slidingWindowDecision(prev, cur, limit, elapsed, window int64) (bool, int64, int64) {
	weight := float64(window-elapsed) / float64(window)
	estimate := float64(prev)*weight + float64(cur)
	if estimate+1 <= float64(limit) {
		remaining := int64(math.Floor(float64(limit) - (estimate + 1)))
		if remaining < 0 {
			remaining = 0
		}
		return true, remaining, 0
	}
	// Rejected. If the current window alone has room, the previous window's
	// weight just has to decay far enough; otherwise wait for the next window.
	wait := window - elapsed
	if prev > 0 && cur+1 <= limit {
		needWeight := float64(limit-cur-1) / float64(prev)
		needElapsed := float64(window) * (1 - needWeight)
		wait = int64(math.Ceil(needElapsed)) - elapsed
	}
	if wait < 1 {
		wait = 1
	}
	return false, 0, wait
}

func memTokenBucket(e *memEntry, r Rule, now time.Time) Result {
	capacity := float64(r.Capacity())
	perNano := float64(r.Limit) / float64(r.Window) // refill rate, tokens per ns
	// Lazy refill: add the tokens earned since the last request.
	if d := now.Sub(e.last); d > 0 {
		e.tokens = math.Min(capacity, e.tokens+float64(d)*perNano)
	}
	e.last = now
	full := time.Duration((capacity - e.tokens) / perNano)
	if e.tokens < 1 {
		retry := time.Duration(math.Ceil((1 - e.tokens) / perNano))
		return Result{Allowed: false, RetryAfter: retry, ResetAfter: full}
	}
	e.tokens--
	return Result{
		Allowed:    true,
		Remaining:  int64(math.Floor(e.tokens)),
		ResetAfter: time.Duration((capacity - e.tokens) / perNano),
	}
}

// floorDiv is integer division rounding toward negative infinity.
func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}
