package limiter

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// backend is a limiter plus a way to move its clock.
type backend struct {
	name    string
	lim     Limiter
	advance func(time.Duration)
}

// Start at a window boundary so tests can reason about window edges.
var epoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func backends(t *testing.T) []backend {
	t.Helper()

	now := epoch
	var mu sync.Mutex
	mem := NewMemory(WithClock(func() time.Time { mu.Lock(); defer mu.Unlock(); return now }))
	t.Cleanup(mem.Close)

	mr := miniredis.RunT(t)
	rnow := epoch
	mr.SetTime(rnow)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { client.Close() })

	return []backend{
		{"memory", mem, func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }},
		{"redis", NewRedis(client, "test"), func(d time.Duration) { rnow = rnow.Add(d); mr.SetTime(rnow) }},
	}
}

func allowN(t *testing.T, l Limiter, key string, r Rule, n int) (allowed int, last Result) {
	t.Helper()
	for i := 0; i < n; i++ {
		res, err := l.Allow(context.Background(), key, r)
		if err != nil {
			t.Fatalf("Allow: %v", err)
		}
		if res.Allowed {
			allowed++
		}
		last = res
	}
	return allowed, last
}

func TestEnforcesLimitAndRecovers(t *testing.T) {
	for _, b := range backends(t) {
		for _, alg := range Algorithms {
			t.Run(b.name+"/"+string(alg), func(t *testing.T) {
				r := Rule{Algorithm: alg, Limit: 5, Window: time.Second}
				key := "user-" + string(alg)

				got, last := allowN(t, b.lim, key, r, 8)
				if got != 5 {
					t.Fatalf("allowed %d of 8, want 5", got)
				}
				if last.Allowed || last.RetryAfter <= 0 || last.Remaining != 0 || last.Limit != 5 {
					t.Fatalf("bad rejection result: %+v", last)
				}

				// Another key is unaffected.
				if got, _ := allowN(t, b.lim, key+"-other", r, 1); got != 1 {
					t.Fatalf("independent key was limited")
				}

				// Two full windows later everything has reset.
				b.advance(2 * time.Second)
				if got, _ := allowN(t, b.lim, key, r, 5); got != 5 {
					t.Fatalf("after reset allowed %d of 5", got)
				}
			})
		}
	}
}

func TestRemainingCountsDown(t *testing.T) {
	for _, b := range backends(t) {
		for _, alg := range Algorithms {
			t.Run(b.name+"/"+string(alg), func(t *testing.T) {
				r := Rule{Algorithm: alg, Limit: 3, Window: time.Minute}
				for want := int64(2); want >= 0; want-- {
					res, err := b.lim.Allow(context.Background(), "countdown", r)
					if err != nil || !res.Allowed || res.Remaining != want {
						t.Fatalf("want allowed with remaining %d, got %+v err=%v", want, res, err)
					}
				}
			})
		}
	}
}

// Fixed window lets 2x the limit through around a boundary; the sliding
// algorithms do not. This is the core trade-off between them.
func TestWindowBoundaryBurst(t *testing.T) {
	want := map[Algorithm]int{FixedWindow: 10, SlidingLog: 5, SlidingWindow: 5}
	for _, b := range backends(t) {
		for alg, wantTotal := range want {
			t.Run(b.name+"/"+string(alg), func(t *testing.T) {
				r := Rule{Algorithm: alg, Limit: 5, Window: time.Second}
				key := "boundary-" + string(alg)
				b.advance(900 * time.Millisecond) // late in window 0
				first, _ := allowN(t, b.lim, key, r, 5)
				b.advance(100 * time.Millisecond) // start of window 1
				second, _ := allowN(t, b.lim, key, r, 5)
				b.advance(-time.Second) // restore clock alignment for the next subtest
				if first+second != wantTotal {
					t.Fatalf("allowed %d across the boundary, want %d", first+second, wantTotal)
				}
			})
		}
	}
}

func TestSlidingWindowWeighting(t *testing.T) {
	for _, b := range backends(t) {
		t.Run(b.name, func(t *testing.T) {
			r := Rule{Algorithm: SlidingWindow, Limit: 5, Window: time.Second}
			if got, _ := allowN(t, b.lim, "weighted", r, 5); got != 5 {
				t.Fatalf("first window allowed %d", got)
			}
			// Halfway through the next window the previous count weighs 2.5,
			// so 2 more fit (2.5+2 = 4.5 <= 5) and the third does not.
			b.advance(1500 * time.Millisecond)
			got, last := allowN(t, b.lim, "weighted", r, 3)
			if got != 2 {
				t.Fatalf("allowed %d halfway, want 2", got)
			}
			// It fits once the weight drops to 0.4: at elapsed 600ms.
			if last.RetryAfter != 100*time.Millisecond {
				t.Fatalf("retry after %s, want 100ms", last.RetryAfter)
			}
		})
	}
}

func TestTokenBucketBurstAndRefill(t *testing.T) {
	for _, b := range backends(t) {
		t.Run(b.name, func(t *testing.T) {
			// 5/s average, bursts of up to 10.
			r := Rule{Algorithm: TokenBucket, Limit: 5, Window: time.Second, Burst: 10}
			got, last := allowN(t, b.lim, "bucket", r, 12)
			if got != 10 {
				t.Fatalf("burst allowed %d, want 10", got)
			}
			if last.RetryAfter != 200*time.Millisecond {
				t.Fatalf("retry after %s, want 200ms (one token at 5/s)", last.RetryAfter)
			}
			b.advance(200 * time.Millisecond)
			if got, _ := allowN(t, b.lim, "bucket", r, 2); got != 1 {
				t.Fatalf("after 200ms allowed %d, want 1", got)
			}
			b.advance(time.Second)
			if got, _ := allowN(t, b.lim, "bucket", r, 10); got != 5 {
				t.Fatalf("after 1s allowed %d, want 5", got)
			}
		})
	}
}

func TestRuleValidation(t *testing.T) {
	bad := []Rule{
		{Algorithm: "leaky", Limit: 1, Window: time.Second},
		{Algorithm: FixedWindow, Limit: 0, Window: time.Second},
		{Algorithm: FixedWindow, Limit: 1, Window: 0},
		{Algorithm: TokenBucket, Limit: 1, Window: time.Second, Burst: -1},
	}
	for _, b := range backends(t) {
		for _, r := range bad {
			if _, err := b.lim.Allow(context.Background(), "k", r); err == nil {
				t.Errorf("%s: rule %+v accepted", b.name, r)
			}
		}
	}
}

func TestMemoryJanitorEvicts(t *testing.T) {
	now := epoch
	var mu sync.Mutex
	m := NewMemory(WithClock(func() time.Time { mu.Lock(); defer mu.Unlock(); return now }))
	defer m.Close()
	r := Rule{Algorithm: FixedWindow, Limit: 1, Window: time.Second}
	for i := 0; i < 100; i++ {
		m.Allow(context.Background(), fmt.Sprint("k", i), r)
	}
	if m.Len() != 100 {
		t.Fatalf("len %d", m.Len())
	}
	mu.Lock()
	now = now.Add(time.Hour)
	mu.Unlock()
	go m.janitor(time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for m.Len() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if m.Len() != 0 {
		t.Fatalf("janitor left %d keys", m.Len())
	}
}

// TestDistributedExactness simulates several gateway instances (separate
// Redis clients) hammering one key concurrently. The atomic scripts must
// admit exactly the limit. Set REDIS_ADDR to run against a real Redis.
func TestDistributedExactness(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = miniredis.RunT(t).Addr()
	}
	const instances, perInstance, limit = 4, 250, 100
	for _, alg := range Algorithms {
		t.Run(string(alg), func(t *testing.T) {
			key := fmt.Sprintf("exact-%s-%d", alg, time.Now().UnixNano())
			// A long window, so no token refills and no window rolls over mid-test.
			r := Rule{Algorithm: alg, Limit: limit, Window: 24 * time.Hour}
			var allowed atomic.Int64
			var wg sync.WaitGroup
			for i := 0; i < instances; i++ {
				c := redis.NewClient(&redis.Options{Addr: addr, PoolSize: 50})
				defer c.Close()
				l := NewRedis(c, "exact")
				for j := 0; j < perInstance; j++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						res, err := l.Allow(context.Background(), key, r)
						if err != nil {
							t.Error(err)
							return
						}
						if res.Allowed {
							allowed.Add(1)
						}
					}()
				}
			}
			wg.Wait()
			if got := allowed.Load(); got != limit {
				t.Fatalf("%d concurrent requests: allowed %d, want exactly %d", instances*perInstance, got, limit)
			}
		})
	}
}
