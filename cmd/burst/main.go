// Command burst fires concurrent requests to demonstrate rate limiting.
//
//	burst http -url http://localhost/users/1 -n 1000 -c 200 -key demo-free-key
//	    Sends n requests with c in flight and reports status codes and latency.
//
//	burst race -redis 127.0.0.1:6380 -instances 4 -n 1000 -limit 100
//	    Simulates several gateway instances sharing one Redis and compares the
//	    naive GET-then-SET limiter with the atomic Lua limiter.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"gatekeeper/internal/limiter"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: burst http|race [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "http":
		httpBurst(os.Args[2:])
	case "race":
		raceDemo(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q (want http or race)\n", os.Args[1])
		os.Exit(2)
	}
}

func httpBurst(args []string) {
	fs := flag.NewFlagSet("http", flag.ExitOnError)
	target := fs.String("url", "http://localhost/users/1", "URL to hit")
	n := fs.Int("n", 1000, "total requests")
	c := fs.Int("c", 200, "concurrent requests")
	key := fs.String("key", "", "X-API-Key header (empty = anonymous)")
	fs.Parse(args)

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: *c, MaxConnsPerHost: *c},
	}
	var (
		mu        sync.Mutex
		codes     = map[int]int{}
		latencies = make([]time.Duration, 0, *n)
		errs      atomic.Int64
	)
	jobs := make(chan struct{})
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < *c; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				req, _ := http.NewRequest(http.MethodGet, *target, nil)
				if *key != "" {
					req.Header.Set("X-API-Key", *key)
				}
				t0 := time.Now()
				resp, err := client.Do(req)
				d := time.Since(t0)
				if err != nil {
					errs.Add(1)
					continue
				}
				resp.Body.Close()
				mu.Lock()
				codes[resp.StatusCode]++
				latencies = append(latencies, d)
				mu.Unlock()
			}
		}()
	}
	for i := 0; i < *n; i++ {
		jobs <- struct{}{}
	}
	close(jobs)
	wg.Wait()
	elapsed := time.Since(start)

	fmt.Printf("%d requests in %s (%.0f req/s), %d errors\n", *n, elapsed.Round(time.Millisecond), float64(*n)/elapsed.Seconds(), errs.Load())
	statuses := make([]int, 0, len(codes))
	for code := range codes {
		statuses = append(statuses, code)
	}
	sort.Ints(statuses)
	for _, code := range statuses {
		fmt.Printf("  HTTP %d: %d\n", code, codes[code])
	}
	if len(latencies) > 0 {
		slices.Sort(latencies)
		p := func(q float64) time.Duration { return latencies[int(q*float64(len(latencies)-1))] }
		fmt.Printf("latency p50=%s p95=%s p99=%s max=%s\n", p(.5), p(.95), p(.99), latencies[len(latencies)-1])
	}
}

func raceDemo(args []string) {
	fs := flag.NewFlagSet("race", flag.ExitOnError)
	addr := fs.String("redis", "127.0.0.1:6380", "Redis address")
	instances := fs.Int("instances", 4, "simulated gateway instances (separate Redis clients)")
	n := fs.Int("n", 1000, "total concurrent requests")
	limit := fs.Int64("limit", 100, "rate limit")
	fs.Parse(args)

	rule := limiter.Rule{Algorithm: limiter.FixedWindow, Limit: *limit, Window: time.Minute}
	fmt.Printf("%d concurrent requests from %d instances, limit %d per minute\n\n", *n, *instances, *limit)

	run := func(name string, mk func(redis.UniversalClient) limiter.Limiter) {
		key := fmt.Sprintf("race-%d", time.Now().UnixNano())
		var allowed atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := 0; i < *instances; i++ {
			poolSize := min(*n / *instances, 64)
			c := redis.NewClient(&redis.Options{Addr: *addr, PoolSize: poolSize, MinIdleConns: poolSize})
			defer c.Close()
			// Open the connections now, a few at a time, so the burst below
			// measures the race and not a storm of simultaneous dials (which
			// Docker's port forwarding on Windows and macOS can refuse).
			for k := 0; k < poolSize; k += 8 {
				var warm sync.WaitGroup
				for b := 0; b < 8; b++ {
					warm.Add(1)
					go func() { defer warm.Done(); c.Ping(context.Background()) }()
				}
				warm.Wait()
			}
			l := mk(c)
			for j := 0; j < *n / *instances; j++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start // release all goroutines at once
					res, err := l.Allow(context.Background(), key, rule)
					if err != nil {
						fmt.Fprintln(os.Stderr, "error:", err)
						return
					}
					if res.Allowed {
						allowed.Add(1)
					}
				}()
			}
		}
		close(start)
		wg.Wait()
		got := allowed.Load()
		verdict := "correct"
		if got != *limit {
			verdict = fmt.Sprintf("WRONG: %d extra requests got through (%.0f%% over the limit)",
				got-*limit, 100*float64(got-*limit)/float64(*limit))
		}
		fmt.Printf("%-22s allowed %4d  -> %s\n", name, got, verdict)
	}

	run("naive (GET then SET)", func(c redis.UniversalClient) limiter.Limiter {
		return &limiter.NaiveRedisFixedWindow{Client: c, Prefix: "demo"}
	})
	run("atomic Lua script", func(c redis.UniversalClient) limiter.Limiter {
		return limiter.NewRedis(c, "demo")
	})
}
