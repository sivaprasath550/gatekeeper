package limiter

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type flaky struct {
	mu    sync.Mutex
	fail  bool
	calls int
}

func (f *flaky) Allow(_ context.Context, _ string, r Rule) (Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.fail {
		return Result{}, errors.New("connection refused")
	}
	return Result{Allowed: true, Limit: r.Limit, Remaining: 42}, nil
}

func TestFailoverModes(t *testing.T) {
	r := Rule{Algorithm: FixedWindow, Limit: 1, Window: time.Minute}
	cases := []struct {
		mode        FailureMode
		wantAllowed []bool // two calls while the primary is down
	}{
		{FailOpen, []bool{true, true}},
		{FailClosed, []bool{false, false}},
		{FailLocal, []bool{true, false}}, // local limit of 1 still enforced
	}
	for _, c := range cases {
		t.Run(string(c.mode), func(t *testing.T) {
			mem := NewMemory()
			defer mem.Close()
			f := &Failover{Primary: &flaky{fail: true}, Fallback: mem, Mode: c.mode, Threshold: 3}
			for i, want := range c.wantAllowed {
				res, err := f.Allow(context.Background(), "k", r)
				if err != nil {
					t.Fatalf("error leaked: %v", err)
				}
				if res.Allowed != want {
					t.Fatalf("call %d allowed=%v, want %v", i, res.Allowed, want)
				}
			}
		})
	}
}

func TestBreakerOpensAndRecovers(t *testing.T) {
	now := epoch
	primary := &flaky{fail: true}
	var states []BreakerState
	var mu sync.Mutex
	f := &Failover{
		Primary: primary, Mode: FailOpen, Threshold: 3, Cooldown: 10 * time.Second,
		Now:           func() time.Time { return now },
		OnStateChange: func(s BreakerState, _ error) { mu.Lock(); states = append(states, s); mu.Unlock() },
	}
	r := Rule{Algorithm: FixedWindow, Limit: 1, Window: time.Minute}
	call := func() { f.Allow(context.Background(), "k", r) }

	for i := 0; i < 10; i++ {
		call()
	}
	if primary.calls != 3 {
		t.Fatalf("primary called %d times, want 3 (breaker should open after threshold)", primary.calls)
	}
	if f.State() != BreakerOpen {
		t.Fatalf("state %s, want open", f.State())
	}

	// After the cooldown one probe goes through; it fails, so stay open.
	now = now.Add(11 * time.Second)
	call()
	call()
	if primary.calls != 4 || f.State() != BreakerOpen {
		t.Fatalf("calls=%d state=%s after failed probe", primary.calls, f.State())
	}

	// Primary recovers; the next probe closes the breaker.
	primary.fail = false
	now = now.Add(11 * time.Second)
	call()
	if f.State() != BreakerClosed {
		t.Fatalf("state %s, want closed after successful probe", f.State())
	}
	call()
	if primary.calls != 6 {
		t.Fatalf("primary calls %d, want 6", primary.calls)
	}
}

// primaryFunc adapts a function to the Limiter interface.
type primaryFunc func(ctx context.Context) error

func (p primaryFunc) Allow(ctx context.Context, _ string, _ Rule) (Result, error) {
	err := p(ctx)
	return Result{Allowed: err == nil}, err
}

var anyRule = Rule{Algorithm: FixedWindow, Limit: 1, Window: time.Minute}

// A call that began before the breaker opened and succeeds afterwards must
// not close it: only the probe may, after the cooldown.
func TestLateSuccessDoesNotCloseBreaker(t *testing.T) {
	type slowKey struct{}
	started, release := make(chan struct{}), make(chan struct{})
	f := &Failover{Mode: FailOpen, Threshold: 2, Cooldown: time.Hour,
		Primary: primaryFunc(func(ctx context.Context) error {
			if ctx.Value(slowKey{}) != nil {
				close(started)
				<-release
				return nil
			}
			return errors.New("down")
		})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.Allow(context.WithValue(context.Background(), slowKey{}, true), "k", anyRule)
	}()
	<-started
	f.Allow(context.Background(), "k", anyRule)
	f.Allow(context.Background(), "k", anyRule)
	if f.State() != BreakerOpen {
		t.Fatalf("state %s, want open", f.State())
	}
	close(release)
	<-done
	if f.State() != BreakerOpen {
		t.Fatalf("late success moved the breaker to %s", f.State())
	}
}

func TestSlowPrimaryIsBounded(t *testing.T) {
	f := &Failover{Mode: FailOpen, Timeout: 20 * time.Millisecond,
		Primary: primaryFunc(func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(5 * time.Second):
				return nil
			}
		})}
	start := time.Now()
	res, err := f.Allow(context.Background(), "k", anyRule)
	if err != nil || !res.Allowed {
		t.Fatalf("got %+v, %v", res, err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("took %s, want about the 20ms timeout", d)
	}
}

func TestClientDisconnectDoesNotTripBreaker(t *testing.T) {
	f := &Failover{Mode: FailOpen, Threshold: 1,
		Primary: primaryFunc(func(ctx context.Context) error { return ctx.Err() })}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.Allow(ctx, "k", anyRule)
	if f.State() != BreakerClosed {
		t.Fatalf("client disconnect moved the breaker to %s", f.State())
	}
}

// A brief stall that fails many concurrent calls is not an outage; failures
// that persist past MinOutage are.
func TestBriefStallDoesNotOpenBreaker(t *testing.T) {
	now := epoch
	primary := &flaky{fail: true}
	f := &Failover{Primary: primary, Mode: FailOpen, Threshold: 3,
		MinOutage: 500 * time.Millisecond, Now: func() time.Time { return now }}
	call := func() { f.Allow(context.Background(), "k", anyRule) }
	for i := 0; i < 100; i++ {
		call()
	}
	if f.State() != BreakerClosed {
		t.Fatal("a momentary stall opened the breaker")
	}
	primary.fail = false
	call() // a success ends the run of failures
	primary.fail = true
	now = now.Add(time.Second)
	call()
	if f.State() != BreakerClosed {
		t.Fatal("the earlier stall was still being counted after a success")
	}
	now = now.Add(600 * time.Millisecond)
	call()
	call()
	if f.State() != BreakerOpen {
		t.Fatal("persistent failures did not open the breaker")
	}
}
