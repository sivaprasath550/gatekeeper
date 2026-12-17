package limiter

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// FailureMode says what to do with requests while the primary (Redis) is down.
type FailureMode string

const (
	// FailLocal falls back to per-instance in-memory limiting. Limits are
	// still enforced, but each instance counts separately, so the effective
	// limit is multiplied by the number of instances during the outage.
	FailLocal FailureMode = "local"
	// FailOpen allows every request. Best availability, no protection.
	FailOpen FailureMode = "open"
	// FailClosed rejects every request. Best protection, total outage.
	FailClosed FailureMode = "closed"
)

// ParseFailureMode validates a failure mode name.
func ParseFailureMode(s string) (FailureMode, error) {
	switch m := FailureMode(s); m {
	case FailLocal, FailOpen, FailClosed:
		return m, nil
	case "":
		return FailLocal, nil
	}
	return "", fmt.Errorf("unknown failure mode %q (want local, open or closed)", s)
}

// BreakerState is the circuit breaker state.
type BreakerState int

const (
	// BreakerClosed: primary healthy, all calls go to it.
	BreakerClosed BreakerState = iota
	// BreakerOpen: primary failing, calls skip it until the cooldown ends.
	BreakerOpen
	// BreakerHalfOpen: cooldown over, one probe call is testing the primary.
	BreakerHalfOpen
)

func (s BreakerState) String() string {
	return [...]string{"closed", "open", "half_open"}[s]
}

// Failover wraps a primary limiter with a circuit breaker. After Threshold
// consecutive errors it stops calling the primary for Cooldown, so a dead
// Redis costs nothing per request instead of a timeout per request, and
// handles requests according to Mode in the meantime.
type Failover struct {
	Primary   Limiter
	Fallback  Limiter // used in FailLocal mode
	Mode      FailureMode
	Threshold int
	Cooldown  time.Duration
	// MinOutage is how long failures must persist, with no success in between,
	// before the breaker opens. Under concurrency one brief stall fails every
	// in-flight call at once, so a failure count alone mistakes it for an outage.
	MinOutage time.Duration
	// Timeout bounds each call to the primary. Zero means no limit.
	Timeout time.Duration
	// OnStateChange, if set, is called on every transition, in order, with the
	// primary's error when one caused it. It runs under the breaker's lock, so
	// it must be quick and must not call back into the Failover.
	OnStateChange func(BreakerState, error)
	// OnDegraded, if set, is called for every request decided without the
	// primary, with the reason: "error" (this call failed) or "breaker_open".
	OnDegraded func(reason string)
	// Now replaces time.Now, for tests.
	Now func() time.Time

	mu        sync.Mutex
	state     BreakerState
	failures  int
	firstFail time.Time // start of the current run of failures
	openUntil time.Time
	gen       uint64 // incremented on every transition
}

// State returns the breaker's current state.
func (f *Failover) State() BreakerState {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state
}

func (f *Failover) now() time.Time {
	if f.Now != nil {
		return f.Now()
	}
	return time.Now()
}

// Allow implements Limiter. It never returns the primary's error: failures
// are absorbed and handled by Mode. Use State to observe degradation.
func (f *Failover) Allow(ctx context.Context, key string, r Rule) (Result, error) {
	if err := r.Validate(); err != nil {
		return Result{}, err
	}
	gen, ok := f.acquire()
	if !ok {
		return f.degraded(ctx, key, r, "breaker_open")
	}
	res, err := f.callPrimary(ctx, key, r)
	f.record(gen, err)
	if err != nil {
		// Note: on a timeout the script may still have run in Redis, so in
		// FailLocal mode this request can be counted twice (once remotely,
		// once locally). Tune redis.timeout so this stays rare.
		return f.degraded(ctx, key, r, "error")
	}
	return res, nil
}

// callPrimary bounds the whole call, including dialing and DNS, by Timeout.
// It detaches from the request's cancellation so that a client hanging up is
// not mistaken for the primary failing.
func (f *Failover) callPrimary(ctx context.Context, key string, r Rule) (Result, error) {
	ctx = context.WithoutCancel(ctx)
	if f.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, f.Timeout)
		defer cancel()
	}
	return f.Primary.Allow(ctx, key, r)
}

// acquire reports whether this call may use the primary. The returned
// generation identifies the breaker state the call started in.
func (f *Failover) acquire() (gen uint64, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch f.state {
	case BreakerClosed:
		return f.gen, true
	case BreakerOpen:
		if f.now().Before(f.openUntil) {
			return 0, false
		}
		// Cooldown over: this one call probes the primary.
		f.transition(BreakerHalfOpen, nil)
		return f.gen, true
	default: // half-open: the probe is already in flight
		return 0, false
	}
}

// record feeds a call's outcome to the breaker. Outcomes of calls that began
// before the last transition are ignored: otherwise a slow success from
// before the breaker opened would close it again without any cooldown.
func (f *Failover) record(gen uint64, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if gen != f.gen {
		return
	}
	if err == nil {
		f.failures = 0
		if f.state == BreakerHalfOpen {
			f.transition(BreakerClosed, nil)
		}
		return
	}
	if f.failures == 0 {
		f.firstFail = f.now()
	}
	f.failures++
	threshold := f.Threshold
	if threshold <= 0 {
		threshold = 5
	}
	outage := f.failures >= threshold && f.now().Sub(f.firstFail) >= f.MinOutage
	if f.state == BreakerHalfOpen || outage {
		cooldown := f.Cooldown
		if cooldown <= 0 {
			cooldown = 5 * time.Second
		}
		f.openUntil = f.now().Add(cooldown)
		f.transition(BreakerOpen, err)
	}
}

// transition changes state. The caller holds f.mu, which also keeps
// OnStateChange calls in order.
func (f *Failover) transition(s BreakerState, err error) {
	f.state, f.failures = s, 0
	f.gen++
	f.notify(s, err)
}

func (f *Failover) notify(s BreakerState, err error) {
	if f.OnStateChange != nil {
		f.OnStateChange(s, err)
	}
}

func (f *Failover) degraded(ctx context.Context, key string, r Rule, reason string) (Result, error) {
	if f.OnDegraded != nil {
		f.OnDegraded(reason)
	}
	switch f.Mode {
	case FailOpen:
		return Result{Allowed: true, Limit: r.Limit, Remaining: r.Limit}, nil
	case FailClosed:
		return Result{Allowed: false, Limit: r.Limit, RetryAfter: time.Second, ResetAfter: time.Second}, nil
	default:
		if f.Fallback == nil {
			return Result{Allowed: true, Limit: r.Limit, Remaining: r.Limit}, nil
		}
		return f.Fallback.Allow(ctx, key, r)
	}
}
