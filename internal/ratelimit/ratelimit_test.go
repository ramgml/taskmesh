package ratelimit

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a controlled clock: time moves only when Advance is called.
type fakeClock struct {
	mutex sync.Mutex
	now   time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.now = c.now.Add(d)
}

// newTestLimiter creates a limiter driven by a controlled clock.
func newTestLimiter(t *testing.T, rate, burst int) (*Limiter, *fakeClock) {
	t.Helper()
	clock := newFakeClock()
	limiter := New(rate, burst)
	if limiter == nil {
		t.Fatalf("New(%d, %d) returned nil", rate, burst)
	}
	limiter.now = clock.Now
	return limiter, clock
}

func (l *Limiter) bucketCount() int {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return len(l.buckets)
}

func (l *Limiter) hasBucket(key string) bool {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	_, ok := l.buckets[key]
	return ok
}

func (l *Limiter) bucketState(key string) (bucket, bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	state, ok := l.buckets[key]
	if !ok {
		return bucket{}, false
	}
	return *state, true
}

func TestLimiterAllowsTheBurst(t *testing.T) {
	limiter, _ := newTestLimiter(t, 60, 3)

	for i := 0; i < 3; i++ {
		allowed, _ := limiter.Allow("agent")
		if !allowed {
			t.Fatalf("the request %d must be allowed", i)
		}
	}

	allowed, retryAfter := limiter.Allow("agent")
	if allowed {
		t.Fatal("the fourth request must be rejected")
	}
	if retryAfter <= 0 {
		t.Fatalf("retry after = %v", retryAfter)
	}
}

func TestLimiterSeparatesIdentities(t *testing.T) {
	limiter, _ := newTestLimiter(t, 60, 1)

	if allowed, _ := limiter.Allow("first"); !allowed {
		t.Fatal("the first request must be allowed")
	}
	if allowed, _ := limiter.Allow("first"); allowed {
		t.Fatal("the second request must be rejected")
	}
	if allowed, _ := limiter.Allow("second"); !allowed {
		t.Fatal("the other identity must be allowed")
	}
}

func TestLimiterRefills(t *testing.T) {
	limiter, clock := newTestLimiter(t, 6000, 1)

	if allowed, _ := limiter.Allow("agent"); !allowed {
		t.Fatal("the first request must be allowed")
	}
	if allowed, _ := limiter.Allow("agent"); allowed {
		t.Fatal("the second request must be rejected")
	}

	clock.Advance(20 * time.Millisecond)

	if allowed, _ := limiter.Allow("agent"); !allowed {
		t.Fatal("the bucket must refill")
	}
}

func TestDisabledLimiterAllowsEverything(t *testing.T) {
	var limiter *Limiter

	if allowed, _ := limiter.Allow("agent"); !allowed {
		t.Fatal("a disabled limiter must allow everything")
	}
	limiter.Forget("agent")
}

func TestIdleTTLCoversFullRefill(t *testing.T) {
	limiter, _ := newTestLimiter(t, 60, 60)
	if want := time.Minute; limiter.idleTTL != want {
		t.Fatalf("idleTTL = %v, want %v", limiter.idleTTL, want)
	}

	// burst/rate = 120/60 = 2 minutes.
	limiter, _ = newTestLimiter(t, 60, 120)
	if want := 2 * time.Minute; limiter.idleTTL != want {
		t.Fatalf("idleTTL = %v, want %v", limiter.idleTTL, want)
	}
}

func TestLimiterSweepsThousandsOfExpiredIdentities(t *testing.T) {
	limiter, clock := newTestLimiter(t, 60, 60) // idleTTL = 1 minute

	const identities = 5000
	for i := 0; i < identities; i++ {
		if allowed, _ := limiter.Allow(fmt.Sprintf("agent-%04d", i)); !allowed {
			t.Fatalf("the first request of agent %d must be allowed", i)
		}
	}
	if got := limiter.bucketCount(); got != identities {
		t.Fatalf("buckets before the sweep = %d, want %d", got, identities)
	}

	// Time passing alone must not remove anything: the sweep is not a
	// background goroutine and does not run without a request.
	clock.Advance(10 * limiter.idleTTL)
	if got := limiter.bucketCount(); got != identities {
		t.Fatalf("buckets evicted without a request = %d, want %d", got, identities)
	}

	// The first request after the idle period sweeps every expired identity.
	if allowed, _ := limiter.Allow("trigger"); !allowed {
		t.Fatal("the trigger request must be allowed")
	}
	if got := limiter.bucketCount(); got != 1 {
		t.Fatalf("buckets after the sweep = %d, want 1", got)
	}
	if !limiter.hasBucket("trigger") {
		t.Fatal("the sweeping identity must keep its bucket")
	}
}

func TestLimiterSweepKeepsBucketsThatAreNotRefilled(t *testing.T) {
	// burst/rate = 120/60 = 2 minutes of inactivity for a full refill.
	limiter, clock := newTestLimiter(t, 60, 120)

	// Drain "exhausted" completely at t0; it is full again at t0+2m and may be
	// evicted then.
	for i := 0; i < 120; i++ {
		if allowed, _ := limiter.Allow("exhausted"); !allowed {
			t.Fatalf("request %d of exhausted must be allowed", i)
		}
	}

	// "partial" is drained one minute later, so at the sweep moment it has
	// refilled only half of its burst.
	clock.Advance(time.Minute)
	for i := 0; i < 120; i++ {
		if allowed, _ := limiter.Allow("partial"); !allowed {
			t.Fatalf("request %d of partial must be allowed", i)
		}
	}

	clock.Advance(time.Minute)
	if allowed, _ := limiter.Allow("sweep"); !allowed {
		t.Fatal("the sweep trigger must be allowed")
	}

	if limiter.hasBucket("exhausted") {
		t.Fatal("a fully refilled idle bucket must be removed")
	}
	state, ok := limiter.bucketState("partial")
	if !ok {
		t.Fatal("a bucket that is not fully refilled must be kept")
	}
	if state.tokens != 0 {
		t.Fatalf("kept tokens = %v, want 0 before the next request", state.tokens)
	}

	// The kept bucket must keep its state: only the one minute of refill (60
	// tokens) is available, no free burst.
	for i := 0; i < 60; i++ {
		if allowed, _ := limiter.Allow("partial"); !allowed {
			t.Fatalf("request %d must use the preserved tokens", i)
		}
	}
	if allowed, _ := limiter.Allow("partial"); allowed {
		t.Fatal("eviction must not grant a new burst")
	}
}

func TestLimiterDoesNotEvictBeforeFullRefill(t *testing.T) {
	// burst/rate = 1/60 minutes = 1 second of inactivity.
	limiter, clock := newTestLimiter(t, 60, 1)

	if allowed, _ := limiter.Allow("agent"); !allowed {
		t.Fatal("the first request must be allowed")
	}
	if allowed, _ := limiter.Allow("agent"); allowed {
		t.Fatal("the bucket must be exhausted")
	}

	clock.Advance(999 * time.Millisecond)

	// Force a sweep attempt before its schedule to check the eligibility rule
	// itself rather than only the sweep interval. Recreating the bucket here
	// would hand out a full burst one millisecond early.
	limiter.mutex.Lock()
	limiter.nextSweep = clock.Now()
	limiter.mutex.Unlock()

	allowed, retryAfter := limiter.Allow("agent")
	if allowed {
		t.Fatal("a partially refilled bucket must not be evicted into a fresh burst")
	}
	if retryAfter <= 0 {
		t.Fatalf("retry after = %v", retryAfter)
	}
	if !limiter.hasBucket("agent") {
		t.Fatal("the partially refilled bucket must be kept")
	}

	clock.Advance(2 * time.Millisecond)
	if allowed, _ := limiter.Allow("agent"); !allowed {
		t.Fatal("the bucket must refill fully once the idle TTL elapsed")
	}
}

func TestLimiterCleanupPreservesBehaviour(t *testing.T) {
	// Two limiters get the same request sequence: one sweeps, the other one
	// never becomes eligible for eviction. Every decision and Retry-After must
	// match.
	withCleanup, clockA := newTestLimiter(t, 60, 3) // idleTTL = 3 seconds
	withoutCleanup, clockB := newTestLimiter(t, 60, 3)
	withoutCleanup.idleTTL = 1000 * time.Hour

	keys := []string{"alpha", "beta", "gamma"}
	steps := []time.Duration{
		0,
		500 * time.Millisecond,
		2 * time.Second,
		3 * time.Second,
		time.Second,
		10 * time.Second,
		time.Millisecond,
		30 * time.Second,
		2 * time.Minute,
		3 * time.Second,
		1 * time.Millisecond,
		5 * time.Minute,
	}
	for step, delay := range steps {
		clockA.Advance(delay)
		clockB.Advance(delay)
		for i := 0; i < 7; i++ {
			key := keys[(step+i)%len(keys)]
			allowedA, retryA := withCleanup.Allow(key)
			allowedB, retryB := withoutCleanup.Allow(key)
			// A nanosecond-scale tolerance absorbs floating point rounding of
			// the same arithmetic; it does not hide a behavioural difference.
			delta := retryA - retryB
			if delta < 0 {
				delta = -delta
			}
			if allowedA != allowedB || delta > time.Microsecond {
				t.Fatalf("step %d request %d key %q: with cleanup = (%v, %v), without cleanup = (%v, %v)",
					step, i, key, allowedA, retryA, allowedB, retryB)
			}
		}
	}

	// The sweeping limiter must actually have evicted something.
	if got := withCleanup.bucketCount(); got != len(keys) {
		t.Fatalf("buckets with cleanup = %d, want %d", got, len(keys))
	}
}

func TestLimiterConcurrentAllowWithSweeps(t *testing.T) {
	limiter := New(60, 60)
	start := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	var offset atomic.Int64
	limiter.now = func() time.Time {
		return start.Add(time.Duration(offset.Load()))
	}

	var group sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for i := 0; i < 2000; i++ {
				limiter.Allow(fmt.Sprintf("agent-%d", i%64))
				if i%250 == 0 {
					offset.Add(int64(limiter.idleTTL))
				}
			}
		}()
	}
	group.Wait()

	if got := limiter.bucketCount(); got > 64 {
		t.Fatalf("buckets grew to %d, want at most 64", got)
	}
}

func TestLimiterStartsNoBackgroundGoroutines(t *testing.T) {
	clock := newFakeClock()
	for i := 0; i < 20; i++ {
		limiter := New(60, 60)
		limiter.now = clock.Now
		for j := 0; j < 100; j++ {
			limiter.Allow(fmt.Sprintf("agent-%d", j))
		}
		clock.Advance(2 * limiter.idleTTL)
		limiter.Allow("trigger")
	}

	buffer := make([]byte, 1<<20)
	n := runtime.Stack(buffer, true)
	for _, goroutine := range strings.Split(string(buffer[:n]), "\n\n") {
		// The current test goroutine lives in this package by construction.
		if strings.Contains(goroutine, "TestLimiterStartsNoBackgroundGoroutines") {
			continue
		}
		if strings.Contains(goroutine, "internal/ratelimit.") {
			t.Fatalf("the limiter must not start goroutines, found:\n%s", goroutine)
		}
	}
}
