// Package ratelimit implements the request rate limit of the API.
//
// The limiter is a token bucket per identity: the bucket refills with the
// configured rate and holds at most the configured burst.
//
// Idle buckets are evicted opportunistically from Allow. A bucket is removed
// only after it stayed idle long enough to refill completely, so the eviction
// is behaviourally identical to keeping a full bucket and never grants a fresh
// burst earlier than the configured rate allows.
//
// The limiter protects the server from a runaway client. It is not part of
// the ownership protocol: the correctness of a claim never depends on it,
// therefore an in-memory limiter is sufficient and a restart only resets the
// counters.
package ratelimit

import (
	"sync"
	"time"
)

// Limiter is a token bucket limiter.
type Limiter struct {
	// rate is the number of tokens per minute.
	rate int
	// burst is the largest number of tokens of a bucket.
	burst int
	// idleTTL is the minimal inactivity after which a bucket is guaranteed to
	// be fully refilled, therefore the minimal inactivity that makes its
	// removal behaviourally equivalent to keeping it.
	idleTTL time.Duration
	// now returns the current time. Tests replace it with a controlled clock.
	now func() time.Time

	mutex   sync.Mutex
	buckets map[string]*bucket
	// nextSweep is the earliest moment of the next opportunistic sweep.
	nextSweep time.Time
}

// bucket is the state of one identity.
type bucket struct {
	// tokens is the current number of tokens.
	tokens float64
	// updated is the moment of the last refill.
	updated time.Time
}

// New creates a limiter.
//
// A rate of zero disables the limiter.
func New(ratePerMinute, burst int) *Limiter {
	if ratePerMinute <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = ratePerMinute
	}
	return &Limiter{
		rate:    ratePerMinute,
		burst:   burst,
		idleTTL: idleTTL(ratePerMinute, burst),
		now:     time.Now,
		buckets: make(map[string]*bucket),
	}
}

// idleTTL returns the minimal inactivity after which a bucket is guaranteed to
// be fully refilled.
//
// Tokens never go below zero, so a bucket that is idle for burst/rate minutes
// has refilled to the burst even if it was empty. A shorter threshold would
// evict partially refilled buckets and hand out a fresh burst early.
func idleTTL(ratePerMinute, burst int) time.Duration {
	ttl := time.Duration(float64(burst) / float64(ratePerMinute) * float64(time.Minute))
	if ttl < time.Millisecond {
		// A sub-millisecond threshold only occurs for extreme configurations.
		// The floor is safe: a longer threshold delays eviction, it never
		// evicts a bucket that is not yet full.
		ttl = time.Millisecond
	}
	return ttl
}

// Allow reports whether a request of the identity may proceed.
//
// The returned delay tells the client when the next request is possible.
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	if l == nil {
		return true, 0
	}

	now := l.now()

	l.mutex.Lock()
	defer l.mutex.Unlock()

	l.sweepLocked(now)

	state, ok := l.buckets[key]
	if !ok {
		state = &bucket{tokens: float64(l.burst), updated: now}
		l.buckets[key] = state
	}

	// The bucket refills with the configured rate.
	elapsed := now.Sub(state.updated)
	if elapsed > 0 {
		state.tokens += elapsed.Minutes() * float64(l.rate)
		if state.tokens > float64(l.burst) {
			state.tokens = float64(l.burst)
		}
		state.updated = now
	}

	if state.tokens < 1 {
		deficit := 1 - state.tokens
		wait := time.Duration(deficit / float64(l.rate) * float64(time.Minute))
		return false, wait
	}
	state.tokens--
	return true, 0
}

// sweepLocked removes buckets that stayed idle long enough to refill fully.
//
// It runs from Allow at most once per idleTTL, so the limiter needs neither a
// background goroutine nor a timer, and the buckets map stays bounded by the
// identities seen during roughly the last two idleTTL.
func (l *Limiter) sweepLocked(now time.Time) {
	if l.nextSweep.IsZero() {
		l.nextSweep = now.Add(l.idleTTL)
		return
	}
	if now.Before(l.nextSweep) {
		return
	}
	l.nextSweep = now.Add(l.idleTTL)
	for key, state := range l.buckets {
		// A bucket that has been idle for at least idleTTL has refilled to the
		// burst, because tokens are never negative. Deleting it now is the same
		// as keeping it: the next request creates a full bucket either way.
		if now.Sub(state.updated) >= l.idleTTL {
			delete(l.buckets, key)
		}
	}
}

// Forget removes the bucket of an identity.
func (l *Limiter) Forget(key string) {
	if l == nil {
		return
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.buckets, key)
}
