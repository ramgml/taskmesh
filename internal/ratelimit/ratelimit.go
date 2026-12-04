// Package ratelimit implements the request rate limit of the API.
//
// The limiter is a token bucket per identity: the bucket refills with the
// configured rate and holds at most the configured burst.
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

	mutex   sync.Mutex
	buckets map[string]*bucket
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
		buckets: make(map[string]*bucket),
	}
}

// Allow reports whether a request of the identity may proceed.
//
// The returned delay tells the client when the next request is possible.
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	if l == nil {
		return true, 0
	}

	now := time.Now()

	l.mutex.Lock()
	defer l.mutex.Unlock()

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

// Forget removes the bucket of an identity.
func (l *Limiter) Forget(key string) {
	if l == nil {
		return
	}
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.buckets, key)
}
