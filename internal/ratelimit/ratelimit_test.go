package ratelimit

import (
	"testing"
	"time"
)

func TestLimiterAllowsTheBurst(t *testing.T) {
	limiter := New(60, 3)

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
	limiter := New(60, 1)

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
	limiter := New(6000, 1)

	if allowed, _ := limiter.Allow("agent"); !allowed {
		t.Fatal("the first request must be allowed")
	}
	if allowed, _ := limiter.Allow("agent"); allowed {
		t.Fatal("the second request must be rejected")
	}

	time.Sleep(20 * time.Millisecond)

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
