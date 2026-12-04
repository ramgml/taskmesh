package main

import (
	"testing"
	"time"
)

func TestHumanDuration(t *testing.T) {
	cases := map[time.Duration]string{
		30 * time.Second:  "30s",
		5 * time.Minute:   "5m",
		90 * time.Minute:  "1h30m",
		50 * time.Hour:    "2d",
		-45 * time.Second: "45s",
	}
	for input, want := range cases {
		if got := humanDuration(input); got != want {
			t.Fatalf("humanDuration(%s) = %q, want %q", input, got, want)
		}
	}
}
