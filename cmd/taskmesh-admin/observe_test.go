package main

import (
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/domain"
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

func TestParseReviewPolicy(t *testing.T) {
	cases := []struct {
		name    string
		value   string
		want    domain.ReviewPolicy
		wantErr bool
	}{
		{name: "unset keeps the service default", value: "", want: ""},
		{name: "none", value: "none", want: domain.ReviewPolicyNone},
		{name: "required", value: "required", want: domain.ReviewPolicyRequired},
		{name: "unknown", value: "maybe", wantErr: true},
		{name: "whitespace is not trimmed", value: " required", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseReviewPolicy(tc.value)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseReviewPolicy(%q) must fail", tc.value)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseReviewPolicy(%q): %v", tc.value, err)
			}
			if got != tc.want {
				t.Fatalf("parseReviewPolicy(%q) = %q, want %q", tc.value, got, tc.want)
			}
		})
	}
}
