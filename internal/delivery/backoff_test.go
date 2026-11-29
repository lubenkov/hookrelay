package delivery

import (
	"testing"
	"time"
)

func TestFullJitterBounds(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		attempt int
		random  float64
		want    time.Duration
	}{
		{name: "zero attempt normalizes to first", attempt: 0, random: 1, want: time.Second},
		{name: "zero random", attempt: 1, random: 0, want: 0},
		{name: "half jitter", attempt: 1, random: 0.5, want: 500 * time.Millisecond},
		{name: "full jitter", attempt: 2, random: 1, want: 2 * time.Second},
		{name: "cap", attempt: 20, random: 1, want: 8 * time.Second},
		{name: "huge attempt", attempt: 1000, random: 0.5, want: 4 * time.Second},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got := FullJitter(test.attempt, time.Second, 8*time.Second, func() float64 { return test.random })
			if got != test.want {
				t.Fatalf("want %s, got %s", test.want, got)
			}
		})
	}
}
