package amqp

import (
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	const base, max = time.Second, 30 * time.Second
	none := func() float64 { return 0 }       // no jitter: the full delay
	most := func() float64 { return 0.99999 } // the most jitter: about half

	tests := []struct {
		attempt int
		rnd     func() float64
		want    time.Duration
	}{
		{0, none, 1 * time.Second},
		{1, none, 2 * time.Second},
		{2, none, 4 * time.Second},
		{4, none, 16 * time.Second},
		{5, none, 30 * time.Second}, // 32 s, capped
		{50, none, 30 * time.Second},
		{1000000, none, 30 * time.Second}, // no overflow, and it returns quickly
		{3, most, 4 * time.Second},        // 8 s halved
	}
	for _, tt := range tests {
		got := Backoff(tt.attempt, base, max, tt.rnd)
		if diff := got - tt.want; diff < -time.Millisecond || diff > time.Millisecond {
			t.Errorf("Backoff(%d) = %v, want about %v", tt.attempt, got, tt.want)
		}
	}
}
