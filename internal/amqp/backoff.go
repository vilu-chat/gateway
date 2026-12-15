package amqp

import "time"

// Backoff is how long to wait before reconnect attempt number attempt (0 for the first retry): base doubled
// each time, capped at max, then reduced by a random 0 to 50 percent so that gateways that lost the broker
// together do not all come back at the same moment. rnd returns a number in [0, 1).
func Backoff(attempt int, base, max time.Duration, rnd func() float64) time.Duration {
	delay := base
	for i := 0; i < attempt && delay < max; i++ {
		delay *= 2
	}
	if delay > max {
		delay = max
	}
	return time.Duration(float64(delay) * (1 - rnd()/2))
}
