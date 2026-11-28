package delivery

import (
	"math/rand/v2"
	"time"
)

func FullJitter(attempt int, base, maximum time.Duration, random func() float64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if base <= 0 {
		return 0
	}
	if maximum < base {
		maximum = base
	}
	delay := base
	for i := 1; i < attempt && delay < maximum; i++ {
		if delay > maximum/2 {
			delay = maximum
			break
		}
		delay *= 2
	}
	if delay > maximum {
		delay = maximum
	}
	if random == nil {
		random = defaultRandom
	}
	fraction := random()
	if fraction <= 0 {
		return 0
	}
	if fraction >= 1 {
		return delay
	}
	return time.Duration(float64(delay) * fraction)
}

func defaultRandom() float64 {
	return rand.Float64()
}
