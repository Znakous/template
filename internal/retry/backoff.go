package retry

import (
	"math"
	"time"
)

func (r *Retryer) backoffWithRandom(retryIndex int, random float64) time.Duration {
	if retryIndex < 0 {
		retryIndex = 0
	}
	delay := float64(r.config.Initial) * math.Pow(r.config.Multiplier, float64(retryIndex))

	if math.IsNaN(random) || random < 0 {
		random = 0
	} else if random >= 1 {
		random = math.Nextafter(1, 0)
	}
	factor := 1 + (2*random-1)*r.config.Jitter
	delay *= factor
	if delay > float64(r.config.Max) {
		delay = float64(r.config.Max)
	}
	if delay < 0 {
		delay = 0
	}
	return time.Duration(delay)
}

func (r *Retryer) Delay(retryIndex int) time.Duration {
	return r.backoff(retryIndex)
}

func (r *Retryer) MaxElapsed(attemptTimeout time.Duration) time.Duration {
	const maxDuration = time.Duration(1<<63 - 1)
	total := time.Duration(0)
	for attempt := 0; attempt < r.config.MaxAttempts; attempt++ {
		if attemptTimeout > maxDuration-total {
			return maxDuration
		}
		total += attemptTimeout
		if attempt+1 == r.config.MaxAttempts {
			continue
		}
		delay := r.backoffWithRandom(attempt, 1)
		if delay > maxDuration-total {
			return maxDuration
		}
		total += delay
	}
	return total
}
