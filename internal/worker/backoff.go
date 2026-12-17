package worker

import (
	"math/rand/v2"
	"time"
)

// Backoff returns how long to wait after the nth failed attempt (n starts at 1).
// The wait doubles each time up to limit. Half of it is random, so that many
// deliveries that failed together do not all come back at the same moment and
// knock the endpoint over again.
func Backoff(n int, base, limit time.Duration) time.Duration {
	d := limit
	if shift := n - 1; shift < 32 && base<<shift < limit && base<<shift > 0 {
		d = base << shift
	}
	return d/2 + rand.N(d/2+1)
}
