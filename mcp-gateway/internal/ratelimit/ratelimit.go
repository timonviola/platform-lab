// Package ratelimit implements a per-scope, per-subject token-bucket rate
// limiter. Budgets are requests/minute per scope (see config.RateLimitsPerMinute).
package ratelimit

import (
	"sync"

	"golang.org/x/time/rate"
)

// Limiter holds one token bucket per (subject, scope) pair, each refilling
// continuously at capacity/60 tokens/sec with a burst equal to capacity.
type Limiter struct {
	mu      sync.Mutex
	buckets map[string]*rate.Limiter
	limits  map[string]int // scope -> requests/minute
}

// New builds a Limiter from a scope -> requests/minute map (see internal/config).
func New(limitsPerMinute map[string]int) *Limiter {
	limits := make(map[string]int, len(limitsPerMinute))
	for k, v := range limitsPerMinute {
		limits[k] = v
	}
	return &Limiter{
		buckets: make(map[string]*rate.Limiter),
		limits:  limits,
	}
}

func key(subject, scope string) string {
	return subject + "\x00" + scope
}

// Allow reports whether the (subject, scope) bucket has a token available,
// consuming it if so. Scopes with no configured limit are always allowed.
func (l *Limiter) Allow(subject, scope string) bool {
	capacity, ok := l.limits[scope]
	if !ok || capacity <= 0 {
		return true
	}

	l.mu.Lock()
	b, ok := l.buckets[key(subject, scope)]
	if !ok {
		// refill rate = capacity per 60 seconds; burst = capacity (full bucket to start)
		b = rate.NewLimiter(rate.Limit(float64(capacity)/60.0), capacity)
		l.buckets[key(subject, scope)] = b
	}
	l.mu.Unlock()

	return b.Allow()
}
