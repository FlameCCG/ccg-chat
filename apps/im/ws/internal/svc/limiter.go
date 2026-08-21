package svc

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

type keyedLimiter struct {
	mu      sync.Mutex
	entries map[string]*limiterEntry
	rate    rate.Limit
	burst   int
}

type limiterEntry struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

func newKeyedLimiter(eventsPerSecond rate.Limit, burst int) *keyedLimiter {
	return &keyedLimiter{entries: make(map[string]*limiterEntry), rate: eventsPerSecond, burst: burst}
}

func (l *keyedLimiter) Allow(key string) bool {
	if key == "" {
		return false
	}
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	entry := l.entries[key]
	if entry == nil {
		entry = &limiterEntry{limiter: rate.NewLimiter(l.rate, l.burst)}
		l.entries[key] = entry
	}
	entry.lastSeen = now
	if len(l.entries) > 100_000 {
		cutoff := now.Add(-10 * time.Minute)
		for entryKey, candidate := range l.entries {
			if candidate.lastSeen.Before(cutoff) {
				delete(l.entries, entryKey)
			}
		}
	}
	return entry.limiter.AllowN(now, 1)
}
