package testutil

import (
	"sync"
	"time"
)

func BaseTime() time.Time {
	return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC)
}

type FrozenClock struct {
	ts time.Time
	mu sync.Mutex
}

func NewFrozenClock(ts time.Time) *FrozenClock {
	return new(FrozenClock{
		ts: ts,
		mu: sync.Mutex{},
	})
}

func (c *FrozenClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.ts
}

func (c *FrozenClock) Add(dur time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.ts = c.ts.Add(dur)
}

func MapKeys[K comparable, V any](src map[K]V) []K {
	out := make([]K, 0, len(src))
	for key := range src {
		out = append(out, key)
	}

	return out
}
