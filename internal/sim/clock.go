package sim

import (
	"sync"
	"time"
)

// Clock is the virtual clock. It moves only when the simulator advances it.
type Clock struct {
	mu sync.Mutex
	t  time.Time
}

// NewClock returns a clock set to start.
func NewClock(start time.Time) *Clock { return &Clock{t: start} }

// Now returns the current virtual time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

// Advance moves the clock forward.
func (c *Clock) Advance(d time.Duration) {
	if d < 0 {
		panic("sim: a clock cannot go backwards")
	}
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}
