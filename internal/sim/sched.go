package sim

import (
	"errors"
	"fmt"
	"math/rand"
	"runtime/debug"
)

// errAborted unwinds an actor when a run ends early. It is never reported.
var errAborted = errors.New("sim: run aborted")

// Actor is one simulated process. It runs on its own goroutine, but only while
// the scheduler has granted it a turn, so exactly one actor runs at any time.
type Actor struct {
	Name string

	fn      func(a *Actor)
	started bool
	done    bool
	grant   chan bool // true: run; false: abort
	pending string    // what the actor is about to do, for the trace
}

type event struct {
	a     *Actor
	done  bool
	pval  any
	stack []byte
}

// Hooks lets the world act between steps.
type Hooks struct {
	// Before runs before an actor is granted a turn.
	Before func(step int, a *Actor)
	// After runs when the actor has parked again or finished. A non-nil error
	// ends the run.
	After func(step int, a *Actor) error
}

// Sched runs actors one at a time, choosing the next one with a seeded
// generator. An actor gives up its turn by calling Yield, which the simulated
// nodes do on every call. Because only one actor ever runs, and the choice
// comes from the seed, a run is fully determined by its seed.
type Sched struct {
	rng     *rand.Rand
	actors  []*Actor
	events  chan event
	current *Actor
	step    int

	// Pick chooses which ready actor runs next. nil means uniformly at random.
	Pick func(ready []*Actor, rng *rand.Rand) *Actor
}

// NewSched returns a scheduler that chooses with rng.
func NewSched(rng *rand.Rand) *Sched {
	return &Sched{rng: rng, events: make(chan event)}
}

// Spawn registers an actor. It starts running on its first turn.
func (s *Sched) Spawn(name string, fn func(a *Actor)) *Actor {
	a := &Actor{Name: name, fn: fn, grant: make(chan bool), pending: "start"}
	s.actors = append(s.actors, a)
	return a
}

// Steps returns how many turns have been granted so far.
func (s *Sched) Steps() int { return s.step }

// Yield parks the calling actor until the scheduler grants it another turn.
// desc says what it is about to do. Called from outside a running actor (the
// final checks, tests), it does nothing.
func (s *Sched) Yield(desc string) {
	a := s.current
	if a == nil {
		return
	}
	a.pending = desc
	s.events <- event{a: a}
	if !<-a.grant {
		panic(errAborted)
	}
}

// Run schedules actors until all have finished, or until a hook returns an
// error or an actor panics. It never leaves a goroutine behind.
func (s *Sched) Run(h Hooks) error {
	for {
		var ready []*Actor
		for _, a := range s.actors {
			if !a.done {
				ready = append(ready, a)
			}
		}
		if len(ready) == 0 {
			return nil
		}
		var a *Actor
		if s.Pick != nil {
			a = s.Pick(ready, s.rng)
		} else {
			a = ready[s.rng.Intn(len(ready))]
		}

		s.step++
		if h.Before != nil {
			h.Before(s.step, a)
		}
		s.current = a
		if !a.started {
			a.started = true
			go s.runActor(a)
		} else {
			a.grant <- true
		}
		ev := <-s.events
		s.current = nil

		if ev.done {
			a.done = true
			if ev.pval != nil {
				s.abortAll()
				return fmt.Errorf("actor %s panicked: %v\n%s", a.Name, ev.pval, ev.stack)
			}
		}
		if h.After != nil {
			if err := h.After(s.step, a); err != nil {
				s.abortAll()
				return err
			}
		}
	}
}

func (s *Sched) runActor(a *Actor) {
	defer func() {
		ev := event{a: a, done: true}
		if r := recover(); r != nil {
			if err, ok := r.(error); !ok || !errors.Is(err, errAborted) {
				ev.pval = r
				ev.stack = debug.Stack()
			}
		}
		s.events <- ev
	}()
	a.fn(a)
}

// abortAll unwinds every actor that is parked, one at a time.
func (s *Sched) abortAll() {
	for _, a := range s.actors {
		if a.started && !a.done {
			a.grant <- false
			<-s.events
			a.done = true
		}
	}
}
