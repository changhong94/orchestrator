package orch

import "sync"

type runLifecycleLock struct {
	mu   sync.Mutex
	refs int
}

// Serialize durable ownership updates and retirement only for the same run.
// References include waiting callers; removing the last reference cannot split
// a live run's fence into two different locks. Entries disappear after use.
func (r *runIndex) lockLifecycle(runID string) func() {
	r.lifecycleMu.Lock()
	if r.lifecycleLocks == nil {
		r.lifecycleLocks = make(map[string]*runLifecycleLock)
	}
	l := r.lifecycleLocks[runID]
	if l == nil {
		l = &runLifecycleLock{}
		r.lifecycleLocks[runID] = l
	}
	l.refs++
	r.lifecycleMu.Unlock()
	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		r.lifecycleMu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(r.lifecycleLocks, runID)
		}
		r.lifecycleMu.Unlock()
	}
}
