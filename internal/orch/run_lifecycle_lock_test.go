package orch

import (
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"sync"
	"testing"
	"time"
)

func TestRetirementDoesNotBlockOtherRegistration(t *testing.T) {
	for _, capacity := range []int{1, 2} {
		t.Run(string(rune('0'+capacity)), func(t *testing.T) {
			r := &runIndex{}
			p := &runPool{kind: runKindSandbox, name: "prepared", capacity: &capacity, unitName: func(id string) string { return id + ".service" }}
			if err := r.register("old", p); err != nil {
				t.Fatal(err)
			}
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			r.erase = func(store.RunPoolOwnership) error { close(entered); <-release; return nil }
			retired := make(chan error, 1)
			go func() { retired <- r.forget("old") }()
			<-entered
			registered := make(chan error, 1)
			go func() { registered <- r.register("new", p) }()
			select {
			case err := <-registered:
				if (err == nil) != (capacity == 2) {
					t.Fatalf("capacity=%d registration=%v", capacity, err)
				}
			case <-time.After(time.Second):
				t.Fatal("unrelated retirement blocked registration")
			}
			once.Do(func() { close(release) })
			if err := <-retired; err != nil {
				t.Fatal(err)
			}
			if capacity == 1 {
				if err := r.register("new", p); err != nil {
					t.Fatal(err)
				}
			}
			r.lifecycleMu.Lock()
			defer r.lifecycleMu.Unlock()
			if len(r.lifecycleLocks) != 0 {
				t.Fatal("lifecycle locks leaked")
			}
		})
	}
}

func TestLifecycleSameRunSerializes(t *testing.T) {
	r := &runIndex{}
	unlock := r.lockLifecycle("a")
	entered := make(chan struct{})
	done := make(chan struct{})
	go func() { close(entered); u := r.lockLifecycle("a"); u(); close(done) }()
	<-entered
	other := r.lockLifecycle("b")
	other()
	select {
	case <-done:
		t.Fatal("same run fence bypassed")
	default:
	}
	unlock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("lock not released")
	}
	r.lifecycleMu.Lock()
	defer r.lifecycleMu.Unlock()
	if len(r.lifecycleLocks) != 0 {
		t.Fatal("lifecycle locks leaked")
	}
}
