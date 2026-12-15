package orch

import (
	"context"
	"testing"
	"time"
)

func TestIndependentSessionFence(t *testing.T) {
	o := testOrch(t)
	a, b := "sr-00000000-0000-7000-8000-000000000426", "sr-00000000-0000-7000-8000-000000000427"
	for _, r := range []string{a, b} {
		o.runs.restore(r, testRunUnit(r))
	}
	one, ok, err := o.RegisterRunSession(context.Background(), runKindSandbox, a)
	if !ok || err != nil {
		t.Fatal(err)
	}
	active, unlock := o.acquireRunSessionAssignmentFence(runKindSandbox, a)
	if !active {
		unlock()
		t.Fatal("inactive")
	}
	done := make(chan struct{})
	go func() { one.Close(true); close(done) }()
	other := make(chan bool, 1)
	go func() {
		two, ok, e := o.RegisterRunSession(context.Background(), runKindSandbox, b)
		if ok {
			two.Close(true)
		}
		other <- ok && e == nil
	}()
	select {
	case success := <-other:
		if !success {
			t.Error("second registration failed")
		}
	case <-time.After(time.Second):
		t.Error("different run stalled")
	}
	select {
	case <-done:
		t.Error("close crossed assignment fence")
	default:
	}
	unlock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("close stalled")
	}
	if o.runSessionActive(runKindSandbox, a) {
		t.Fatal("closed session still active")
	}
}
