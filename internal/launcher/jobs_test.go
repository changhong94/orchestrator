package launcher

import (
	"context"
	"errors"
	bus "github.com/godbus/dbus/v5"
	"testing"
	"time"
)

func assertEmptyJobs(t *testing.T, j *jobTracker) {
	t.Helper()
	j.mu.Lock()
	defer j.mu.Unlock()
	if len(j.pending)+len(j.early)+len(j.waiting) != 0 {
		t.Fatalf("leaked registry: pending=%d early=%d waiting=%d", len(j.pending), len(j.early), len(j.waiting))
	}
}
func TestJobEarlyCompletion(t *testing.T) {
	for _, result := range []string{"done", "failed"} {
		j := newJobTracker()
		err := j.run(context.Background(), "a", "start", func(context.Context) (bus.ObjectPath, error) { j.complete("a", "/job/1", result); return "/job/1", nil })
		if (err == nil) != (result == "done") {
			t.Fatal(result, err)
		}
		assertEmptyJobs(t, j)
	}
}
func TestJobRPCDoesNotBlockCompletion(t *testing.T) {
	j := newJobTracker()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	slow := make(chan error, 1)
	go func() {
		slow <- j.run(ctx, "slow", "stop", func(context.Context) (bus.ObjectPath, error) { close(entered); <-release; return "/job/2", nil })
	}()
	<-entered
	fast := make(chan error, 1)
	go func() {
		fast <- j.run(ctx, "fast", "start", func(context.Context) (bus.ObjectPath, error) {
			j.complete("fast", "/job/1", "done")
			return "/job/1", nil
		})
	}()
	select {
	case err := <-fast:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		close(release)
		t.Fatal("RPC held registry lock")
	}
	j.complete("slow", "/job/2", "done")
	close(release)
	if err := <-slow; err != nil {
		t.Fatal(err)
	}
	assertEmptyJobs(t, j)
}
func TestJobCancelAndRPCFailure(t *testing.T) {
	j := newJobTracker()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := j.run(ctx, "a", "stop", func(context.Context) (bus.ObjectPath, error) { return "/job/1", nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	j.complete("a", "/job/1", "done")
	assertEmptyJobs(t, j)
	sentinel := errors.New("RPC failed")
	err := j.run(context.Background(), "a", "start", func(context.Context) (bus.ObjectPath, error) { j.complete("a", "/job/2", "done"); return "", sentinel })
	if !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	assertEmptyJobs(t, j)
}
func TestJobDuplicateCallersShareCompletion(t *testing.T) {
	j := newJobTracker()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			done <- j.run(ctx, "same", "stop", func(context.Context) (bus.ObjectPath, error) { entered <- struct{}{}; <-release; return "/job/1", nil })
		}()
	}
	<-entered
	<-entered
	j.complete("same", "/job/1", "done")
	close(release)
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	assertEmptyJobs(t, j)
}

func TestJobRegisteredCompletionAndCancellation(t *testing.T) {
	for _, cancelWait := range []bool{false, true} {
		j := newJobTracker()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- j.run(ctx, "a", "stop", func(context.Context) (bus.ObjectPath, error) { return "/job/1", nil })
		}()
		deadline := time.Now().Add(time.Second)
		for {
			j.mu.Lock()
			registered := len(j.waiting["/job/1"]) == 1
			j.mu.Unlock()
			if registered {
				break
			}
			if time.Now().After(deadline) {
				cancel()
				t.Fatal("waiter not registered")
			}
			time.Sleep(time.Millisecond)
		}
		// Unrelated jobs cannot grow the early-completion registry.
		j.complete("other", "/job/2", "done")
		if cancelWait {
			cancel()
		} else {
			j.complete("a", "/job/1", "done")
		}
		err := <-done
		cancel()
		if cancelWait {
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
		j.complete("a", "/job/1", "done")
		assertEmptyJobs(t, j)
	}
}
