package orch

import (
	"context"
	"errors"
	"github.com/kuasar-sandbox/orchestrator/internal/store"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestRegistrationPipeline(t *testing.T) {
	t.Setenv("KUASAR_REG_PIPE", "1")
	lc := newRunPoolTestLauncher()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	p := newRunPool(runKindSandbox, 2, time.Second, t.TempDir(), lc, testRunUnit, slog.New(slog.NewTextHandler(io.Discard, nil)))
	p.preparedVM = true
	p.prepareConcurrency = 2
	blocked := make(chan string, 1)
	n := 0
	p.runs = &runIndex{persist: func(m store.RunPoolOwnership) error {
		n++
		if n == 1 {
			return nil
		}
		if n == 2 {
			blocked <- m.RunID
		}
		<-ctx.Done()
		return errors.New("simulated registration failure")
	}}
	if err := p.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var id string
	select {
	case id = <-blocked:
	case <-ctx.Done():
		t.Fatal("no blocked writer")
	}
	first, w := addIdleRunForTest(t, p, lc, ctx)
	if first == id {
		t.Fatal("started before persistence")
	}
	if _, ok, err := p.WaitAssignment(ctx, id); ok || err == nil {
		t.Fatal("accepted pending registration")
	}
	got, err := p.Assign(ctx, "task", func(r string) error {
		if r != first {
			return errors.New("wrong owner")
		}
		return nil
	})
	if err != nil || got != first {
		t.Fatal(got, err)
	}
	if v := <-w.resp; !v.ok {
		t.Fatal(v)
	}
	cancel()
	select {
	case <-p.done:
	case <-time.After(time.Second):
		t.Fatal("writer leaked")
	}
	if _, ok := p.runs.ownership(id); ok {
		t.Fatal("failed registration published")
	}
	select {
	case v := <-lc.started:
		t.Fatal("unexpected launch", v)
	default:
	}
}
