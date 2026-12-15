package orch

import (
	"context"
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/vswitch"
	"testing"
	"time"
)

type parallelSwitch struct {
	generationTestVS
	entered chan uint32
	release chan struct{}
}

func (*parallelSwitch) ConcurrentAttach() bool { return true }
func (v *parallelSwitch) Attach(ctx context.Context, r vswitch.AttachReq) (*vswitch.Port, error) {
	v.entered <- r.Generation
	select {
	case <-v.release:
		return &vswitch.Port{Generation: r.Generation}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func TestParallelAttachKeepsDeleteFence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	v := &parallelSwitch{generationTestVS: generationTestVS{bits: 12}, entered: make(chan uint32, 2), release: make(chan struct{})}
	o := &Orchestrator{vs: v}
	spec := sandboxcfg.NetworkSpec{InnerIP: "169.254.1.1/32"}
	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { _, err := o.attachNetwork(ctx, spec); done <- err }()
	}
	gens := map[uint32]bool{}
	for i := 0; i < 2; i++ {
		select {
		case g := <-v.entered:
			gens[g] = true
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if len(gens) != 2 || v.bitsCalls != 1 {
		t.Fatal(gens, v.bitsCalls)
	}
	if o.networkAllocationMu.TryLock() {
		o.networkAllocationMu.Unlock()
		t.Fatal("detach crossed live allocation")
	}
	close(v.release)
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	o.detachedPortsPending = map[string]struct{}{"1": {}}
	if _, err := o.attachNetwork(ctx, spec); err == nil {
		t.Fatal("pending durable cleanup allowed allocation")
	}
}
