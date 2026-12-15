package launcher

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"
)

// Only bound new cgroup creation; never wait for another tenant to exit.
// Release permits on every path, including canceled or aborted registration.
var cgLane = sync.OnceValues(func() (chan struct{}, error) {
	v := os.Getenv("KUASAR_CG_LANES")
	if v == "" || v == "0" {
		return nil, nil
	}
	n, e := strconv.Atoi(v)
	if e != nil || n < 1 || n > 32 {
		return nil, fmt.Errorf("invalid cgroup lanes: %s", v)
	}
	return make(chan struct{}, n), nil
})

func enterLane(ctx context.Context) (func(), error) {
	l, e := cgLane()
	if e != nil {
		return nil, e
	}
	if l == nil {
		return func() {}, nil
	}
	select {
	case l <- struct{}{}:
		return func() { <-l }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
func cgTrace(u string) func(string) {
	if os.Getenv("KUASAR_POOL_TRACE") != "1" {
		return func(string) {}
	}
	t := time.Now()
	return func(s string) {
		now := time.Now()
		fmt.Fprintf(os.Stderr, "cgroup_registration unit=%s stage=%s us=%d ns=%d\n", u, s, now.Sub(t).Microseconds(), now.UnixNano())
		t = time.Now()
	}
}
