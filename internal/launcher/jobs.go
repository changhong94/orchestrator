package launcher

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	bus "github.com/godbus/dbus/v5"
)

// jobTracker never holds its registry lock across a D-Bus RPC. A completion
// can precede the method reply, so retain early results only for units with a
// pending RPC. Waiting channels are buffered; signal delivery cannot block on
// a caller. Cancelled callers remove their waiter and cannot leak registry rows.
type jobTracker struct {
	mu      sync.Mutex
	pending map[string]int
	early   map[string]map[bus.ObjectPath]string
	waiting map[bus.ObjectPath]map[chan string]struct{}
}

func newJobTracker() *jobTracker {
	return &jobTracker{pending: map[string]int{}, early: map[string]map[bus.ObjectPath]string{}, waiting: map[bus.ObjectPath]map[chan string]struct{}{}}
}

func (t *jobTracker) complete(unit string, path bus.ObjectPath, result string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for ch := range t.waiting[path] {
		ch <- result
	}
	delete(t.waiting, path)
	if t.pending[unit] > 0 {
		if t.early[unit] == nil {
			t.early[unit] = map[bus.ObjectPath]string{}
		}
		t.early[unit][path] = result
	}
}

func (t *jobTracker) run(ctx context.Context, unit, op string, call func(context.Context) (bus.ObjectPath, error)) error {
	t.mu.Lock()
	t.pending[unit]++
	t.mu.Unlock()
	path, err := call(ctx)
	ch := make(chan string, 1)
	t.mu.Lock()
	result, done := t.early[unit][path]
	if err == nil && !done {
		if t.waiting[path] == nil {
			t.waiting[path] = map[chan string]struct{}{}
		}
		t.waiting[path][ch] = struct{}{}
	}
	t.pending[unit]--
	if t.pending[unit] == 0 {
		delete(t.pending, unit)
		delete(t.early, unit)
	}
	t.mu.Unlock()
	if err != nil {
		return fmt.Errorf("launcher: %s %s: %w", op, unit, err)
	}
	if done {
		ch <- result
	}
	defer func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		delete(t.waiting[path], ch)
		if len(t.waiting[path]) == 0 {
			delete(t.waiting, path)
		}
	}()
	return waitJob(ctx, unit, op, ch)
}

type systemdJobs struct {
	conn    *bus.Conn
	tracker *jobTracker
	signals chan *bus.Signal
	done    chan struct{}
}

func newSystemdJobs(ctx context.Context) (*systemdJobs, error) {
	c, err := bus.Dial("unix:path=/run/systemd/private", bus.WithContext(ctx))
	if err != nil {
		return nil, err
	}
	if err = c.Auth([]bus.Auth{bus.AuthExternal(strconv.Itoa(os.Getuid()))}); err != nil {
		c.Close()
		return nil, err
	}
	j := &systemdJobs{conn: c, tracker: newJobTracker(), signals: make(chan *bus.Signal, 128), done: make(chan struct{})}
	c.Signal(j.signals)
	go func() {
		for {
			select {
			case <-j.done:
				return
			case sig, ok := <-j.signals:
				if !ok {
					return
				}
				if sig.Name != "org.freedesktop.systemd1.Manager.JobRemoved" {
					continue
				}
				var id uint32
				var path bus.ObjectPath
				var unit, result string
				if bus.Store(sig.Body, &id, &path, &unit, &result) == nil {
					j.tracker.complete(unit, path, result)
				}
			}
		}
	}()
	return j, nil
}
func (j *systemdJobs) close() { close(j.done); j.conn.RemoveSignal(j.signals); j.conn.Close() }
func (j *systemdJobs) run(ctx context.Context, unit, op, method string) error {
	return j.tracker.run(ctx, unit, op, func(ctx context.Context) (bus.ObjectPath, error) {
		var path bus.ObjectPath
		at := time.Now()
		err := j.conn.Object("org.freedesktop.systemd1", "/org/freedesktop/systemd1").CallWithContext(ctx, "org.freedesktop.systemd1.Manager."+method, 0, unit, "replace").Store(&path)
		if os.Getenv("KUASAR_POOL_TRACE") == "1" {
			fmt.Fprintf(os.Stderr, "SYSTEMD_RPC unit=%s method=%s begin_ns=%d end_ns=%d error=%t\n", unit, method, at.UnixNano(), time.Now().UnixNano(), err != nil)
		}
		return path, err
	})
}
