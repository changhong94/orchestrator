package configsock

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type assignmentBlockingLog struct {
	entered, release chan struct{}
	once             sync.Once
}

func (w *assignmentBlockingLog) Write(p []byte) (int, error) {
	if strings.Contains(string(p), "assignment bootstrap stages") {
		w.once.Do(func() { close(w.entered) })
		<-w.release
	}
	return len(p), nil
}
func TestAssignmentResponseDoesNotWaitForDiagnosticLog(t *testing.T) {
	dir := t.TempDir()
	pf := filepath.Join(dir, "run.pid")
	mustWrite(t, pf, strconv.Itoa(os.Getpid()))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := &assignmentBlockingLog{entered: make(chan struct{}), release: make(chan struct{})}
	defer close(w.release)
	sock := filepath.Join(dir, "ctl.sock")
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- New(sock, Deps{Provider: stubProvider{pidFile: pf, sandboxAuth: SandboxTaskAuth{PidFile: pf}}}, slog.New(slog.NewTextHandler(w, nil))).ServeReady(ctx, ready)
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(time.Second):
		t.Fatal("server readiness")
	}
	result := make(chan error, 1)
	go func() { _, err := WaitSandboxBootstrap(ctx, sock, "sr-test"); result <- err }()
	select {
	case <-w.entered:
	case <-time.After(time.Second):
		t.Fatal("diagnostic not reached")
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Fatal("authenticated assignment blocked by diagnostic log")
	}
}
