package taskartifact

import (
	"context"
	"encoding/json"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest"
	"github.com/kuasar-sandbox/sandboxer/pkg/instanceenv"
	"golang.org/x/sys/unix"
	"log"
	"os"
	"runtime/debug"
	"time"
	"unsafe"
)

// Diagnostics only: do not pin Go threads or change admission/validation.
// Thread CPU deltas are valid only when both observations have the same TID.
// No paths, configuration contents or customer keys are logged.
type claimTraceKey struct{}
type claimObservation struct {
	Wall                                 int64
	TID                                  int
	CPU                                  int64
	Minor, Major, Voluntary, Involuntary int64
}
type claimSpan struct {
	Phase      string
	Start, End claimObservation
}
type claimTrace struct {
	RunID        string
	Last         claimObservation
	Spans        []claimSpan
	DroppedSpans int
	GC           *claimGC `json:",omitempty"`
}

// GC pauses are sampled only after a slow claim. They are process-wide evidence,
// not proof that this goroutine was blocked by GC. PauseEnd permits correlation
// with the request timestamps; concurrent mark work requires scheduler evidence.
type claimGC struct {
	NumGC    int64
	Pause    []time.Duration
	PauseEnd []time.Time
}

// These bounded accounting syscalls must not introduce Go entersyscall/retake
// transitions into the path being diagnosed. No file or network IO is done here.
func claimObserve() claimObservation {
	var c unix.Timespec
	_, _, _ = unix.RawSyscall(unix.SYS_CLOCK_GETTIME, unix.CLOCK_THREAD_CPUTIME_ID, uintptr(unsafe.Pointer(&c)), 0)
	var r unix.Rusage
	_, _, _ = unix.RawSyscall(unix.SYS_GETRUSAGE, unix.RUSAGE_THREAD, uintptr(unsafe.Pointer(&r)), 0)
	return claimObservation{time.Now().UnixNano(), unix.Gettid(), c.Nano(), r.Minflt, r.Majflt, r.Nvcsw, r.Nivcsw}
}
func startClaimTrace(ctx context.Context, run string) (context.Context, func()) {
	if os.Getenv("KUASAR_CLAIM_TRACE") != "1" {
		return ctx, func() {}
	}
	t := &claimTrace{RunID: run, Last: claimObserve(), Spans: make([]claimSpan, 0, 32)}
	ctx = context.WithValue(ctx, claimTraceKey{}, t)
	return ctx, func() {
		claimMark(ctx, "return")
		if len(t.Spans) > 0 && t.Last.Wall-t.Spans[0].Start.Wall < 1000000 {
			return
		}
		var gc debug.GCStats
		debug.ReadGCStats(&gc)
		// Keep only pauses ending during this claim; no persistent sampling goroutine.
		t.GC = &claimGC{NumGC: gc.NumGC}
		for i, end := range gc.PauseEnd {
			if end.UnixNano() >= t.Spans[0].Start.Wall && end.UnixNano() <= t.Last.Wall {
				t.GC.Pause = append(t.GC.Pause, gc.Pause[i])
				t.GC.PauseEnd = append(t.GC.PauseEnd, end)
			}
		}
		b, _ := json.Marshal(t)
		log.Printf("CLAIM_PHASES %s", b)
	}
}
func claimMark(ctx context.Context, phase string) {
	t, _ := ctx.Value(claimTraceKey{}).(*claimTrace)
	if t == nil {
		return
	}
	now := claimObserve()
	// Bound diagnostics even when a request references many source files.
	if len(t.Spans) < 64 {
		t.Spans = append(t.Spans, claimSpan{phase, t.Last, now})
	} else {
		t.DroppedSpans++
	}
	t.Last = now
}
func claimManifestConfig(ctx context.Context, path string) (*manifest.Config, error) {
	if ctx.Value(claimTraceKey{}) == nil {
		return instanceenv.ManifestConfig(ctx, path)
	}
	if path == "" {
		path = instanceenv.Get(ctx, "MANIFEST_CONFIG")
	}
	if path == "" {
		return nil, manifest.ErrConfigNotProvided
	}
	raw, err := os.ReadFile(path)
	claimMark(ctx, "manifest_read")
	if err != nil {
		return nil, err
	}
	cfg, err := manifest.ParseConfig(raw)
	claimMark(ctx, "manifest_decode")
	return cfg, err
}
