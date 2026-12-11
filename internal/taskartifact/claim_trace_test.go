package taskartifact

import (
	"context"
	"github.com/kuasar-sandbox/sandboxer/pkg/instanceenv"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestClaimTraceConfigKeepsScopedAuthority(t *testing.T) {
	a := filepath.Join(t.TempDir(), "a.yaml")
	b := filepath.Join(t.TempDir(), "b.yaml")
	if err := os.WriteFile(a, []byte("crypto:\n  local: off\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte("crypto:\n  local: on\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MANIFEST_CONFIG", b)
	ctx, err := instanceenv.With(context.Background(), []string{"MANIFEST_CONFIG=" + a})
	if err != nil {
		t.Fatal(err)
	}
	expected, err := instanceenv.ManifestConfig(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUASAR_CLAIM_TRACE", "1")
	ctx, done := startClaimTrace(ctx, "test")
	defer done()
	actual, err := claimManifestConfig(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(expected, actual) {
		t.Fatal("tracing changed scoped configuration")
	}
	if _, err := claimManifestConfig(ctx, a+".missing"); err == nil {
		t.Fatal("missing config accepted")
	}
	trace := ctx.Value(claimTraceKey{}).(*claimTrace)
	for _, span := range trace.Spans {
		if span.End.Wall < span.Start.Wall {
			t.Fatal("non-monotonic observation")
		}
	}
}

func TestClaimTraceGCOnlyForSlowClaim(t *testing.T) {
	t.Setenv("KUASAR_CLAIM_TRACE", "1")
	ctx, done := startClaimTrace(context.Background(), "slow-diagnostic-test")
	tr := ctx.Value(claimTraceKey{}).(*claimTrace)
	// Force the diagnostic threshold without sleeping or triggering a GC.
	tr.Last.Wall -= int64(10 * time.Millisecond)
	done()
	if tr.GC == nil {
		t.Fatal("slow claim lacks GC correlation evidence")
	}
	if len(tr.GC.Pause) != len(tr.GC.PauseEnd) {
		t.Fatal("unaligned GC pause evidence")
	}
	t.Setenv("KUASAR_CLAIM_TRACE", "0")
	ctx, done = startClaimTrace(context.Background(), "disabled")
	done()
	if ctx.Value(claimTraceKey{}) != nil {
		t.Fatal("disabled tracing created state")
	}
}

func TestClaimTraceDefaultsOffAndBoundsSpans(t *testing.T) {
	t.Setenv("KUASAR_CLAIM_TRACE", "")
	parent := context.Background()
	ctx, done := startClaimTrace(parent, "default-off")
	claimMark(ctx, "ignored")
	done()
	if ctx != parent || ctx.Value(claimTraceKey{}) != nil {
		t.Fatal("default tracing allocated request state")
	}
	t.Setenv("KUASAR_CLAIM_TRACE", "1")
	ctx, _ = startClaimTrace(parent, "bounded")
	for i := 0; i < 100; i++ {
		claimMark(ctx, "file_stat")
	}
	tr := ctx.Value(claimTraceKey{}).(*claimTrace)
	if len(tr.Spans) != 64 || tr.DroppedSpans != 36 {
		t.Fatalf("unbounded trace: %d spans, %d dropped", len(tr.Spans), tr.DroppedSpans)
	}
}
