package taskartifact

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/configsock"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"github.com/kuasar-sandbox/sandboxer/pkg/restore"
)

func TestRequestRetainsAuthenticatedSourcesWithoutPublishingCache(t *testing.T) {
	runtime := filepath.Join(t.TempDir(), "runtime.bundle")
	required := writeAdmissionRuntime(t, runtime, strings.Repeat("c", 64))
	dir, root := writeTaskSnapshot(t, "resources:\n  capacity: {cpu: 1, memory: 64MiB}\nboot:\n  runtime_ref: "+required+"\n")
	cfg := filepath.Join(t.TempDir(), "manifest.yaml")
	if err := os.WriteFile(cfg, []byte("crypto:\n  local: off\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MANIFEST_KEY", strings.Repeat("a", 64))
	t.Setenv("KUASAR_PREPARED_ARTIFACT_CACHE", filepath.Join(t.TempDir(), "cache"))
	spec := configsock.ArtifactPrepareSpec{RunID: "request", RootSourceKind: string(types.ResumeSourceSnapshot), LaunchMode: string(types.LaunchMemory), RootRef: root, RelativeDir: dir, ManifestConfig: cfg, SnapshotRuntime: "file://" + runtime}
	a, err := preparedCacheFor(spec)
	if err != nil || a == nil {
		t.Fatalf("cache identity: %v", err)
	}
	got, err := Prepare(restore.RequestSourceRetention(context.Background()), spec)
	if err != nil {
		t.Fatal(err)
	}
	if got.RetainedSources == nil {
		t.Fatal("request discarded the authenticated source handoff")
	}
	got.RetainedSources.Close()
	if _, err := os.Stat(a.path); !os.IsNotExist(err) {
		t.Fatalf("request published a cache: %v", err)
	}

	// Explicit preparation still builds a reusable authenticated entry.
	if _, _, _, err := PrepareSlot(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(a.path); err != nil {
		t.Fatal(err)
	}
	spec.RunID = "next"
	hit, err := Prepare(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	want, err := prepareUncached(context.Background(), spec)
	if err != nil || hit.Summary.ResolutionDigest != want.Summary.ResolutionDigest {
		t.Fatalf("cached request binding: %v", err)
	}

	// Invalidating the source cannot be concealed by a previous cache entry.
	if err := os.WriteFile(root, []byte("invalid snapshot"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Prepare(context.Background(), spec); err == nil {
		t.Fatal("corrupt snapshot accepted through stale cache")
	}
}
