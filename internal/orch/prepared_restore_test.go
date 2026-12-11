package orch

import (
	"github.com/kuasar-sandbox/orchestrator/internal/sandboxcfg"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"testing"
)

func TestIndependentSnapshotPoolDoesNotRequireCallerIsolationOptIn(t *testing.T) {
	tmpl := types.TemplateID{Kind: types.KindSnp, Profile: types.ProfileE2B}
	for _, metadata := range []map[string]string{nil, {sandboxcfg.NsRestore: `{"fork_identity":false}`}, {sandboxcfg.NsRestore: `{"fork_identity":true}`}} {
		spec, err := sandboxcfg.ParseSpec(metadata)
		if err != nil {
			t.Fatal(err)
		}
		if !preparedSnapshotCreateCompatible(true, tmpl, spec) {
			t.Fatal("new snapshot excluded from empty restore holders")
		}
		if preparedSnapshotCreateCompatible(false, tmpl, spec) {
			t.Fatal("non-private restore admitted to private holder")
		}
	}
	tmpl.Kind = types.KindImg
	if preparedSnapshotCreateCompatible(true, tmpl, sandboxcfg.SandboxSpec{}) {
		t.Fatal("ordinary image incorrectly selected as snapshot")
	}
}

func TestPreparedRestorePoolCannotClaimBootedOrColdSlots(t *testing.T) {
	cold := &runPool{}
	booted := &runPool{preparedVM: true}
	restore := &runPool{preparedVM: true, preparedRestore: true}
	pools := &runPools{pools: []*runPool{cold, booted, restore}}
	got := pools.PreparedPool(true)
	if len(got.pools) != 1 || got.pools[0] != restore {
		t.Fatal("restore selected incompatible pool")
	}
	got = pools.PreparedPool()
	if len(got.pools) != 1 || got.pools[0] != booted {
		t.Fatal("image launch selected restore holder")
	}
}
