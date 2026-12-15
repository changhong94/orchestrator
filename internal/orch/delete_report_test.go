package orch

import (
	"github.com/kuasar-sandbox/orchestrator/internal/config"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"reflect"
	"testing"
)

func TestDeleteReportOnlyAcknowledgesCurrentCleanExit(t *testing.T) {
	lc := &countingLauncher{}
	o, ctx := newAsyncConnectTestOrchestrator(t, &config.Config{}, lc)
	req := createRequestFixture(t, o, "6")
	pair, err := o.resolveAllowed(ctx, req.APIKey)
	if err != nil {
		t.Fatal(err)
	}
	sb := &types.Sandbox{ID: "delete-report", StableIDValue: "delete-stable", Profile: types.ProfileBare,
		TemplateID: req.TemplateID, State: types.StateDeleting, RunID: "sr-00000000-0000-7000-8000-000000000287", APISecret: pair.APISecret, ManifestKey: pair.ManifestKey}
	materializeTestSandboxCredentials(t, sb)
	if err = o.st.InsertSandbox(ctx, sb); err != nil {
		t.Fatal(err)
	}
	before, err := o.st.Get(ctx, sb.ID)
	if err != nil {
		t.Fatal(err)
	}
	send := func(run string, code int) error {
		return o.PostSandboxResult(ctx, run, sb.ID, types.SandboxExecutionResult{SID: sb.ID, RunID: run, Stage: types.SandboxResultRun, ExitCode: &code})
	}
	for i := 0; i < 2; i++ {
		if err := send(sb.RunID, 0); err != nil {
			t.Fatal(err)
		}
	}
	if send("other", 0) == nil || send(sb.RunID, 1) == nil {
		t.Fatal("stale or failed report acknowledged")
	}
	after, err := o.st.Get(ctx, sb.ID)
	if err != nil || !reflect.DeepEqual(before, after) || lc.stops.Load() != 0 {
		t.Fatal("report changed deletion or stopped the VM twice", err)
	}
}
