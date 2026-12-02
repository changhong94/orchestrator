package orch

import (
	"context"
	"encoding/json"
	"errors"
	"golang.org/x/sys/unix"
	"os"
	"path/filepath"
	"testing"

	"github.com/kuasar-sandbox/orchestrator/internal/store"
)

type preparedReleaseSwitch struct {
	capturingNetworkVS
	calls int
	fail  bool
}

func (v *preparedReleaseSwitch) Detach(context.Context, string) error {
	v.calls++
	if v.fail {
		return errors.New("injected detach failure")
	}
	return nil
}

func TestPreparedRetirementRetainsLeaseUntilDetachSucceeds(t *testing.T) {
	o := testOrchCfg(t, buildNetworkTestConfig())
	v := &preparedReleaseSwitch{fail: true}
	o.vs = v
	ctx := context.Background()
	id := "prepared-retirement"
	if err := o.st.SaveRunPoolOwnership(ctx, store.RunPoolOwnership{RunID: id, Kind: "sandbox", Pool: "ready", ResourcePool: "default", Unit: "prepared@" + id + ".service"}); err != nil {
		t.Fatal(err)
	}
	lease := store.PreparedVMLease{RunID: id, Port: "7", InnerIP: "10.0.0.2/24", MAC: "02:00:00:00:00:07", Spec: json.RawMessage(`{}`)}
	if err := o.st.SavePreparedVM(ctx, lease); err != nil {
		t.Fatal(err)
	}
	if err := o.releasePreparedVM(ctx, id); err == nil {
		t.Fatal("lost detach error")
	}
	if saved, err := o.st.GetPreparedVM(ctx, id); err != nil || saved == nil {
		t.Fatal("lost retry ownership", err)
	}
	v.fail = false
	if err := o.releasePreparedVM(ctx, id); err != nil {
		t.Fatal(err)
	}
	if saved, err := o.st.GetPreparedVM(ctx, id); err != nil || saved != nil {
		t.Fatal("lease survived successful release", err)
	}
	if err := o.releasePreparedVM(ctx, id); err != nil {
		t.Fatal(err)
	}
	if v.calls != 2 {
		t.Fatalf("released the same port after ownership ended: %d", v.calls)
	}
}

func TestPreparedRecoveryReleasesStoppedLeaseBeforeOwnership(t *testing.T) {
	o := testOrchCfg(t, buildNetworkTestConfig())
	o.lc = newRunPoolTestLauncher()
	v := &preparedReleaseSwitch{fail: true}
	o.vs = v
	ctx := context.Background()
	id := "stopped-prepared-recovery"
	owner := store.RunPoolOwnership{RunID: id, Kind: "sandbox", Pool: "ready", ResourcePool: "default", Unit: "prepared@" + id + ".service"}
	if err := o.st.SaveRunPoolOwnership(ctx, owner); err != nil {
		t.Fatal(err)
	}
	if err := o.st.SavePreparedVM(ctx, store.PreparedVMLease{RunID: id, Port: "7", InnerIP: "10.0.0.2/24", MAC: "02:00:00:00:00:07", Spec: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if err := o.RestoreRunPoolIdentities(ctx); err == nil {
		t.Fatal("ignored detach failure")
	}
	rows, err := o.st.RunPoolOwnerships(ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("lost retry ownership: %v %v", rows, err)
	}
	lease, err := o.st.GetPreparedVM(ctx, id)
	if err != nil || lease == nil {
		t.Fatal("lost retry lease", err)
	}
	v.fail = false
	if err := o.RestoreRunPoolIdentities(ctx); err != nil {
		t.Fatal(err)
	}
	rows, err = o.st.RunPoolOwnerships(ctx)
	if err != nil || len(rows) != 0 {
		t.Fatalf("ownership survived: %v %v", rows, err)
	}
	lease, err = o.st.GetPreparedVM(ctx, id)
	if err != nil || lease != nil {
		t.Fatal("lease survived", err)
	}
	if v.calls != 2 {
		t.Fatalf("detach calls=%d", v.calls)
	}
}

func TestRetiredPreparedFilesAreRemovedOnlyWithUnadoptedLease(t *testing.T) {
	cfg := buildNetworkTestConfig()
	cfg.Paths.BaseRoot = t.TempDir()
	cfg.Paths.RunRoot = t.TempDir()
	o := testOrchCfg(t, cfg)
	o.vs = &preparedReleaseSwitch{}
	ctx := context.Background()
	id := "retired-slot"
	if err := o.st.SaveRunPoolOwnership(ctx, store.RunPoolOwnership{RunID: id, Kind: "sandbox", Pool: "ready", ResourcePool: "default", Unit: "prepared@" + id + ".service"}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cfg.Paths.BaseRoot, "sandboxes", id, "checkpoint", "diffs", "private.diff")
	os.MkdirAll(filepath.Dir(path), 0700)
	os.WriteFile(path, []byte("unclaimed"), 0600)
	// Absence of a pool lease means ownership may have transferred; don't unlink.
	if err := o.releasePreparedVM(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("unowned path removed", err)
	}
	lease := store.PreparedVMLease{RunID: id, Port: "7", InnerIP: "10.0.0.2/24", MAC: "02:00:00:00:00:07", Spec: json.RawMessage(`{}`)}
	if err := o.st.SavePreparedVM(ctx, lease); err != nil {
		t.Fatal(err)
	}
	if err := o.releasePreparedVM(ctx, id); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("retired private writer remains", err)
	}
	if saved, err := o.st.GetPreparedVM(ctx, id); err != nil || saved != nil {
		t.Fatal("lease not cleared", err)
	}
	if err := o.removeRetiredPreparedFiles("../outside"); err == nil {
		t.Fatal("traversal accepted")
	}
}

func TestRetiredPreparedCleanupWaitsForLiveDiskHandle(t *testing.T) {
	root := t.TempDir()
	p := filepath.Join(root, "writer.diff.lock")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.FcntlFlock(f.Fd(), unix.F_OFD_SETLK, &unix.Flock_t{Type: unix.F_WRLCK, Whence: 0, Start: 1, Len: 1}); err != nil {
		t.Fatal(err)
	}
	if release, err := lockRetiredPreparedFiles(root); err == nil {
		release()
		t.Fatal("live writer passed fence")
	}
	f.Close()
	release, err := lockRetiredPreparedFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	release()
}
