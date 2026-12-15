package launcher

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDelegatedIsolation(t *testing.T) {
	d := &delegatedRuns{parent: t.TempDir(), prefix: "demod-runner@"}
	u := d.prefix + "sr-01a27890-b28a-7aeb-bbe6-bc92494e7ca0.service"
	for _, bad := range []string{"xd-runner@" + u, u + "/../ctl", u + "/vmm", u + ".service", "demod-runner@*.service", d.prefix + "bad.service"} {
		if d.valid(bad) || d.stop(context.Background(), bad) == nil || d.start(context.Background(), bad) == nil {
			t.Fatal(bad)
		}
	}
	if !d.valid(u) {
		t.Fatal("valid owner rejected")
	}
	if err := os.Mkdir(filepath.Join(d.parent, u), 0700); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(d.parent, u, "cgroup.events")
	if _, err := d.list(context.Background(), u); err == nil {
		t.Fatal("missing state accepted")
	}
	for _, s := range []string{"populated 1\nfrozen 0\n", "populated 0\n", "bad\n"} {
		if err := os.WriteFile(p, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
		got, err := d.list(context.Background(), d.prefix+"*.service")
		if s == "bad\n" {
			if err == nil {
				t.Fatal("malformed state accepted")
			}
			continue
		}
		if err != nil || len(got) != int(s[10]-'0') {
			t.Fatal(got, err)
		}
	}
}
func TestDelegatedOptIn(t *testing.T) {
	t.Setenv("KUASAR_DELEGATED_INSTANCE", "")
	if d, e := openRuns(); e != nil || d != nil {
		t.Fatal("unexpected delegation")
	}
	t.Setenv("KUASAR_DELEGATED_INSTANCE", "../other")
	if _, e := openRuns(); e == nil {
		t.Fatal("unsafe parent accepted")
	}
}

func TestDifferentRunsNeverShareAStopFence(t *testing.T) {
	d := new(delegatedRuns)
	release := d.lock("a")
	done := make(chan struct{})
	go func() { defer close(done); defer d.lock("aA")() }()
	select {
	case <-done:
	case <-time.After(time.Second):
		release()
		t.Fatal("unrelated start blocked")
	}
	release()
	if len(d.locks) != 0 {
		t.Fatal("leaked lifecycle guards")
	}
}

func TestDelegatedStopMissingRun(t *testing.T) {
	d := &delegatedRuns{parent: t.TempDir(), prefix: "demod-runner@"}
	u := d.prefix + "sr-01a27890-b28a-7aeb-bbe6-bc92494e7ca0.service"
	if err := d.stop(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(d.parent, u), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d.parent, u, "cgroup.events"), []byte("populated 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := d.stop(context.Background(), u); err == nil {
		t.Fatal("missing control group silently accepted for live run")
	}
	if _, err := os.Stat(filepath.Join(d.parent, u)); err != nil {
		t.Fatal(err)
	}
}

func TestControlWeightBoundaries(t *testing.T) {
	d := &delegatedRuns{parent: t.TempDir()}
	if err := d.setControlWeight(""); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(d.parent, "ctl"), 0700); err != nil {
		t.Fatal(err)
	}
	if d.setControlWeight("1600") == nil {
		t.Fatal("created nonexistent controller")
	}
	path := filepath.Join(d.parent, "ctl", "cpu.weight")
	for _, v := range []string{"1", "1600", "10000"} {
		if err := os.WriteFile(path, nil, 0600); err != nil {
			t.Fatal(err)
		}
		if err := d.setControlWeight(v); err != nil {
			t.Fatal(err)
		}
	}
	for _, v := range []string{"", "0", "10001", "-1", "0100", "12\n", "200 max"} {
		if err := d.setControlWeight(v); v != "" && err == nil {
			t.Fatalf("accepted %q", v)
		}
		if b, err := os.ReadFile(path); err != nil || string(b) != "10000" {
			t.Fatal("weight changed")
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/dev/null", path); err != nil {
		t.Fatal(err)
	}
	if d.setControlWeight("100") == nil {
		t.Fatal("followed symlink")
	}
}

func TestEnableEmptyRun(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := root.Mkdir("one", 0755); err != nil {
		t.Fatal(err)
	}
	if enableEmptyRun(root, "one") == nil {
		t.Fatal("missing controllers accepted")
	}
	path := "one/cgroup.subtree_control"
	if err := root.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := enableEmptyRun(root, "one"); err != nil {
		t.Fatal(err)
	}
	if data, err := root.ReadFile(path); err != nil || string(data) != "+cpu +memory" {
		t.Fatal(string(data), err)
	}
}
