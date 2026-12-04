package orch

import (
	"encoding/json"
	"github.com/kuasar-sandbox/orchestrator/internal/types"
	"net"
	"os"
	"path/filepath"
	"testing"
)

func TestStartupWitnessRejectsStaleIdentity(t *testing.T) {
	dir := t.TempDir()
	l, err := net.Listen("unix", filepath.Join(dir, "ctl.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		for {
			c, e := l.Accept()
			if e != nil {
				return
			}
			c.Close()
		}
	}()
	sb := &types.Sandbox{ID: "test", RunID: "run-1", RunDir: dir, CreatedUnix: 10}
	if err := writeStartupWitness(sb, types.ResumeSource{}, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := readStartupWitness(sb); err != nil {
		t.Fatal(err)
	}
	other := *sb
	other.RunID = "run-2"
	if _, err := readStartupWitness(&other); err == nil {
		t.Fatal("accepted another owner")
	}
	body, _ := os.ReadFile(startupWitnessPath(sb))
	var w startupWitness
	json.Unmarshal(body, &w)
	for _, field := range []string{"boot", "pid", "start", "inode"} {
		bad := w
		switch field {
		case "boot":
			bad.Boot = "other"
		case "pid":
			bad.PID++
		case "start":
			bad.Start = "0"
		case "inode":
			bad.Inode++
		}
		b, _ := json.Marshal(bad)
		os.WriteFile(startupWitnessPath(sb), b, 0600)
		if _, err := readStartupWitness(sb); err == nil {
			t.Fatalf("accepted stale %s", field)
		}
	}
}
