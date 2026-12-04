package orch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/kuasar-sandbox/orchestrator/internal/types"
)

// This is a same-boot readiness witness, NOT a durable checkpoint. Only the
// host conductor writes it after authenticated runtime readiness. A new boot,
// another runner, or another ctl socket invalidates it. No secret is exposed
// outside the root-only runtime directory.
type startupWitness struct {
	Boot     string
	PID      int32
	Start    string
	Inode    uint64
	Expected *types.Sandbox
	Source   types.ResumeSource
	Derived  string
}

func startupPeer(runDir string) (int32, string, uint64, error) {
	path := filepath.Join(runDir, "ctl.sock")
	st, err := os.Lstat(path)
	if err != nil {
		return 0, "", 0, err
	}
	if st.Mode()&os.ModeSocket == 0 {
		return 0, "", 0, errors.New("startup witness: not a socket")
	}
	c, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return 0, "", 0, err
	}
	defer c.Close()
	raw, err := c.SyscallConn()
	if err != nil {
		return 0, "", 0, err
	}
	var cred *syscall.Ucred
	var sockErr error
	err = raw.Control(func(fd uintptr) {
		cred, sockErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	})
	if err != nil {
		return 0, "", 0, err
	}
	if sockErr != nil {
		return 0, "", 0, sockErr
	}
	if cred.Uid != uint32(os.Geteuid()) {
		return 0, "", 0, errors.New("startup witness: unexpected controller owner")
	}
	stat, err := os.ReadFile("/proc/" + strconv.Itoa(int(cred.Pid)) + "/stat")
	if err != nil {
		return 0, "", 0, err
	}
	end := strings.LastIndex(string(stat), ")")
	if end < 0 {
		return 0, "", 0, errors.New("invalid process stat")
	}
	fields := strings.Fields(string(stat[end+1:]))
	if len(fields) < 20 {
		return 0, "", 0, errors.New("short process stat")
	}
	return cred.Pid, fields[19], st.Sys().(*syscall.Stat_t).Ino, nil
}
func startupWitnessPath(sb *types.Sandbox) string {
	return filepath.Join(sb.RunDir, "startup-ready.json")
}
func writeStartupWitness(sb *types.Sandbox, source types.ResumeSource, derived string) error {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return err
	}
	pid, start, inode, err := startupPeer(sb.RunDir)
	if err != nil {
		return err
	}
	body, err := json.Marshal(startupWitness{string(boot), pid, start, inode, cloneSandbox(sb), source, derived})
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(sb.RunDir, ".startup-ready-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(body); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(name, startupWitnessPath(sb))
}
func readStartupWitness(sb *types.Sandbox) (*startupWitness, error) {
	body, err := os.ReadFile(startupWitnessPath(sb))
	if err != nil {
		return nil, err
	}
	var w startupWitness
	if err = json.Unmarshal(body, &w); err != nil {
		return nil, err
	}
	e := w.Expected
	if e == nil || e.ID != sb.ID || e.RunID != sb.RunID || e.TemplateID != sb.TemplateID || e.CreatedUnix != sb.CreatedUnix || e.APISecret != sb.APISecret || e.RunDir != sb.RunDir || e.BaseDir != sb.BaseDir || e.VswitchPort != sb.VswitchPort || e.ResumeSource != sb.ResumeSource || e.LaunchMode != sb.LaunchMode {
		return nil, errors.New("startup witness: ownership mismatch")
	}
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return nil, err
	}
	if w.Boot != string(boot) {
		return nil, errors.New("startup witness: boot changed")
	}
	pid, start, inode, err := startupPeer(sb.RunDir)
	if err != nil {
		return nil, err
	}
	if pid != w.PID || start != w.Start || inode != w.Inode {
		return nil, errors.New("startup witness: runtime identity changed")
	}
	return &w, nil
}

// Called outside store scans, before re-adoption. Commit uses the original
// exact-owner CAS; invalid/missing witnesses retain the normal cleanup policy.
func (o *Orchestrator) recoverAsyncStarting(ctx context.Context, sb *types.Sandbox) (bool, error) {
	w, err := readStartupWitness(sb)
	if err != nil {
		if !os.IsNotExist(err) {
			o.log.Warn("reconcile: rejected volatile startup witness", "sid", sb.ID, "err", err)
		}
		return false, nil
	}
	changed, err := o.st.CommitPreparedRunning(ctx, w.Expected, w.Source, w.Derived)
	if err != nil {
		return false, err
	}
	if !changed {
		return false, fmt.Errorf("recover async startup: exact owner changed")
	}
	_ = os.Remove(startupWitnessPath(sb))
	return true, nil
}
