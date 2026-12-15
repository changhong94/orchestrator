package launcher

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// The dedicated shared service is the systemd lifetime boundary. A unique
// cgroup per run remains the authority across conductor restarts.
type delegatedRuns struct {
	parent, prefix, runtime, helper string
	mu                              sync.Mutex
	locks                           map[string]*runGuard
}

var validName = regexp.MustCompile("^[a-z][a-z0-9]{0,31}$")

func openRuns() (*delegatedRuns, error) {
	n := os.Getenv("KUASAR_DELEGATED_INSTANCE")
	if n == "" {
		return nil, nil
	}
	if !validName.MatchString(n) || os.Geteuid() != 0 {
		return nil, errors.New("invalid delegated instance")
	}
	d := &delegatedRuns{
		parent: "/sys/fs/cgroup/sandbox.slice/sandbox-runner.slice/" + n + "-shared.service",
		prefix: n + "d-runner@", runtime: "/run/" + n, helper: os.Getenv("KUASAR_DELEGATED_REGISTER"),
	}
	if !filepath.IsAbs(d.helper) {
		return nil, errors.New("absolute register path required")
	}
	for _, p := range []string{d.helper, d.parent, d.runtime} {
		var st unix.Stat_t
		if err := unix.Lstat(p, &st); err != nil {
			return nil, err
		}
		if st.Uid != 0 || st.Mode&0022 != 0 || st.Mode&unix.S_IFMT == unix.S_IFLNK {
			return nil, fmt.Errorf("unsafe delegated path %s", p)
		}
	}
	var st unix.Statfs_t
	if unix.Statfs(d.parent, &st) != nil || st.Type != unix.CGROUP2_SUPER_MAGIC {
		return nil, errors.New("missing unified hierarchy")
	}
	if err := os.WriteFile(d.parent+"/cgroup.subtree_control", []byte("+cpu +memory +pids"), 0); err != nil {
		return nil, err
	}
	if err := d.setControlWeight(os.Getenv("KUASAR_DELEGATED_CONTROL_WEIGHT")); err != nil {
		return nil, fmt.Errorf("delegated control weight: %w", err)
	}
	if ctlLeaves() {
		if !flatRuns() || os.Getenv("KUASAR_NATIVE_LEASE") != "1" {
			return nil, errors.New("control leaves require paired native runs")
		}
		var st unix.Stat_t
		if err := unix.Lstat(d.parent+"/ctl", &st); err != nil || st.Uid != 0 || st.Mode&0022 != 0 || st.Mode&unix.S_IFMT != unix.S_IFDIR {
			return nil, errors.New("invalid delegated control group")
		}
		sub, e := os.ReadFile(d.parent + "/ctl/cgroup.subtree_control")
		if e != nil || len(strings.TrimSpace(string(sub))) != 0 {
			return nil, errors.New("expected control service leaf")
		}
	}
	return d, nil
}

// The shared control group serves every VM's block devices. Competing as one
// ordinary VM can delay the entire pool. Tune only this delegated sibling,
// preserving the service budget and all per-VM CPU and memory limits.
func (d *delegatedRuns) setControlWeight(value string) error { return d.setSiblingWeight("ctl", value) }
func (d *delegatedRuns) setSiblingWeight(u, value string) error {
	if value == "" {
		return nil
	}
	n, err := strconv.ParseUint(value, 10, 16)
	if err != nil || n < 1 || n > 10000 || strconv.FormatUint(n, 10) != value {
		return errors.New("expected a CPU weight in [1,10000]")
	}
	root, err := os.OpenRoot(d.parent)
	if err != nil {
		return err
	}
	defer root.Close()
	fd, err := root.OpenFile(u+"/cpu.weight", os.O_WRONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	if _, err = fd.WriteString(value); err != nil {
		fd.Close()
		return err
	}
	if err = fd.Close(); err != nil {
		return err
	}
	got, err := root.ReadFile(u + "/cpu.weight")
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(got)) != value {
		return errors.New("kernel did not apply CPU weight")
	}
	return nil
}
func (d *delegatedRuns) handles(u string) bool { return d != nil && strings.HasPrefix(u, d.prefix) }
func (d *delegatedRuns) valid(u string) bool   { return d.handles(u) && sandboxInstance.MatchString(u) }

// An unrelated lease can spend milliseconds in RCU teardown. Never queue a
// new sandbox behind that wait because its run ID happened to hash alike.
type runGuard struct {
	mu   sync.Mutex
	refs int
}

func (d *delegatedRuns) lock(u string) func() {
	d.mu.Lock()
	if d.locks == nil {
		d.locks = make(map[string]*runGuard)
	}
	g := d.locks[u]
	if g == nil {
		g = &runGuard{}
		d.locks[u] = g
	}
	g.refs++
	d.mu.Unlock()
	g.mu.Lock()
	return func() {
		g.mu.Unlock()
		d.mu.Lock()
		g.refs--
		if g.refs == 0 {
			delete(d.locks, u)
		}
		d.mu.Unlock()
	}
}

func (d *delegatedRuns) start(ctx context.Context, u string) error {
	if !d.valid(u) {
		return errors.New("invalid delegated runner")
	}
	defer d.lock(u)()
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(d.parent)
	if err != nil {
		return err
	}
	defer root.Close()
	if flatRuns() && os.Getenv("KUASAR_NATIVE_LEASE") != "1" {
		return errors.New("paired cgroups require native lease")
	}
	trace := cgTrace(u)
	release, err := enterLane(ctx)
	if err != nil {
		return err
	}
	defer release()
	trace("lane")
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = root.Mkdir(u, 0755); err != nil {
		return err
	}
	trace("mkdir")
	started := false
	defer func() {
		if !started && !flatRuns() {
			_ = pruneRun(context.Background(), root, u)
		}
	}()
	// Enable controllers on the new, still-empty run before creating
	// descendants. This avoids migrating a live registration process across
	// controller states. Registration still checks both controllers and the
	// empty VMM cgroup before passing descriptors to the shared service.
	if !flatRuns() {
		if err = enableEmptyRun(root, u); err != nil {
			return err
		}
	}
	trace("enable")
	if err = root.Mkdir(leasePath(u), 0755); err != nil {
		if flatRuns() {
			_ = root.Remove(u)
		} // never remove a pre-existing lease
		return err
	}
	if flatRuns() {
		defer func() {
			if !started {
				_ = pruneRun(context.Background(), root, u)
			}
		}()
	}
	cg, err := root.Open(leasePath(u))
	if err != nil {
		return err
	}
	defer cg.Close()
	trace("ctl")
	id := strings.TrimSuffix(strings.TrimPrefix(u, d.prefix), ".service")
	cmd := exec.Command(d.helper, "register-shared", "--pidfile="+d.runtime+"/runners/"+id+".pid", "--config-socket="+d.runtime+"/node.sock", "--run-id="+id)
	cmd.Dir = d.runtime
	cmd.Stderr = os.Stderr
	cmd.Stdout = os.Stdout
	cmd.SysProcAttr = &syscall.SysProcAttr{UseCgroupFD: true, CgroupFD: int(cg.Fd())}
	for _, v := range os.Environ() {
		k, _, _ := strings.Cut(v, "=")
		if k == "PATH" || k == "FORKLAB_ROOT" || k == "API_SECRET" || k == "MANIFEST_KEY" || strings.HasPrefix(k, "KUASAR_") {
			cmd.Env = append(cmd.Env, v)
		}
	}
	cmd.Env = append(cmd.Env, "GOMAXPROCS=2", "GOGC=100")
	if os.Getenv("KUASAR_NATIVE_LEASE") == "1" {
		err = d.nativeLease(root, u, id, cmd)
		trace("native")
	} else {
		err = cmd.Start()
	}
	if err != nil {
		return err
	}
	started = true
	go func() {
		if err := cmd.Wait(); err != nil {
			fmt.Fprintf(os.Stderr, "delegated lease %s: %v\n", u, err)
		}
	}()
	return nil
}
func populated(root *os.Root, u string) (bool, error) {
	b, err := root.ReadFile(u + "/cgroup.events")
	if errors.Is(err, os.ErrNotExist) {
		if _, e := root.Stat(u); errors.Is(e, os.ErrNotExist) {
			return false, nil
		}
	}
	if err != nil {
		return false, err
	}
	var state string
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) > 0 && fields[0] == "populated" {
			if len(fields) != 2 || state != "" {
				return false, errors.New("ambiguous cgroup state")
			}
			state = fields[1]
		}
	}
	switch state {
	case "1":
		return true, nil
	case "0":
		return false, nil
	}
	return false, errors.New("unknown cgroup state")
}
func (d *delegatedRuns) list(ctx context.Context, pattern string) ([]Unit, error) {
	root, e := os.OpenRoot(d.parent)
	if e != nil {
		return nil, e
	}
	defer root.Close()
	names := []string{pattern}
	if pattern == d.prefix+"*.service" {
		names = nil
		entries, e := os.ReadDir(d.parent)
		if e != nil {
			return nil, e
		}
		if ctlLeaves() {
			children, err := os.ReadDir(d.parent + "/ctl")
			if err != nil {
				return nil, err
			}
			for _, child := range children {
				if !d.handles(child.Name()) {
					continue
				}
				if !child.IsDir() || !strings.HasSuffix(child.Name(), ".service.lease") {
					return nil, errors.New("unexpected control lease")
				}
				entries = append(entries, child)
			}
		}
		seen := map[string]bool{}
		for _, de := range entries {
			if d.handles(de.Name()) {
				n := de.Name()
				if flatRuns() {
					n = strings.TrimSuffix(n, ".lease")
				}
				if !seen[n] {
					names = append(names, n)
					seen[n] = true
				}
			}
		}
	}
	var units []Unit
	for _, u := range names {
		if !d.valid(u) {
			return nil, errors.New("invalid runner selector")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		on, err := runPopulated(root, u)
		if err != nil {
			return nil, err
		}
		if on {
			units = append(units, Unit{Name: u, ActiveState: "active", SubState: "running"})
		}
	}
	return units, nil
}

// A timed-out, never-assigned lease has no sandbox finalizer. Remove its
// empty descendants on Stop too, before releasing the run-specific lock.
// The normal finalizer still reads back liveness and repeats the empty check.
func (d *delegatedRuns) stop(ctx context.Context, u string) (result error) {
	if !d.valid(u) {
		return errors.New("invalid delegated runner")
	}
	defer d.lock(u)()
	root, err := os.OpenRoot(d.parent)
	if err != nil {
		return err
	}
	defer root.Close()
	defer func() {
		if result == nil {
			trace := cgTrace(u)
			result = pruneRun(ctx, root, u)
			trace("remove")
		}
	}()
	on, err := runPopulated(root, u)
	if err != nil || !on {
		return err
	}
	// Pin each process before checking its exact membership. Never signal by
	// numeric PID. Let the lease proxy cancel the shared task before escalation.
	b, err := root.ReadFile(leasePath(u) + "/cgroup.procs")
	if err != nil {
		return err
	}
	for _, v := range strings.Fields(string(b)) {
		pid, e := strconv.Atoi(v)
		if e != nil {
			return e
		}
		fd, e := unix.PidfdOpen(pid, 0)
		if errors.Is(e, unix.ESRCH) {
			continue
		}
		if e != nil {
			return e
		}
		want := "0::" + strings.TrimPrefix(d.parent, "/sys/fs/cgroup") + "/" + leasePath(u)
		data, e := os.ReadFile("/proc/" + v + "/cgroup")
		if e == nil && strings.TrimSpace(string(data)) != want {
			unix.Close(fd)
			return errors.New("lease process cgroup identity changed")
		}
		if e == nil {
			e = unix.PidfdSendSignal(fd, unix.SIGTERM, nil, 0)
		}
		unix.Close(fd)
		if e != nil && !errors.Is(e, unix.ESRCH) && !errors.Is(e, os.ErrNotExist) {
			return e
		}
	}
	cutoff := time.Now().Add(2 * time.Second)
	for {
		on, err = runPopulated(root, u)
		if err != nil || !on {
			return err
		}
		if time.Now().After(cutoff) {
			paths := []string{u}
			if flatRuns() {
				paths = append(paths, leasePath(u))
			}
			for _, path := range paths {
				f, e := root.OpenFile(path+"/cgroup.kill", os.O_WRONLY|syscall.O_NOFOLLOW, 0)
				if errors.Is(e, os.ErrNotExist) {
					continue
				}
				if e != nil {
					return e
				}
				_, e = f.WriteString("1")
				f.Close()
				if e != nil {
					return e
				}
			}
			cutoff = time.Now().Add(time.Second)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}

func enableEmptyRun(root *os.Root, u string) error {
	f, err := root.OpenFile(u+"/cgroup.subtree_control", os.O_WRONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	if _, err = f.WriteString("+cpu +memory"); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// Paired runs use two new, independently charged leaves. They share only
// the existing delegated service boundary. Never recycle an old leaf.
func flatRuns() bool { return os.Getenv("KUASAR_PAIRED_CGROUP") == "1" }

// Only trusted registration helpers live under ctl. Give each a new
// membership leaf, with the same shared host budget as the broker. VM
// leaves stay directly under the delegation with their own cpu/memory.
func ctlLeaves() bool { return os.Getenv("KUASAR_CONTROL_LEAVES") == "1" }
func leasePath(u string) string {
	if flatRuns() && ctlLeaves() {
		return "ctl/" + u + ".lease"
	}
	if flatRuns() {
		return u + ".lease"
	}
	return u + "/ctl"
}
func runPopulated(root *os.Root, u string) (bool, error) {
	on, e := populated(root, u)
	if on || e != nil || !flatRuns() {
		return on, e
	}
	return populated(root, leasePath(u))
}
func pruneRun(ctx context.Context, root *os.Root, u string) error {
	if flatRuns() {
		on, e := runPopulated(root, u)
		if e != nil {
			return e
		}
		if on {
			return errors.New("occupied cgroup pair")
		}
		if e = pruneEmptyCgroup(ctx, root, leasePath(u), root.Remove); e != nil {
			return e
		}
	}
	return pruneEmptyCgroup(ctx, root, u, root.Remove)
}
