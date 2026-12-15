package launcher

import (
	"encoding/json"
	"errors"
	"golang.org/x/sys/unix"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// A unique run owns a new VMM leaf, never a recycled tenant cgroup.
// The native peer takes its own PID lock and proves placement before handoff.
func (d *delegatedRuns) nativeLease(root *os.Root, u, id string, cmd *exec.Cmd) error {
	trace := cgTrace(u)
	helper := os.Getenv("KUASAR_NATIVE_RUN_PROXY")
	manager := os.Getenv("KUASAR_SHARED_RUN_SOCKET")
	if !filepath.IsAbs(helper) || !filepath.IsAbs(manager) || !d.valid(u) || u != d.prefix+id+".service" {
		return errors.New("invalid native lease endpoints")
	}
	var st unix.Stat_t
	if err := unix.Lstat(helper, &st); err != nil {
		return err
	}
	if st.Uid != 0 || st.Mode&0022 != 0 || st.Mode&unix.S_IFMT != unix.S_IFREG {
		return errors.New("unsafe native helper")
	}
	for _, file := range []string{"cgroup.controllers", "cgroup.subtree_control"} {
		dir := u
		if flatRuns() {
			dir = "."
		}
		data, err := root.ReadFile(dir + "/" + file)
		if err != nil {
			return err
		}
		fields := " " + strings.Join(strings.Fields(string(data)), " ") + " "
		if !strings.Contains(fields, " cpu ") || !strings.Contains(fields, " memory ") {
			return errors.New("missing run controllers")
		}
	}
	vmPath := u + "/vmm"
	ctlPath := u
	if flatRuns() {
		vmPath = u
		ctlPath = leasePath(u)
	} else if err := root.Mkdir(u+"/vmm", 0755); err != nil {
		return err
	}
	trace("vmm")
	for _, leaf := range []string{ctlPath, vmPath} {
		b, err := root.ReadFile(leaf + "/cgroup.procs")
		if err != nil {
			return err
		}
		if len(strings.TrimSpace(string(b))) != 0 {
			return errors.New("occupied run cgroup")
		}
	}
	vm, err := root.Open(vmPath)
	if err != nil {
		return err
	}
	defer vm.Close()
	var fs unix.Statfs_t
	if err = unix.Fstatfs(int(vm.Fd()), &fs); err != nil {
		return err
	}
	if fs.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("invalid vm hierarchy")
	}
	pid := filepath.Join(d.runtime, "runners", id+".pid")
	sock := filepath.Join(d.runtime, "node.sock")
	raw, err := json.Marshal(struct {
		RunID, Pidfile, Socket string
		Env                    []string
	}{id, pid, sock, cmd.Env})
	if err != nil {
		return err
	}
	defer clear(raw)
	fd, err := unix.MemfdCreate("native-registration", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return err
	}
	req := os.NewFile(uintptr(fd), "registration")
	defer req.Close()
	if _, err = req.WriteAt(raw, 0); err != nil {
		return err
	}
	if _, err = unix.FcntlInt(req.Fd(), unix.F_ADD_SEALS, unix.F_SEAL_WRITE|unix.F_SEAL_SHRINK|unix.F_SEAL_GROW|unix.F_SEAL_SEAL); err != nil {
		return err
	}
	lock, err := os.OpenFile(pid, os.O_RDWR|os.O_CREATE|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	cmd.Path = helper
	cmd.Args = []string{helper, manager, sock, "3", "4", "5", "0::" + strings.TrimPrefix(d.parent, "/sys/fs/cgroup") + "/" + leasePath(u) + "\n"}
	cmd.ExtraFiles = []*os.File{req, vm, lock}
	trace("seal")
	err = cmd.Start()
	trace("clone")
	return err
}
