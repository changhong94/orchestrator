package orch

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// removeRetiredRunPID is called only after the durable owner has been fenced.
// A leftover tmpfs PID page can pin its dead memory cgroup (and its per-CPU
// accounting allocations) indefinitely. Do not unlink a live registration:
// OFD locks conflict with the POSIX lock held by the registration proxy, even
// when the caller and holder happen to share a process.
func removeRetiredRunPID(runRoot, runID string) error {
	if runID == "" || runID == "." || runID == ".." || filepath.Base(runID) != runID || strings.ContainsAny(runID, "/\\") {
		return fmt.Errorf("invalid retired run ID")
	}
	dir, err := unix.Open(filepath.Join(runRoot, "runners"), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(dir)
	name := runID + ".pid"
	fd, err := unix.Openat(dir, name, unix.O_RDWR|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("unsafe retired PID file")
	}
	lk := unix.Flock_t{Type: unix.F_WRLCK, Whence: 0, Start: 0, Len: 0}
	if err = unix.FcntlFlock(uintptr(fd), unix.F_OFD_SETLK, &lk); err != nil {
		return fmt.Errorf("retired PID file still locked: %w", err)
	}
	var current unix.Stat_t
	if err = unix.Fstatat(dir, name, &current, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	if current.Dev != st.Dev || current.Ino != st.Ino {
		return fmt.Errorf("retired PID file identity changed")
	}
	return unix.Unlinkat(dir, name, 0)
}
