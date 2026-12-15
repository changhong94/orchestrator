package orch

import (
	"golang.org/x/sys/unix"
	"os"
	"path/filepath"
	"testing"
)

func TestRetiredPIDCleanup(t *testing.T) {
	root := t.TempDir()
	d := filepath.Join(root, "runners")
	os.Mkdir(d, 0700)
	p := filepath.Join(d, "sr-test.pid")
	if err := removeRetiredRunPID(root, "sr-test"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("123\n"), 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	lk := unix.Flock_t{Type: unix.F_WRLCK, Whence: 0, Len: 0}
	if err = unix.FcntlFlock(f.Fd(), unix.F_SETLK, &lk); err != nil {
		t.Fatal(err)
	}
	if err = removeRetiredRunPID(root, "sr-test"); err == nil {
		t.Fatal("removed live locked PID")
	}
	if _, err = os.Stat(p); err != nil {
		t.Fatal(err)
	}
	lk.Type = unix.F_UNLCK
	unix.FcntlFlock(f.Fd(), unix.F_SETLK, &lk)
	if err = removeRetiredRunPID(root, "sr-test"); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(p); !os.IsNotExist(err) {
		t.Fatal("PID remains", err)
	}
	outside := filepath.Join(root, "outside")
	os.WriteFile(outside, []byte("keep"), 0600)
	os.Symlink(outside, p)
	if err = removeRetiredRunPID(root, "sr-test"); err == nil {
		t.Fatal("followed symlink")
	}
	if b, _ := os.ReadFile(outside); string(b) != "keep" {
		t.Fatal("changed outside file")
	}
	if err = removeRetiredRunPID(root, "../outside"); err == nil {
		t.Fatal("accepted traversal")
	}
}
