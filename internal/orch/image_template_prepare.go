package orch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/kuasar-sandbox/orchestrator/internal/api"
	"golang.org/x/sys/unix"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"
)

// Preparation is a product admission barrier, never a benchmark-only warmup.
// A separate template manager should own this lifecycle in a multi-node system.
// The command is operator configured (no shell), credentials travel on stdin.
// Its seed requests carry custom checkpoint metadata and cannot recurse here.
func (o *Orchestrator) ensureImageTemplate(ctx context.Context, req api.CreateReq) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	c := o.cfg.ImageTemplatePreparation
	if !filepath.IsAbs(c.Directory) || filepath.Clean(c.Directory) != c.Directory || c.Directory == "/" || len(c.Command) == 0 || !filepath.IsAbs(c.Command[0]) {
		return "", fmt.Errorf("invalid image template preparation configuration")
	}
	if err := os.MkdirAll(c.Directory, 0700); err != nil {
		return "", err
	}
	var st unix.Stat_t
	if err := unix.Lstat(c.Directory, &st); err != nil {
		return "", err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0777 != 0700 || st.Uid != uint32(os.Geteuid()) {
		return "", fmt.Errorf("template preparation directory must be private and owner controlled")
	}
	// Include preparation command/policy so changing the policy cannot silently
	// reuse a catalog made under a different configuration.
	identity, _ := json.Marshal([]any{req.TemplateID, req.APIKey, c.Command})
	digest := sha256.Sum256(identity)
	clear(identity)
	path := filepath.Join(c.Directory, fmt.Sprintf("%x.json", digest))
	lock, err := os.OpenFile(path+".admission.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return "", err
	}
	defer lock.Close()
	for {
		err = unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if err != unix.EWOULDBLOCK {
			return "", err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	defer unix.Flock(int(lock.Fd()), unix.LOCK_UN)
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("invalid prepared template catalog")
		}
		return path, nil
	} else if !os.IsNotExist(err) {
		return "", err
	}
	payload, _ := json.Marshal(map[string]string{"template_id": req.TemplateID, "api_key": req.APIKey, "output": path})
	defer clear(payload)
	cmd := exec.CommandContext(ctx, c.Command[0], c.Command[1:]...)
	cmd.Stdin = bytes.NewReader(payload)
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 15 * time.Second
	// Do not return subprocess stderr: a third-party manager may print secrets.
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("image template preparation failed: %w", err)
	}
	if info, err := os.Lstat(path); err != nil {
		return "", fmt.Errorf("template manager did not publish catalog: %w", err)
	} else if !info.Mode().IsRegular() {
		return "", fmt.Errorf("invalid prepared template catalog")
	}
	// Caller revalidates image, credential, idle state and identity-renewal policy.
	return path, nil
}
