//go:build unix

package client

import (
	"fmt"
	"os"
	"syscall"
)

// withLock acquires an exclusive advisory lock on <pending.json>.lock for the
// duration of fn. Opening a fresh file descriptor per call makes flock serialize
// both concurrent goroutines in the same process and concurrent OS processes.
func (s *Store) withLock(fn func() error) error {
	lockPath := s.path + ".lock"
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("client: open lock file %s: %w", lockPath, err)
	}
	defer f.Close()

	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("client: lock %s: %w", lockPath, err)
	}
	defer func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }()

	return fn()
}
