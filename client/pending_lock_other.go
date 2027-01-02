//go:build !unix

package client

import "sync"

var fallbackStoreMu sync.Mutex

func (s *Store) withLock(fn func() error) error {
	fallbackStoreMu.Lock()
	defer fallbackStoreMu.Unlock()
	return fn()
}
