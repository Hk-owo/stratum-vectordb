package gcbarrier

import "context"

// DefaultMaintenanceConcurrency is the default node-wide cap on concurrent
// background maintenance tasks (tri-color GC cycles, index compactions) when
// NewMaintenanceBudget receives a non-positive limit.
const DefaultMaintenanceConcurrency = 2

// MaintenanceBudget bounds how many heavy background storage maintenance tasks
// may run concurrently on one node, preventing GC and index compaction from
// competing for disk I/O and starving online queries or writes.
//
// A nil *MaintenanceBudget imposes no limit (Acquire returns a no-op release).
type MaintenanceBudget struct {
	sem chan struct{}
}

// NewMaintenanceBudget constructs a MaintenanceBudget with the given concurrency
// limit (defaulting to DefaultMaintenanceConcurrency when limit <= 0).
func NewMaintenanceBudget(limit int) *MaintenanceBudget {
	if limit <= 0 {
		limit = DefaultMaintenanceConcurrency
	}
	return &MaintenanceBudget{
		sem: make(chan struct{}, limit),
	}
}

// Acquire waits for a maintenance slot or returns ctx.Err() if cancelled.
// Callers must invoke the returned release function exactly once.
func (b *MaintenanceBudget) Acquire(ctx context.Context) (func(), error) {
	if b == nil {
		return func() {}, nil
	}
	select {
	case b.sem <- struct{}{}:
		released := false
		return func() {
			if !released {
				released = true
				<-b.sem
			}
		}, nil
	case <-ctx.Done():
		return func() {}, ctx.Err()
	}
}

// TryAcquire attempts to acquire a maintenance slot without blocking.
func (b *MaintenanceBudget) TryAcquire() (func(), bool) {
	if b == nil {
		return func() {}, true
	}
	select {
	case b.sem <- struct{}{}:
		released := false
		return func() {
			if !released {
				released = true
				<-b.sem
			}
		}, true
	default:
		return func() {}, false
	}
}

// Limit returns the maximum number of concurrent slots, or 0 for a nil budget.
func (b *MaintenanceBudget) Limit() int {
	if b == nil {
		return 0
	}
	return cap(b.sem)
}

// InFlight returns the number of currently occupied maintenance slots.
func (b *MaintenanceBudget) InFlight() int {
	if b == nil {
		return 0
	}
	return len(b.sem)
}
