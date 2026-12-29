package testutil

import "time"

// Eventually checks immediately and once more at the deadline.
// Callers supply the failure message with the last observed state.
func Eventually(timeout time.Duration, ready func() bool) bool {
	deadline := time.Now().Add(timeout)
	for !ready() {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}
		time.Sleep(min(5*time.Millisecond, remaining))
	}
	return true
}
