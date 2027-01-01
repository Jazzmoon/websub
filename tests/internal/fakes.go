package internal

import (
	"testing"
	"time"
)

// WaitFor polls until cond holds, which beats sleeping for a fixed time that
// is either flaky or slow.
func WaitFor(t *testing.T, why string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", why)
}
