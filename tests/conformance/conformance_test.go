package conformance_test

import (
	"testing"

	"github.com/Jazzmoon/websub/tests/conformance"
)

// TestConformance runs the shared spec suite against the core handlers with
// no router in between. Each adapter module runs the same cases through its
// own wrapper, so a failure here is a protocol bug and a failure there is a
// wrapping bug.
func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, conformance.Config{})
}
