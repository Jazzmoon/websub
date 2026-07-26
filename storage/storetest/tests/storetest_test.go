// Package tests runs the storage conformance suite against the in-memory
// store from core.
//
// The point is not to test that store again, which core already does. It is
// to prove the suite itself is satisfiable: a case that no correct backend
// can pass is a bug in the suite, and it should fail here rather than in
// somebody's pull request adding a backend.
package tests

import (
	"testing"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/storage/storetest"
)

func TestMemoryStore(t *testing.T) {
	t.Parallel()

	storetest.Run(t, func(t *testing.T) websub.SubscriptionStore {
		return websub.NewMemoryStore()
	})
}
