// Package e2e runs the publisher, hub, and subscriber against each other over
// HTTP, on every store this repository ships.
//
// The redis and postgres cases need Docker, or REDIS_URL and POSTGRES_URL
// pointing at servers to use. Without either they are skipped, unless
// E2E_REQUIRE_BACKENDS is set.
//
//	go test ./... -race
package e2e
