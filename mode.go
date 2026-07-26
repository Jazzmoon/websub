package websub

import "time"

// Mode selects which specification applies where WebSub and PubSubHubbub
// 0.4 differ. The public API is the same under either one.
type Mode int

const (
	// ModeWebSub applies W3C WebSub semantics: leases are always finite and
	// verification is always asynchronous.
	//
	// https://www.w3.org/TR/websub/
	ModeWebSub Mode = iota

	// ModePuSH04 applies PubSubHubbub 0.4 semantics: a subscription with no
	// lease is permanent, and synchronous verification is tolerated.
	//
	// https://pubsubhubbub.github.io/PubSubHubbub/pubsubhubbub-core-0.4.html
	ModePuSH04
)

// DefaultLease is requested when the caller does not specify one. It matches
// the 10 day value PubSubHubbub 0.4 suggests, which sits inside the range
// hubs commonly accept.
const DefaultLease = 10 * 24 * time.Hour

// String implements [fmt.Stringer].
func (m Mode) String() string {
	switch m {
	case ModePuSH04:
		return "push0.4"
	default:
		return "websub"
	}
}

// modeRules is the spec delta table. Every behavioral difference between the
// two specs is a field here, so the deltas stay auditable in one file
// instead of scattered as mode checks across the package.
type modeRules struct {
	// leaseRequired means a subscription must carry a finite lease. WebSub
	// requires one; 0.4 lets the subscriber omit it.
	leaseRequired bool

	// permanentSubscriptions means an omitted lease never expires.
	permanentSubscriptions bool

	// defaultLease is granted when nothing else specifies a duration.
	defaultLease time.Duration

	// discoveryBestEffort means the mechanisms below the Link header (HTML
	// <link>, Atom, RSS) are optional rather than a required fallback chain.
	discoveryBestEffort bool

	// acceptSyncVerification means a hub may confirm a subscription in its
	// response instead of with a separate GET challenge. Async is still
	// preferred when both are available.
	acceptSyncVerification bool
}

var modeTable = map[Mode]modeRules{
	ModeWebSub: {
		leaseRequired: true,
		defaultLease:  DefaultLease,
	},
	ModePuSH04: {
		permanentSubscriptions: true,
		defaultLease:           DefaultLease,
		discoveryBestEffort:    true,
		acceptSyncVerification: true,
	},
}

// rules returns the deltas for m. Values outside the defined constants fall
// back to [ModeWebSub].
func (m Mode) rules() modeRules {
	if r, ok := modeTable[m]; ok {
		return r
	}
	return modeTable[ModeWebSub]
}
