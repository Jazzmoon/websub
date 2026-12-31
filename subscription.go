package websub

import "time"

// SubscriptionState tracks a subscription through the verification of intent
// handshake.
//
// https://www.w3.org/TR/websub/#verifying-intent
type SubscriptionState int

const (
	// StatePending means the hub accepted the request but has not yet
	// verified intent. WebSub hubs answer with 202 Accepted and verify out
	// of band, so this is the state Subscribe normally returns in.
	StatePending SubscriptionState = iota

	// StateActive means the hub verified intent and the subscription is
	// receiving content.
	StateActive

	// StateDenied means the hub refused the subscription, either in its
	// response or with a later denial notification to the callback.
	StateDenied

	// StateExpired means the lease elapsed without renewal.
	StateExpired

	// StateUnsubscribed means the subscription was torn down, either by the
	// subscriber or by the hub.
	StateUnsubscribed
)

// String implements [fmt.Stringer].
func (s SubscriptionState) String() string {
	switch s {
	case StateActive:
		return "active"
	case StateDenied:
		return "denied"
	case StateExpired:
		return "expired"
	case StateUnsubscribed:
		return "unsubscribed"
	default:
		return "pending"
	}
}

// Subscription is one subscriber's registration for one topic at one hub.
//
// It is a snapshot, safe to copy and to hand to a [SubscriptionStore]. It is
// not updated in place as the handshake proceeds; use [Subscriber.Await] or
// [Subscriber.Subscriptions] to read current state.
type Subscription struct {
	// Topic is the canonical topic URL, as resolved by discovery. This is
	// the self URL the publisher advertises, which is not always the URL
	// discovery started from.
	Topic string

	// Hub is the hub URL that serves Topic.
	Hub string

	// Callback is the subscriber URL the hub delivers to. It carries the
	// per-subscription path segment the subscriber generates, so two
	// subscriptions never share a callback.
	Callback string

	// Secret is the shared key used to sign content distribution requests.
	// Empty means the subscription is unauthenticated. WebSub caps this at
	// 200 bytes and requires HTTPS callbacks when it is set.
	//
	// https://www.w3.org/TR/websub/#authenticated-content-distribution
	Secret string

	// Lease is the duration the hub granted, which may be shorter than the
	// duration requested. Zero means permanent, which only [ModePuSH04]
	// allows.
	Lease time.Duration

	// ExpiresAt is when the lease elapses. Zero for permanent subscriptions.
	ExpiresAt time.Time

	// State is the handshake state at the time this snapshot was taken.
	State SubscriptionState
}

// Expired reports whether the lease elapsed as of now. Permanent
// subscriptions never expire.
func (s Subscription) Expired(now time.Time) bool {
	if s.ExpiresAt.IsZero() {
		return false
	}
	return now.After(s.ExpiresAt)
}

// HubSubscription is a subscription as tracked by a [Hub], with the delivery
// bookkeeping a subscriber has no reason to carry.
type HubSubscription struct {
	Subscription

	// CreatedAt is when the hub first verified this subscription.
	CreatedAt time.Time

	// LastDelivery is when the hub last attempted delivery, zero if never.
	LastDelivery time.Time

	// LastStatus is the HTTP status of the last delivery attempt, zero if
	// the attempt failed before a response arrived.
	LastStatus int

	// Failures counts consecutive failed deliveries. It resets on success
	// and drives retry backoff.
	Failures int
}
