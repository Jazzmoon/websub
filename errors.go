package websub

import "errors"

// Sentinel errors returned by this package. Compare with [errors.Is]; the
// errors returned to callers usually wrap these with more detail.
var (
	// ErrDiscoveryFailed means no hub and topic pair could be found for a
	// URL, either because the document advertised neither or because it
	// could not be fetched.
	ErrDiscoveryFailed = errors.New("websub: could not discover hub/topic")

	// ErrInvalidSignature means a content distribution request carried an
	// X-Hub-Signature that did not match the body, or omitted the header
	// entirely on a subscription that was created with a secret.
	ErrInvalidSignature = errors.New("websub: signature verification failed")

	// ErrSubscriptionDenied means the hub rejected the subscription, either
	// with a non-2xx response to the request or with a denial notification
	// delivered to the callback afterward.
	ErrSubscriptionDenied = errors.New("websub: hub denied subscription")

	// ErrLeaseOutOfRange means the requested lease fell outside the bounds
	// the hub is configured to accept and could not be clamped.
	ErrLeaseOutOfRange = errors.New("websub: requested lease outside allowed range")

	// ErrUnknownSubscription means a verification challenge or content
	// distribution request arrived for a topic and callback the subscriber
	// has no pending or active subscription for.
	ErrUnknownSubscription = errors.New("websub: no such subscription")
)

// DenialError is returned when a hub denies a subscription. WebSub allows a
// hub to state a reason, which is carried here when one was given.
//
// https://www.w3.org/TR/websub/#subscriber-receives-denial
type DenialError struct {
	Topic  string
	Reason string
}

func (e *DenialError) Error() string {
	if e.Reason == "" {
		return "websub: hub denied subscription to " + e.Topic
	}
	return "websub: hub denied subscription to " + e.Topic + ": " + e.Reason
}

func (e *DenialError) Is(target error) bool { return target == ErrSubscriptionDenied }
