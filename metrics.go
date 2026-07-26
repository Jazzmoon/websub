package websub

// Hooks are optional callbacks a [Hub] invokes as it works, for metrics or
// auditing. Any nil field is skipped, so set only the ones you need.
//
// Hooks run on the goroutine handling the event, including delivery
// goroutines. Keep them cheap and do not block in them.
type Hooks struct {
	// OnSubscribe fires after a subscription is verified and stored.
	OnSubscribe func(sub HubSubscription)

	// OnUnsubscribe fires after a subscription is verified as removed.
	OnUnsubscribe func(sub HubSubscription)

	// OnPublish fires once per publish, before any delivery is attempted.
	OnPublish func(topic string)

	// OnDeliveryFailure fires for each delivery attempt that fails, so it
	// can fire several times for one subscriber across retries.
	OnDeliveryFailure func(sub HubSubscription, err error)
}

// WithHooks attaches metric callbacks to a hub.
func WithHooks(h Hooks) HubOption { return hooksOption{h} }

type hooksOption struct{ h Hooks }

func (o hooksOption) applyHub(c *hubConfig) { c.hooks = o.h }

func (h Hooks) subscribe(sub HubSubscription) {
	if h.OnSubscribe != nil {
		h.OnSubscribe(sub)
	}
}

func (h Hooks) unsubscribe(sub HubSubscription) {
	if h.OnUnsubscribe != nil {
		h.OnUnsubscribe(sub)
	}
}

func (h Hooks) publish(topic string) {
	if h.OnPublish != nil {
		h.OnPublish(topic)
	}
}

func (h Hooks) deliveryFailure(sub HubSubscription, err error) {
	if h.OnDeliveryFailure != nil {
		h.OnDeliveryFailure(sub, err)
	}
}
