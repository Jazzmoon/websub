package types_test

import (
	"errors"
	"testing"

	"github.com/Jazzmoon/websub"
)

func TestDenialError(t *testing.T) {
	t.Parallel()

	for want, err := range map[string]*websub.DenialError{
		"websub: hub denied subscription to T":          {Topic: "T"},
		"websub: hub denied subscription to T: no room": {Topic: "T", Reason: "no room"},
	} {
		if err.Error() != want {
			t.Errorf("Error() = %q, want %q", err.Error(), want)
		}
		if !errors.Is(err, websub.ErrSubscriptionDenied) {
			t.Errorf("%v does not match ErrSubscriptionDenied", err)
		}
		if errors.Is(err, websub.ErrUnknownSubscription) {
			t.Errorf("%v matches ErrUnknownSubscription", err)
		}
	}
}

func TestStrings(t *testing.T) {
	t.Parallel()

	for got, want := range map[string]string{
		websub.ModeWebSub.String():        "websub",
		websub.ModePuSH04.String():        "push0.4",
		websub.StatePending.String():      "pending",
		websub.StateActive.String():       "active",
		websub.StateDenied.String():       "denied",
		websub.StateExpired.String():      "expired",
		websub.StateUnsubscribed.String(): "unsubscribed",
	} {
		if got != want {
			t.Errorf("String() = %q, want %q", got, want)
		}
	}
}
