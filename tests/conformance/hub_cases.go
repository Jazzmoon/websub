package conformance

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// Hub conformance cases.
//
// https://www.w3.org/TR/websub/#hub
var hubCases = []testCase{
	{name: "accepts a subscription request with 202", run: hubAccepts},
	{name: "refuses a malformed request", run: hubRefusesMalformed},
	{name: "refuses methods other than POST", run: hubRefusesOtherMethods},
	{name: "sends the required verification parameters", run: hubSendsVerification},
	{name: "does not store an unconfirmed subscription", run: hubRequiresConfirmation},
	{name: "clamps the requested lease", run: hubClampsLease},
	{name: "overrides an active subscription on re-subscribe", run: hubResubscribeOverrides},
	{name: "unsubscribes", run: hubUnsubscribes},
	{name: "denies through a validator", run: hubValidatorDenies},
	{name: "distributes content with the required headers", run: hubDistributesContent},
	{name: "signs content when a secret was given", run: hubSignsContent},
	{name: "forwards the topic's content type", run: hubForwardsContentType},
	{name: "accepts content posted directly", run: hubAcceptsDirectContent},
	{name: "does not deliver to an expired subscription", run: hubSkipsExpired},
	{name: "reports delivery failures", run: hubReportsDeliveryFailure},

	// Lease policy is where the two specs actually part ways.
	{name: "refuses a perpetual lease", modes: []websub.Mode{websub.ModeWebSub}, run: hubRefusesPerpetual},
	{name: "grants a lease when none was requested", modes: []websub.Mode{websub.ModeWebSub}, run: hubGrantsDefaultLease},
	{name: "grants a perpetual lease", modes: []websub.Mode{websub.ModePuSH04}, run: hubGrantsPerpetual},
	{name: "treats an omitted lease as permanent", modes: []websub.Mode{websub.ModePuSH04}, run: hubOmittedLeaseIsPermanent},
}

func hubAccepts(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)

	resp := env.Post(t, url.Values{
		"hub.mode":     {"subscribe"},
		"hub.callback": {sub.Callback()},
		"hub.topic":    {"https://example.com/feed"},
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("status = %d, want 202", resp.StatusCode)
	}
}

func hubRefusesMalformed(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)

	cases := map[string]url.Values{
		"no mode":             {"hub.callback": {"https://sub.example.com/cb"}, "hub.topic": {"https://example.com/feed"}},
		"unknown mode":        {"hub.mode": {"destroy"}, "hub.callback": {"https://sub.example.com/cb"}, "hub.topic": {"https://example.com/feed"}},
		"no callback":         {"hub.mode": {"subscribe"}, "hub.topic": {"https://example.com/feed"}},
		"no topic":            {"hub.mode": {"subscribe"}, "hub.callback": {"https://sub.example.com/cb"}},
		"relative callback":   {"hub.mode": {"subscribe"}, "hub.callback": {"/cb"}, "hub.topic": {"https://example.com/feed"}},
		"non http callback":   {"hub.mode": {"subscribe"}, "hub.callback": {"ftp://sub.example.com/cb"}, "hub.topic": {"https://example.com/feed"}},
		"negative lease":      {"hub.mode": {"subscribe"}, "hub.callback": {"https://sub.example.com/cb"}, "hub.topic": {"https://example.com/feed"}, "hub.lease_seconds": {"-1"}},
		"non numeric lease":   {"hub.mode": {"subscribe"}, "hub.callback": {"https://sub.example.com/cb"}, "hub.topic": {"https://example.com/feed"}, "hub.lease_seconds": {"soon"}},
		"oversized secret":    {"hub.mode": {"subscribe"}, "hub.callback": {"https://sub.example.com/cb"}, "hub.topic": {"https://example.com/feed"}, "hub.secret": {strings.Repeat("x", websub.MaxSecretLength+1)}},
		"publish with no url": {"hub.mode": {"publish"}},
	}
	for name, form := range cases {
		t.Run(name, func(t *testing.T) {
			if resp := env.Post(t, form); resp.StatusCode != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", resp.StatusCode)
			}
		})
	}
}

func hubRefusesOtherMethods(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)

	req, err := http.NewRequestWithContext(testContext(t), http.MethodGet, env.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status = %d, want 405", resp.StatusCode)
	}
}

func hubSendsVerification(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)
	topic := "https://example.com/feed"

	env.Post(t, url.Values{
		"hub.mode":     {"subscribe"},
		"hub.callback": {sub.Callback()},
		"hub.topic":    {topic},
	})

	q := sub.ExpectVerification(t)
	if got := q.Get("hub.mode"); got != "subscribe" {
		t.Errorf("hub.mode = %q, want subscribe", got)
	}
	if got := q.Get("hub.topic"); got != topic {
		t.Errorf("hub.topic = %q, want %q", got, topic)
	}
	if q.Get("hub.challenge") == "" {
		t.Error("hub.challenge is missing")
	}
	// A hub must always say how long the subscription lasts.
	if q.Get("hub.lease_seconds") == "" && mode == websub.ModeWebSub {
		t.Error("hub.lease_seconds is missing")
	}
}

func hubRequiresConfirmation(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)
	sub.Confirm = false
	topic := "https://example.com/feed"

	env.Post(t, url.Values{
		"hub.mode":     {"subscribe"},
		"hub.callback": {sub.Callback()},
		"hub.topic":    {topic},
	})
	sub.ExpectVerification(t)
	env.Settle(t)

	subs, err := env.Hub.Subscriptions(testContext(t), topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 0 {
		t.Errorf("the hub stored %d subscriptions despite a refused verification", len(subs))
	}
}

func hubClampsLease(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode, websub.WithLeaseBounds(time.Hour, 2*time.Hour))

	cases := map[string]struct {
		requested string
		want      time.Duration
	}{
		"below the minimum": {"60", time.Hour},
		"above the maximum": {"999999", 2 * time.Hour},
		"inside the bounds": {"5400", 90 * time.Minute},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			sub := newFakeSubscriber(t)
			form := url.Values{
				"hub.mode":     {"subscribe"},
				"hub.callback": {sub.Callback()},
				"hub.topic":    {"https://example.com/feed"},
			}
			if tc.requested != "" {
				form.Set("hub.lease_seconds", tc.requested)
			}
			env.Post(t, form)

			q := sub.ExpectVerification(t)
			seconds, err := strconv.Atoi(q.Get("hub.lease_seconds"))
			if err != nil {
				t.Fatalf("hub.lease_seconds = %q", q.Get("hub.lease_seconds"))
			}
			if got := time.Duration(seconds) * time.Second; got != tc.want {
				t.Errorf("granted lease = %v, want %v", got, tc.want)
			}
		})
	}
}

func hubRefusesPerpetual(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)

	// WebSub forbids perpetual leases outright.
	resp := env.Post(t, url.Values{
		"hub.mode":          {"subscribe"},
		"hub.callback":      {sub.Callback()},
		"hub.topic":         {"https://example.com/feed"},
		"hub.lease_seconds": {"0"},
	})
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
}

// hubGrantsDefaultLease covers WebSub forbidding perpetual subscriptions:
// a subscriber that says nothing about a lease still gets a finite one.
func hubGrantsDefaultLease(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode, websub.WithLeaseBounds(time.Hour, 2*time.Hour))
	sub := newFakeSubscriber(t)

	env.Post(t, url.Values{
		"hub.mode":     {"subscribe"},
		"hub.callback": {sub.Callback()},
		"hub.topic":    {"https://example.com/feed"},
	})

	q := sub.ExpectVerification(t)
	seconds, err := strconv.Atoi(q.Get("hub.lease_seconds"))
	if err != nil {
		t.Fatalf("hub.lease_seconds = %q, want a number", q.Get("hub.lease_seconds"))
	}
	if got := time.Duration(seconds) * time.Second; got != 2*time.Hour {
		t.Errorf("granted lease = %v, want the configured maximum", got)
	}
}

// hubOmittedLeaseIsPermanent covers the 0.4 reading of the same request:
// no lease means the subscription never expires.
func hubOmittedLeaseIsPermanent(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)
	topic := "https://example.com/feed"

	env.subscribe(t, sub, topic, nil)

	subs, err := env.Hub.Subscriptions(testContext(t), topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 {
		t.Fatalf("the hub holds %d subscriptions, want 1", len(subs))
	}
	if !subs[0].ExpiresAt.IsZero() {
		t.Errorf("ExpiresAt = %v, want zero", subs[0].ExpiresAt)
	}
}

func hubGrantsPerpetual(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)
	topic := "https://example.com/feed"

	resp := env.Post(t, url.Values{
		"hub.mode":          {"subscribe"},
		"hub.callback":      {sub.Callback()},
		"hub.topic":         {topic},
		"hub.lease_seconds": {"0"},
	})
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}
	sub.ExpectVerification(t)
	env.Settle(t)

	subs, err := env.Hub.Subscriptions(testContext(t), topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 {
		t.Fatalf("the hub holds %d subscriptions, want 1", len(subs))
	}
	if !subs[0].ExpiresAt.IsZero() {
		t.Errorf("ExpiresAt = %v, want zero for a permanent subscription", subs[0].ExpiresAt)
	}
}

func hubResubscribeOverrides(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)
	topic := "https://example.com/feed"

	for _, lease := range []string{"3600", "7200"} {
		env.subscribe(t, sub, topic, url.Values{"hub.lease_seconds": {lease}})
	}

	subs, err := env.Hub.Subscriptions(testContext(t), topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 {
		t.Fatalf("the hub holds %d subscriptions, want the second to override the first", len(subs))
	}
	if subs[0].Lease != 2*time.Hour {
		t.Errorf("lease = %v, want the value from the second request", subs[0].Lease)
	}
}

func hubUnsubscribes(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)
	topic := "https://example.com/feed"

	env.subscribe(t, sub, topic, nil)
	env.Post(t, url.Values{
		"hub.mode":     {"unsubscribe"},
		"hub.callback": {sub.Callback()},
		"hub.topic":    {topic},
	})

	if got := sub.ExpectVerification(t).Get("hub.mode"); got != "unsubscribe" {
		t.Errorf("verification hub.mode = %q, want unsubscribe", got)
	}
	env.Settle(t)

	subs, err := env.Hub.Subscriptions(testContext(t), topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 0 {
		t.Errorf("the hub still holds %d subscriptions", len(subs))
	}
}

func hubValidatorDenies(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	env.Hub.AddValidator(func(sub *websub.HubSubscription) (bool, string) {
		return false, "this hub does not serve that topic"
	})

	sub := newFakeSubscriber(t)
	resp := env.Post(t, url.Values{
		"hub.mode":     {"subscribe"},
		"hub.callback": {sub.Callback()},
		"hub.topic":    {"https://example.com/feed"},
	})
	// The request itself was well formed, so it is accepted and the outcome
	// is reported to the callback.
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("status = %d, want 202", resp.StatusCode)
	}

	q := sub.ExpectVerification(t)
	if got := q.Get("hub.mode"); got != "denied" {
		t.Errorf("hub.mode = %q, want denied", got)
	}
	if got := q.Get("hub.reason"); got != "this hub does not serve that topic" {
		t.Errorf("hub.reason = %q", got)
	}
}

func hubDistributesContent(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)
	topic := "https://example.com/feed"

	env.subscribe(t, sub, topic, nil)
	if err := env.Hub.Publish(testContext(t), topic, "text/plain", []byte("payload")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	got := sub.ExpectDelivery(t)
	if got.Body != "payload" {
		t.Errorf("body = %q", got.Body)
	}

	base, err := url.Parse(env.URL)
	if err != nil {
		t.Fatal(err)
	}
	var sawHub, sawSelf bool
	for _, l := range websub.ParseLinkHeader(got.Links, base) {
		if l.HasRel("hub") && l.URL == env.URL {
			sawHub = true
		}
		if l.HasRel("self") && l.URL == topic {
			sawSelf = true
		}
	}
	if !sawHub {
		t.Errorf("no rel=hub Link header pointing at the hub: %q", got.Links)
	}
	if !sawSelf {
		t.Errorf("no rel=self Link header pointing at the topic: %q", got.Links)
	}
}

func hubSignsContent(t *testing.T, cfg Config, mode websub.Mode) {
	for _, alg := range []websub.SignatureAlgorithm{websub.SHA1, websub.SHA256, websub.SHA384, websub.SHA512} {
		t.Run(string(alg), func(t *testing.T) {
			env := newHubEnv(t, cfg, mode, websub.WithSignatureAlgorithm(alg))
			sub := newFakeSubscriber(t)
			topic := "https://example.com/feed"

			env.subscribe(t, sub, topic, url.Values{"hub.secret": {"shared"}})
			if err := env.Hub.Publish(testContext(t), topic, "text/plain", []byte("payload")); err != nil {
				t.Fatalf("Publish: %v", err)
			}

			got := sub.ExpectDelivery(t)
			if !strings.HasPrefix(got.Signature, string(alg)+"=") {
				t.Errorf("signature = %q, want a %s digest", got.Signature, alg)
			}
			if err := websub.Verify(got.Signature, "shared", []byte("payload")); err != nil {
				t.Errorf("the hub's signature does not verify: %v", err)
			}
		})
	}
}

func hubForwardsContentType(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)

	// The hub fetches the topic itself, so the content type must come from
	// the topic's own response rather than being invented.
	topic := newFakeTopic(t, env.URL)
	topic.SetContent(`<feed xmlns="http://www.w3.org/2005/Atom">fresh</feed>`)

	env.subscribe(t, sub, topic.URL(), nil)
	if err := env.Hub.Publish(testContext(t), topic.URL(), "", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	got := sub.ExpectDelivery(t)
	if !strings.HasPrefix(got.ContentType, "application/atom+xml") {
		t.Errorf("content type = %q, want the topic's own", got.ContentType)
	}
	if !strings.Contains(got.Body, "fresh") {
		t.Errorf("body = %q, want the fetched content", got.Body)
	}
}

func hubAcceptsDirectContent(t *testing.T, cfg Config, mode websub.Mode) {
	env := newHubEnv(t, cfg, mode)
	sub := newFakeSubscriber(t)
	topic := "https://example.com/feed"

	env.subscribe(t, sub, topic, nil)

	// A publisher posting content directly names its topic in a self link.
	req, err := http.NewRequestWithContext(testContext(t), http.MethodPost, env.URL, strings.NewReader(`{"posted":true}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Add("Link", "<"+topic+`>; rel="self"`)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.Fatalf("status = %d, want 2xx", resp.StatusCode)
	}

	got := sub.ExpectDelivery(t)
	if got.Body != `{"posted":true}` {
		t.Errorf("body = %q", got.Body)
	}
	if !strings.HasPrefix(got.ContentType, "application/json") {
		t.Errorf("content type = %q", got.ContentType)
	}
}

func hubSkipsExpired(t *testing.T, cfg Config, mode websub.Mode) {
	store := websub.NewMemoryStore()
	env := newHubEnv(t, cfg, mode, websub.WithStore(store))
	sub := newFakeSubscriber(t)
	topic := "https://example.com/feed"

	ctx := testContext(t)
	err := store.Save(ctx, websub.Subscription{
		Topic:     topic,
		Callback:  sub.Callback(),
		Lease:     time.Hour,
		ExpiresAt: time.Now().Add(-time.Minute),
		State:     websub.StateActive,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := env.Hub.Publish(ctx, topic, "text/plain", []byte("payload")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	sub.ExpectNoDelivery(t, "the lease had expired")

	remaining, err := store.ListByTopic(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Errorf("the expired subscription was not cleaned up: %+v", remaining)
	}
}

func hubReportsDeliveryFailure(t *testing.T, cfg Config, mode websub.Mode) {
	store := websub.NewMemoryStore()
	env := newHubEnv(t, cfg, mode, websub.WithStore(store))

	sub := newFakeSubscriber(t)
	sub.DeliveryStatus = http.StatusInternalServerError
	topic := "https://example.com/feed"

	ctx := testContext(t)
	err := store.Save(ctx, websub.Subscription{Topic: topic, Callback: sub.Callback(), State: websub.StateActive})
	if err != nil {
		t.Fatal(err)
	}

	if err := env.Hub.Publish(ctx, topic, "text/plain", []byte("payload")); err == nil {
		t.Error("Publish returned nil despite the delivery failing")
	}
	sub.ExpectDelivery(t)
}
