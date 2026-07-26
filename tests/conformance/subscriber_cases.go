package conformance

import (
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// Subscriber conformance cases.
//
// https://www.w3.org/TR/websub/#conformance-classes
var subscriberCases = []testCase{
	{name: "discovers hub and topic", run: subscriberDiscovers},
	{name: "sends the required subscription parameters", run: subscriberSendsParameters},
	{name: "uses the self URL as the topic", run: subscriberUsesSelfURL},
	{name: "answers the verification challenge", run: subscriberAnswersChallenge},
	{name: "echoes the challenge with a safe media type", run: subscriberEchoesSafely},
	{name: "refuses verification for an unknown subscription", run: subscriberRefusesUnknown},
	{name: "refuses verification for another topic", run: subscriberRefusesOtherTopic},
	{name: "refuses verification for a mode it did not request", run: subscriberRefusesOtherMode},
	{name: "honors the lease the hub grants", run: subscriberHonorsGrantedLease},
	{name: "receives content", run: subscriberReceivesContent},
	{name: "verifies signed content", run: subscriberVerifiesSignature},
	{name: "drops content that fails verification", run: subscriberDropsBadSignature},
	{name: "ignores content before verification", run: subscriberIgnoresEarlyContent},
	{name: "refuses content for an unknown subscription", run: subscriberRefusesUnknownContent},
	{name: "refuses methods other than GET and POST", run: subscriberRefusesOtherMethods},
	{name: "refuses an oversized body", run: subscriberRefusesOversizedBody},
	{name: "unsubscribes", run: subscriberUnsubscribes},
	{name: "reports a denial", run: subscriberReportsDenial},
	{name: "rejects an oversized secret", run: subscriberRejectsLongSecret},

	// A subscriber under 0.4 may hold a subscription with no lease at all.
	{name: "accepts a permanent subscription", modes: []websub.Mode{websub.ModePuSH04}, run: subscriberAcceptsPermanent},
}

func subscriberDiscovers(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)

	sub, err := env.Subscriber.Subscribe(testContext(t), env.Topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if sub.Hub != env.Hub.URL() {
		t.Errorf("hub = %q, want %q", sub.Hub, env.Hub.URL())
	}
	if sub.Topic != env.Topic.URL() {
		t.Errorf("topic = %q, want %q", sub.Topic, env.Topic.URL())
	}
	if !strings.HasPrefix(sub.Callback, env.Callback) {
		t.Errorf("callback = %q, want it under %q", sub.Callback, env.Callback)
	}
}

func subscriberSendsParameters(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.SubscribeAndAwait(t, env.Topic.URL(), websub.WithLease(2*time.Hour), websub.WithSecret("k"))

	form := env.Hub.LastForm()
	if got := form.Get("hub.mode"); got != "subscribe" {
		t.Errorf("hub.mode = %q, want subscribe", got)
	}
	if got := form.Get("hub.topic"); got != env.Topic.URL() {
		t.Errorf("hub.topic = %q, want %q", got, env.Topic.URL())
	}
	if form.Get("hub.callback") == "" {
		t.Error("hub.callback is missing")
	}
	if got := form.Get("hub.secret"); got != "k" {
		t.Errorf("hub.secret = %q, want k", got)
	}
	if got := form.Get("hub.lease_seconds"); got != "7200" {
		t.Errorf("hub.lease_seconds = %q, want 7200", got)
	}
}

func subscriberUsesSelfURL(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)

	// Discovery starts at a URL that redirects to the canonical one. The
	// subscription must name the self URL, not the one it started from.
	alias := env.Topic.URL() + "/alias"
	sub := env.SubscribeAndAwait(t, alias)
	if sub.Topic != env.Topic.URL() {
		t.Errorf("topic = %q, want the self URL %q", sub.Topic, env.Topic.URL())
	}
	if got := env.Hub.LastForm().Get("hub.topic"); got != env.Topic.URL() {
		t.Errorf("hub.topic = %q, want the self URL", got)
	}
}

func subscriberAnswersChallenge(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)

	sub := env.SubscribeAndAwait(t, env.Topic.URL())
	if sub.State != websub.StateActive {
		t.Fatalf("state = %v, want active", sub.State)
	}
	if sub.Lease != TestLease {
		t.Errorf("lease = %v, want %v", sub.Lease, TestLease)
	}
	if sub.ExpiresAt.IsZero() {
		t.Error("ExpiresAt is zero on a leased subscription")
	}
	if !env.Hub.Has(sub.Callback) {
		t.Error("the hub does not consider the subscription verified")
	}
}

func subscriberEchoesSafely(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.Hub.HoldVerification = true

	pending, err := env.Subscriber.Subscribe(testContext(t), env.Topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	challenge := "<script>alert(1)</script>"
	resp := getCallback(t, pending.Callback, url.Values{
		"hub.mode":          {"subscribe"},
		"hub.topic":         {pending.Topic},
		"hub.challenge":     {challenge},
		"hub.lease_seconds": {strconv.Itoa(int(TestLease.Seconds()))},
	})
	if body := readBody(t, resp); body != challenge {
		t.Errorf("body = %q, want the challenge echoed verbatim", body)
	}
	// The spec requires a safe media type so an echoed challenge cannot be
	// interpreted as markup.
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("content type = %q, want text/plain", ct)
	}
}

func subscriberRefusesUnknown(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)

	resp := getCallback(t, env.Callback+"nosuchsubscription", url.Values{
		"hub.mode":      {"subscribe"},
		"hub.topic":     {"https://example.com/feed"},
		"hub.challenge": {"nonce"},
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}

func subscriberRefusesOtherTopic(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.Hub.HoldVerification = true

	pending, err := env.Subscriber.Subscribe(testContext(t), env.Topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	resp := getCallback(t, pending.Callback, url.Values{
		"hub.mode":      {"subscribe"},
		"hub.topic":     {"https://attacker.example/feed"},
		"hub.challenge": {"nonce"},
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}

func subscriberRefusesOtherMode(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.Hub.HoldVerification = true

	pending, err := env.Subscriber.Subscribe(testContext(t), env.Topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Nothing asked to unsubscribe, so confirming one would let a hub tear
	// down a subscription the subscriber still wants.
	resp := getCallback(t, pending.Callback, url.Values{
		"hub.mode":      {"unsubscribe"},
		"hub.topic":     {pending.Topic},
		"hub.challenge": {"nonce"},
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}

func subscriberHonorsGrantedLease(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.Hub.HoldVerification = true

	ctx := testContext(t)
	pending, err := env.Subscriber.Subscribe(ctx, env.Topic.URL(), websub.WithLease(24*time.Hour))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// The hub decides, not the subscriber.
	getCallback(t, pending.Callback, url.Values{
		"hub.mode":          {"subscribe"},
		"hub.topic":         {pending.Topic},
		"hub.challenge":     {"nonce"},
		"hub.lease_seconds": {"600"},
	})

	active, err := env.Subscriber.Await(ctx, pending)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if active.Lease != 10*time.Minute {
		t.Errorf("lease = %v, want the 10m the hub granted", active.Lease)
	}
}

func subscriberAcceptsPermanent(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.Hub.HoldVerification = true

	ctx := testContext(t)
	pending, err := env.Subscriber.Subscribe(ctx, env.Topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// No hub.lease_seconds at all, which under 0.4 means the subscription
	// never expires.
	getCallback(t, pending.Callback, url.Values{
		"hub.mode":      {"subscribe"},
		"hub.topic":     {pending.Topic},
		"hub.challenge": {"nonce"},
	})

	active, err := env.Subscriber.Await(ctx, pending)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if active.Lease != 0 {
		t.Errorf("lease = %v, want zero", active.Lease)
	}
	if !active.ExpiresAt.IsZero() {
		t.Errorf("ExpiresAt = %v, want zero", active.ExpiresAt)
	}
}

func subscriberReceivesContent(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.SubscribeAndAwait(t, env.Topic.URL())

	env.Hub.Publish(t, env.Topic.URL(), "application/json", `{"hello":"world"}`)

	got := env.ExpectNotification(t)
	if got.Topic != env.Topic.URL() {
		t.Errorf("topic = %q", got.Topic)
	}
	if got.ContentType != "application/json" {
		t.Errorf("content type = %q, want application/json", got.ContentType)
	}
	if got.Body != `{"hello":"world"}` {
		t.Errorf("body = %q", got.Body)
	}
}

func subscriberVerifiesSignature(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	sub := env.SubscribeAndAwait(t, env.Topic.URL(), websub.WithSecret("s3cret"))
	if sub.Secret != "s3cret" {
		t.Errorf("secret = %q", sub.Secret)
	}

	env.Hub.Publish(t, env.Topic.URL(), "text/plain", "signed")
	if got := env.ExpectNotification(t); got.Body != "signed" {
		t.Errorf("body = %q, want signed", got.Body)
	}
}

func subscriberDropsBadSignature(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	sub := env.SubscribeAndAwait(t, env.Topic.URL(), websub.WithSecret("s3cret"))

	for name, signature := range map[string]string{
		"wrong digest":     "sha256=deadbeef",
		"unsupported algo": "md5=deadbeef",
		"not hex":          "sha256=zzzz",
		"malformed":        "sha256",
		"absent":           "",
	} {
		t.Run(name, func(t *testing.T) {
			req, err := http.NewRequestWithContext(testContext(t), http.MethodPost, sub.Callback, strings.NewReader("tampered"))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Content-Type", "text/plain")
			if signature != "" {
				req.Header.Set(websub.SignatureHeader, signature)
			}

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()

			// Bad content is dropped locally but still acknowledged, so the
			// hub does not retry something it cannot fix.
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				t.Errorf("status = %d, want 2xx", resp.StatusCode)
			}
			env.ExpectNoNotification(t, "the signature did not verify")
		})
	}
}

func subscriberIgnoresEarlyContent(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.Hub.HoldVerification = true

	pending, err := env.Subscriber.Subscribe(testContext(t), env.Topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	resp, err := http.Post(pending.Callback, "text/plain", strings.NewReader("too early"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	env.ExpectNoNotification(t, "the subscription was never verified")
}

func subscriberRefusesUnknownContent(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)

	resp, err := http.Post(env.Callback+"nosuchsubscription", "text/plain", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
}

func subscriberRefusesOtherMethods(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)

	req, err := http.NewRequestWithContext(testContext(t), http.MethodDelete, env.Callback+"anything", nil)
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
	if resp.Header.Get("Allow") == "" {
		t.Error("the 405 response carries no Allow header")
	}
}

func subscriberRefusesOversizedBody(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode, websub.WithMaxBodySize(64))
	sub := env.SubscribeAndAwait(t, env.Topic.URL())

	resp, err := http.Post(sub.Callback, "text/plain", strings.NewReader(strings.Repeat("x", 4096)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want 413", resp.StatusCode)
	}
	env.ExpectNoNotification(t, "the body was over the size limit")
}

func subscriberUnsubscribes(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	active := env.SubscribeAndAwait(t, env.Topic.URL())

	ctx := testContext(t)
	if err := env.Subscriber.Unsubscribe(ctx, active); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	final, err := env.Subscriber.Await(ctx, active)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if final.State != websub.StateUnsubscribed {
		t.Errorf("state = %v, want unsubscribed", final.State)
	}
	env.Hub.AwaitSettled(t)
	if env.Hub.Has(active.Callback) {
		t.Error("the hub still holds the subscription")
	}
}

func subscriberReportsDenial(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)
	env.Hub.DenyReason = "topic is not supported"

	ctx := testContext(t)
	pending, err := env.Subscriber.Subscribe(ctx, env.Topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	final, err := env.Subscriber.Await(ctx, pending)
	if !errors.Is(err, websub.ErrSubscriptionDenied) {
		t.Fatalf("err = %v, want ErrSubscriptionDenied", err)
	}
	var denial *websub.DenialError
	if !errors.As(err, &denial) {
		t.Fatalf("err is not a *DenialError: %v", err)
	}
	if denial.Reason != "topic is not supported" {
		t.Errorf("reason = %q", denial.Reason)
	}
	if final.State != websub.StateDenied {
		t.Errorf("state = %v, want denied", final.State)
	}
}

func subscriberRejectsLongSecret(t *testing.T, cfg Config, mode websub.Mode) {
	env := newSubscriberEnv(t, cfg, mode)

	long := strings.Repeat("x", websub.MaxSecretLength+1)
	if _, err := env.Subscriber.Subscribe(testContext(t), env.Topic.URL(), websub.WithSecret(long)); err == nil {
		t.Fatal("a secret over the spec limit was accepted")
	}
}

func readBody(t *testing.T, resp *http.Response) string {
	t.Helper()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading response body: %v", err)
	}
	return string(body)
}

func getCallback(t *testing.T, callback string, q url.Values) *http.Response {
	t.Helper()

	req, err := http.NewRequestWithContext(testContext(t), http.MethodGet, callback+"?"+q.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("calling back: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}
