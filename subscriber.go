package websub

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultMaxBodySize caps how much of a content distribution request body is
// read when [WithMaxBodySize] is not given.
const DefaultMaxBodySize = 8 << 20

// DefaultRenewAt is the fraction of a granted lease after which a
// subscription is renewed. The remaining fifth is slack: enough for a failed
// attempt to be retried before the subscription actually lapses.
const DefaultRenewAt = 0.8

// minRenewDelay floors the gap between renewals, so a hub granting an
// absurdly short lease cannot turn a subscriber into a hot loop against it.
// Any lease a real hub grants is orders of magnitude above this.
const minRenewDelay = 100 * time.Millisecond

const defaultUserAgent = "websub-go"

// Form parameter names, spelled out once so a typo cannot silently produce a
// request no hub understands.
const (
	paramCallback  = "hub.callback"
	paramMode      = "hub.mode"
	paramTopic     = "hub.topic"
	paramSecret    = "hub.secret"
	paramLease     = "hub.lease_seconds"
	paramChallenge = "hub.challenge"
	paramReason    = "hub.reason"
	paramURL       = "hub.url"

	modeSubscribe   = "subscribe"
	modeUnsubscribe = "unsubscribe"
	modeDenied      = "denied"
	modePublish     = "publish"
)

// Subscriber subscribes to topics and receives their content.
//
// It is an [http.Handler]: mount it at the path prefix its callback URL
// points at, since each subscription gets its own callback below that
// prefix. With net/http that is a trailing slash pattern.
//
//	sub, err := websub.NewSubscriber("https://example.com/websub/")
//	mux.Handle("/websub/", sub)
//
// A Subscriber is safe for concurrent use.
type Subscriber struct {
	callback *url.URL
	cfg      subscriberConfig

	mu       sync.RWMutex
	subs     map[string]*subEntry
	onNotify func(*Subscription, string, []byte)
}

// NewSubscriber returns a Subscriber that receives content at callbackURL.
//
// Each subscription appends an unguessable segment to callbackURL, so the
// URL given here is a prefix rather than the exact URL any single hub
// delivers to. It must be absolute, since it is sent to hubs verbatim.
func NewSubscriber(callbackURL string, opts ...SubscriberOption) (*Subscriber, error) {
	u, err := url.Parse(callbackURL)
	if err != nil {
		return nil, fmt.Errorf("websub: parsing callback URL: %w", err)
	}
	if !u.IsAbs() || u.Host == "" {
		return nil, fmt.Errorf("websub: callback URL %q must be absolute", callbackURL)
	}
	if !strings.HasSuffix(u.Path, "/") {
		u.Path += "/"
	}

	cfg := subscriberConfig{
		client:      &http.Client{Timeout: 30 * time.Second},
		logger:      defaultLogger(),
		userAgent:   defaultUserAgent,
		maxBodySize: DefaultMaxBodySize,
		autoRenew:   true,
		renewAt:     DefaultRenewAt,
		now:         time.Now,
	}
	for _, opt := range opts {
		opt.applySubscriber(&cfg)
	}
	if cfg.renewAt <= 0 || cfg.renewAt >= 1 {
		return nil, fmt.Errorf("websub: renewal fraction %v must be between 0 and 1, exclusive", cfg.renewAt)
	}

	return &Subscriber{
		callback: u,
		cfg:      cfg,
		subs:     make(map[string]*subEntry),
	}, nil
}

// OnNotify sets the handler for content distribution requests. It replaces
// any handler set earlier.
//
// The handler runs on the goroutine serving the delivery, so the hub waits
// on it. Hand slow work to another goroutine. It is called only after the
// signature is verified, or not at all if the subscription has no secret.
func (s *Subscriber) OnNotify(fn func(sub *Subscription, contentType string, body []byte)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onNotify = fn
}

// Discover reports the hub and canonical topic that topicURL advertises,
// using this subscriber's HTTP client and mode.
func (s *Subscriber) Discover(ctx context.Context, topicURL string) (*Discovery, error) {
	return discover(ctx, s.cfg.client, s.cfg.mode, topicURL)
}

// Subscribe requests a subscription to topic.
//
// Unless [WithHub] is given, topic is first fetched to discover its hub and
// canonical URL. Subscribe returns once the hub has accepted the request,
// which for WebSub is before the subscription is usable: the hub verifies
// intent out of band with a request that ServeHTTP answers. Use [Await] to
// wait for that to finish.
func (s *Subscriber) Subscribe(ctx context.Context, topic string, opts ...SubscribeOption) (*Subscription, error) {
	var cfg subscribeConfig
	for _, opt := range opts {
		opt.applySubscribe(&cfg)
	}
	if len(cfg.secret) > MaxSecretLength {
		return nil, fmt.Errorf("websub: secret is %d bytes, WebSub allows at most %d", len(cfg.secret), MaxSecretLength)
	}

	hubURL, topicURL := cfg.hub, cfg.topic
	if topicURL == "" {
		topicURL = topic
	}
	if hubURL == "" {
		d, err := s.Discover(ctx, topic)
		if err != nil {
			return nil, err
		}
		hubURL = d.Hub()
		if cfg.topic == "" {
			topicURL = d.Topic
		}
	}

	lease := cfg.lease
	if lease <= 0 && s.cfg.mode.rules().leaseRequired {
		lease = s.cfg.mode.rules().defaultLease
	}

	id := rand.Text()
	entry := &subEntry{
		sub: Subscription{
			Topic:    topicURL,
			Hub:      hubURL,
			Callback: s.callbackFor(id),
			Secret:   cfg.secret,
			Lease:    lease,
			State:    StatePending,
		},
		requested: lease,
	}
	entry.begin(modeSubscribe)

	if cfg.secret != "" && s.callback.Scheme != "https" {
		s.cfg.logger.Warn("websub: sending a secret over a plain HTTP callback",
			"callback", entry.sub.Callback, "topic", topicURL)
	}

	s.mu.Lock()
	s.subs[id] = entry
	s.mu.Unlock()

	if err := s.sendSubscribe(ctx, entry); err != nil {
		s.mu.Lock()
		delete(s.subs, id)
		s.mu.Unlock()
		return nil, err
	}

	s.cfg.logger.Debug("websub: subscription requested", "topic", topicURL, "hub", hubURL)
	snapshot, _ := entry.snapshot()
	return &snapshot, nil
}

// sendSubscribe posts a subscription request for an entry that already
// exists. Renewal reuses it, which is what makes a renewal an override of
// the existing subscription rather than a second one: the hub keys on the
// callback, and the callback does not change.
func (s *Subscriber) sendSubscribe(ctx context.Context, entry *subEntry) error {
	sub, _ := entry.snapshot()

	form := url.Values{
		paramCallback: {sub.Callback},
		paramMode:     {modeSubscribe},
		paramTopic:    {sub.Topic},
	}
	if entry.requested > 0 {
		form.Set(paramLease, strconv.Itoa(int(entry.requested.Seconds())))
	}
	if sub.Secret != "" {
		form.Set(paramSecret, sub.Secret)
	}
	return s.postToHub(ctx, sub.Hub, form)
}

// Unsubscribe asks the hub to end sub. As with Subscribe, the hub verifies
// intent out of band, so the subscription is not gone when Unsubscribe
// returns. Use [Await] to wait for the hub to confirm.
func (s *Subscriber) Unsubscribe(ctx context.Context, sub *Subscription) error {
	entry := s.lookup(callbackID(sub.Callback))
	if entry == nil {
		return fmt.Errorf("%w: %s", ErrUnknownSubscription, sub.Callback)
	}

	current, _ := entry.snapshot()
	// Stop renewing something we are trying to tear down, or a renewal
	// racing the unsubscribe would resurrect it.
	entry.disarm()
	entry.begin(modeUnsubscribe)

	form := url.Values{
		paramCallback: {current.Callback},
		paramMode:     {modeUnsubscribe},
		paramTopic:    {current.Topic},
	}
	if err := s.postToHub(ctx, current.Hub, form); err != nil {
		entry.settle(current.State, err, nil)
		return err
	}
	return nil
}

// Await blocks until the hub finishes verifying the pending request for sub,
// and returns the resulting state. It returns immediately for a subscription
// that is already settled.
//
// A denied subscription returns a snapshot in state [StateDenied] alongside
// a [*DenialError], which matches [ErrSubscriptionDenied].
func (s *Subscriber) Await(ctx context.Context, sub *Subscription) (*Subscription, error) {
	entry := s.lookup(callbackID(sub.Callback))
	if entry == nil {
		return nil, fmt.Errorf("%w: %s", ErrUnknownSubscription, sub.Callback)
	}

	select {
	case <-entry.wait():
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	snapshot, err := entry.snapshot()
	return &snapshot, err
}

// Subscriptions returns a snapshot of every subscription this subscriber
// knows about, including ones that were denied or have been unsubscribed.
func (s *Subscriber) Subscriptions() []Subscription {
	s.mu.RLock()
	entries := make([]*subEntry, 0, len(s.subs))
	for _, entry := range s.subs {
		entries = append(entries, entry)
	}
	s.mu.RUnlock()

	out := make([]Subscription, 0, len(entries))
	for _, entry := range entries {
		snapshot, _ := entry.snapshot()
		out = append(out, snapshot)
	}
	return out
}

// Forget drops a settled subscription from memory. Denied and unsubscribed
// subscriptions are kept so [Await] and [Subscriptions] can still report
// them; a long lived process that churns through subscriptions should call
// Forget once it no longer cares.
func (s *Subscriber) Forget(sub *Subscription) {
	id := callbackID(sub.Callback)

	s.mu.Lock()
	entry := s.subs[id]
	delete(s.subs, id)
	s.mu.Unlock()

	if entry != nil {
		entry.disarm()
	}
}

// Close stops the renewal timers this subscriber holds. It does not
// unsubscribe anything: the subscriptions stay live at their hubs until
// their leases run out, which is what you want across a restart.
//
// A Subscriber with automatic renewal on holds one timer per active
// subscription, so a long lived program that creates subscribers should
// close them. ServeHTTP keeps working afterward; only renewal stops.
func (s *Subscriber) Close() error {
	s.mu.Lock()
	entries := make([]*subEntry, 0, len(s.subs))
	for _, entry := range s.subs {
		entries = append(entries, entry)
	}
	s.mu.Unlock()

	for _, entry := range entries {
		entry.disarm()
	}
	return nil
}

// ServeHTTP handles both requests a hub makes to a callback URL: the GET
// that verifies intent or reports a denial, and the POST that delivers
// content.
func (s *Subscriber) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	entry := s.lookup(callbackID(r.URL.Path))

	switch r.Method {
	case http.MethodGet:
		s.serveVerification(w, r, entry)
	case http.MethodPost:
		s.serveContent(w, r, entry)
	default:
		w.Header().Set("Allow", "GET, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// serveVerification answers the hub's verification of intent request. A
// request that does not correspond to something this subscriber asked for
// gets a 404, which is how the spec says to decline.
//
// https://www.w3.org/TR/websub/#verify-a-subscription-intent
func (s *Subscriber) serveVerification(w http.ResponseWriter, r *http.Request, entry *subEntry) {
	q := r.URL.Query()
	mode, topic := q.Get(paramMode), q.Get(paramTopic)

	if entry == nil || topic == "" || topic != entry.topic() {
		http.NotFound(w, r)
		return
	}

	if mode == modeDenied {
		reason := q.Get(paramReason)
		entry.settle(StateDenied, &DenialError{Topic: topic, Reason: reason}, nil)
		s.cfg.logger.Info("websub: hub denied subscription", "topic", topic, "reason", reason)
		w.WriteHeader(http.StatusOK)
		return
	}

	if mode != entry.pending() {
		http.NotFound(w, r)
		return
	}

	// Settle before answering. The hub may deliver content the moment it
	// reads the challenge back, and content that arrives on a subscription
	// still marked pending is rejected.
	if mode == modeSubscribe {
		lease := s.grantedLease(q.Get(paramLease), entry)
		entry.settle(StateActive, nil, func(sub *Subscription) {
			sub.Lease = lease
			if lease > 0 {
				sub.ExpiresAt = s.cfg.now().Add(lease)
			} else {
				sub.ExpiresAt = time.Time{}
			}
		})
		s.cfg.logger.Debug("websub: subscription verified", "topic", topic, "lease", lease)
		s.scheduleRenewal(entry)
	} else {
		entry.disarm()
		entry.settle(StateUnsubscribed, nil, nil)
		s.cfg.logger.Debug("websub: unsubscription verified", "topic", topic)
	}

	// A safe media type keeps an echoed challenge from being interpreted as
	// markup, which the spec calls out as a reflected XSS risk.
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	io.WriteString(w, q.Get(paramChallenge))
}

// scheduleRenewal arranges for a subscription to be renewed before its lease
// runs out.
//
// WebSub leases are finite and a hub is required to enforce them, so a
// subscription that is never renewed simply stops delivering, with no error
// anywhere for the subscriber to notice. Renewing by default is the
// behavior almost everyone wants; [WithoutAutoRenew] turns it off.
//
// A permanent subscription, which only [ModePuSH04] allows, has nothing to
// renew.
func (s *Subscriber) scheduleRenewal(entry *subEntry) {
	if !s.cfg.autoRenew {
		return
	}
	sub, _ := entry.snapshot()
	if sub.Lease <= 0 || sub.ExpiresAt.IsZero() {
		return
	}

	entry.arm(max(time.Duration(float64(sub.Lease)*s.cfg.renewAt), minRenewDelay), func() { s.renew(entry) })
}

// renew re-subscribes, which the spec requires hubs to treat as overriding
// the existing subscription rather than adding a second one.
//
// A failed renewal is retried at the midpoint of whatever lease time is
// left, so a hub that is briefly down does not cost the subscription. Once
// there is no time left, the subscription is marked expired and the caller
// can see that through [Subscriber.Subscriptions].
func (s *Subscriber) renew(entry *subEntry) {
	sub, _ := entry.snapshot()
	if sub.State != StateActive {
		return
	}

	remaining := time.Until(sub.ExpiresAt)
	if remaining <= 0 {
		entry.settle(StateExpired, nil, nil)
		s.cfg.logger.Warn("websub: subscription expired without being renewed",
			"topic", sub.Topic, "callback", sub.Callback)
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), min(remaining, time.Minute))
	defer cancel()

	entry.begin(modeSubscribe)
	if err := s.sendSubscribe(ctx, entry); err != nil {
		// Put the subscription back the way it was. It is still live until
		// the lease actually runs out.
		entry.settle(StateActive, nil, nil)
		s.cfg.logger.Warn("websub: renewal failed, will retry",
			"topic", sub.Topic, "retry_in", remaining/2, "err", err)
		entry.arm(remaining/2, func() { s.renew(entry) })
		return
	}
	s.cfg.logger.Debug("websub: renewal requested", "topic", sub.Topic)
}

// grantedLease interprets the hub's hub.lease_seconds. The hub decides the
// lease, and it may be shorter than what was asked for.
func (s *Subscriber) grantedLease(value string, entry *subEntry) time.Duration {
	if value != "" {
		if seconds, err := strconv.Atoi(value); err == nil && seconds > 0 {
			return time.Duration(seconds) * time.Second
		}
	}
	// A hub that says nothing leaves the subscription permanent under 0.4,
	// and falls back to what was requested under WebSub, which always has a
	// value because Subscribe fills one in.
	if s.cfg.mode.rules().permanentSubscriptions {
		return 0
	}
	requested, _ := entry.snapshot()
	if requested.Lease > 0 {
		return requested.Lease
	}
	return s.cfg.mode.rules().defaultLease
}

// serveContent handles a content distribution request.
//
// https://www.w3.org/TR/websub/#content-distribution
func (s *Subscriber) serveContent(w http.ResponseWriter, r *http.Request, entry *subEntry) {
	if entry == nil {
		http.NotFound(w, r)
		return
	}
	sub, _ := entry.snapshot()
	if sub.State != StateActive {
		http.NotFound(w, r)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.cfg.maxBodySize))
	if err != nil {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}

	// Everything past this point answers 2xx. The spec asks subscribers to
	// acknowledge delivery and drop bad content locally rather than reject
	// it, which also keeps a hub from retrying content it cannot fix.
	if sub.Secret != "" {
		if err := Verify(r.Header.Get(SignatureHeader), sub.Secret, body); err != nil {
			s.cfg.logger.Warn("websub: discarding content", "topic", sub.Topic, "err", err)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}

	s.mu.RLock()
	onNotify := s.onNotify
	s.mu.RUnlock()

	if onNotify != nil {
		onNotify(&sub, mediaType(r.Header.Get("Content-Type")), body)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Subscriber) postToHub(ctx context.Context, hubURL string, form url.Values) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hubURL, strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("websub: building hub request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("User-Agent", s.cfg.userAgent)

	resp, err := s.cfg.client.Do(req)
	if err != nil {
		return fmt.Errorf("websub: posting to hub %s: %w", hubURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return &DenialError{
			Topic:  form.Get(paramTopic),
			Reason: fmt.Sprintf("hub responded %s: %s", resp.Status, strings.TrimSpace(string(detail))),
		}
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}

func (s *Subscriber) callbackFor(id string) string {
	u := *s.callback
	u.Path += id
	return u.String()
}

func (s *Subscriber) lookup(id string) *subEntry {
	if id == "" {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.subs[id]
}

// callbackID pulls the per-subscription segment out of a callback URL or a
// request path.
func callbackID(callback string) string {
	if callback == "" {
		return ""
	}
	if u, err := url.Parse(callback); err == nil {
		callback = u.Path
	}
	id := path.Base(callback)
	if id == "." || id == "/" {
		return ""
	}
	return id
}

// subEntry is the live state behind a [Subscription]. Snapshots handed to
// callers are copies, so a caller reading one never races the hub's
// verification request.
type subEntry struct {
	// requested is the lease originally asked for, kept so a renewal asks
	// for the same thing rather than for whatever the hub last granted,
	// which would ratchet the lease down over time.
	requested time.Duration

	mu          sync.Mutex
	sub         Subscription
	pendingMode string
	done        chan struct{}
	err         error
	renewal     *time.Timer
}

// arm schedules fn to run after delay, replacing any renewal already
// scheduled for this subscription.
func (e *subEntry) arm(delay time.Duration, fn func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.renewal != nil {
		e.renewal.Stop()
	}
	e.renewal = time.AfterFunc(delay, fn)
}

// disarm cancels any scheduled renewal. A renewal already running is not
// interrupted; it settles the entry as usual.
func (e *subEntry) disarm() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.renewal != nil {
		e.renewal.Stop()
		e.renewal = nil
	}
}

// begin marks the start of a handshake. Await blocks on the channel it
// creates until settle closes it.
func (e *subEntry) begin(mode string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pendingMode = mode
	e.done = make(chan struct{})
	e.err = nil
}

// settle records the outcome of the pending handshake. Later calls for the
// same handshake are ignored, so a duplicate verification request from the
// hub cannot reopen a settled subscription.
func (e *subEntry) settle(state SubscriptionState, err error, apply func(*Subscription)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pendingMode == "" {
		return
	}
	if apply != nil {
		apply(&e.sub)
	}
	e.sub.State = state
	e.err = err
	e.pendingMode = ""
	close(e.done)
}

func (e *subEntry) snapshot() (Subscription, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sub, e.err
}

func (e *subEntry) wait() <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.done
}

func (e *subEntry) pending() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pendingMode
}

func (e *subEntry) topic() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sub.Topic
}
