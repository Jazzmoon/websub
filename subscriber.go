package websub

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// storeTimeout bounds each call a subscriber makes to its store outside of a
// caller's context.
const storeTimeout = 10 * time.Second

// DefaultMaxBodySize caps how much of a content distribution request body is
// read when [WithMaxBodySize] is not given.
const DefaultMaxBodySize = 8 << 20

// DefaultRenewAt is the fraction of a granted lease after which a
// subscription is renewed. The remaining fifth is slack: enough for a failed
// attempt to be retried before the subscription actually lapses.
const DefaultRenewAt = 0.8

// catchUpConcurrency bounds the requests in flight to one hub while a restored
// subscriber works through what it owes.
const catchUpConcurrency = 8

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

	pace *pacer
	// life ends when Close is called, releasing requests still waiting to be
	// sent in the background.
	life context.Context
	stop context.CancelFunc

	// closing guards closed, so that nothing joins running once Close is
	// waiting on it.
	closing sync.Mutex
	closed  bool
	running sync.WaitGroup
}

// NewSubscriber returns a Subscriber that receives content at callbackURL.
//
// Each subscription appends an unguessable segment to callbackURL, so the
// URL given here is a prefix rather than the exact URL any single hub
// delivers to. It must be absolute, since it is sent to hubs verbatim.
//
// With [WithStore], saved subscriptions are loaded before this returns, and a
// store that cannot be read is an error.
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

	if cfg.rateLimit < 0 || math.IsNaN(cfg.rateLimit) {
		return nil, fmt.Errorf("websub: rate limit %v must be a number, zero or more", cfg.rateLimit)
	}

	s := &Subscriber{
		callback: u,
		cfg:      cfg,
		subs:     make(map[string]*subEntry),
		pace:     newPacer(cfg.rateLimit),
	}
	s.life, s.stop = context.WithCancel(context.Background())
	if cfg.store != nil {
		if err := s.restore(); err != nil {
			return nil, fmt.Errorf("websub: loading subscriptions: %w", err)
		}
	}
	return s, nil
}

// track runs fn as background work that Close waits for. After Close it does
// nothing, which is also what makes a timer firing late harmless.
func (s *Subscriber) track(fn func()) {
	s.closing.Lock()
	if s.closed {
		s.closing.Unlock()
		return
	}
	s.running.Add(1)
	s.closing.Unlock()
	defer s.running.Done()
	fn()
}

// restore loads the subscriptions an earlier process saved. It only reads
// before returning: requests that are already due, including for leases that
// ran out while nothing was running, are sent in the background.
func (s *Subscriber) restore() error {
	saved, err := s.saved()
	if err != nil {
		return err
	}
	// Longest overdue first.
	slices.SortFunc(saved, func(a, b Subscription) int { return a.ExpiresAt.Compare(b.ExpiresAt) })

	now := s.cfg.now()
	var ended []Subscription
	var live []*subEntry
	// Requests owed, by hub host. Live leases are kept apart so that they go
	// ahead of those with nothing left to lose by waiting.
	urgent := make(map[string][]*subEntry)
	due := make(map[string][]*subEntry)
	for _, sub := range saved {
		id := callbackID(sub.Callback)
		if id == "" || sub.Callback != s.callbackFor(id) {
			continue
		}
		expired := sub.Expired(now)
		// Unsubscribed, and the lease has run out besides: nothing is left.
		if expired && sub.State == StateUnsubscribed {
			ended = append(ended, sub)
			continue
		}

		lapsed := sub.State == StateActive || sub.State == StateExpired
		// A request never answered is still sent again, unless it has lapsed
		// and nothing is to be asked for automatically.
		if expired && (lapsed || (sub.State == StatePending && !s.cfg.autoRenew)) {
			if s.cfg.autoRenew {
				sub.State = StatePending
			} else {
				sub.State = StateExpired
			}
		}
		entry := restoreEntry(sub)
		s.subs[id] = entry

		switch {
		case entry.pending() == modeSubscribe, entry.pending() == modeUnsubscribe:
			due[hubHost(sub.Hub)] = append(due[hubHost(sub.Hub)], entry)
		case entry.pending() == "" && sub.State == StateActive:
			if s.cfg.autoRenew && !sub.ExpiresAt.IsZero() && s.renewDelay(sub) <= 0 {
				urgent[hubHost(sub.Hub)] = append(urgent[hubHost(sub.Hub)], entry)
			} else {
				live = append(live, entry)
			}
		}
	}

	// Started only once everything has loaded, so a failed load leaves no
	// timers running behind it.
	for _, entry := range live {
		s.scheduleRenewal(entry)
	}
	for host, entries := range urgent {
		due[host] = append(entries, due[host]...)
	}
	for _, entries := range due {
		go s.track(func() { s.catchUp(entries) })
	}
	if len(ended) > 0 {
		go s.track(func() { s.discard(ended) })
	}
	return nil
}

// catchUp sends the requests owed to one hub, in order, a few at a time so
// that a large backlog does not arrive at it all at once even without
// [WithRateLimit]. Turns are taken here rather than by each sender, which is
// what keeps the order.
func (s *Subscriber) catchUp(entries []*subEntry) {
	var sending sync.WaitGroup
	defer sending.Wait()
	slots := make(chan struct{}, catchUpConcurrency)
	for _, entry := range entries {
		select {
		case slots <- struct{}{}:
		case <-s.life.Done():
			return
		}
		sub, _ := entry.snapshot()
		if s.pace.wait(s.life, sub.Hub) != nil {
			return
		}
		sending.Add(1)
		go func() {
			defer sending.Done()
			defer func() { <-slots }()
			switch entry.pending() {
			case modeSubscribe:
				s.askAgain(entry, s.retryDelay(entry))
			case modeUnsubscribe:
				s.endAgain(entry, s.retryDelay(entry))
			default:
				s.sendRenewal(entry)
			}
		}()
	}
}

// retryDelay is the first wait before asking again for a subscription the hub
// has not confirmed. It shortens with the lease, within bounds.
func (s *Subscriber) retryDelay(entry *subEntry) time.Duration {
	sub, _ := entry.snapshot()
	if sub.Lease <= 0 { // permanent
		return 30 * time.Second
	}
	return max(min(sub.Lease/10, 30*time.Second), minRenewDelay)
}

// resubscribe asks for a subscription that is wanted but not live, and keeps
// asking, ever less often, until the hub verifies or denies it. A hub being
// down or refusing is not a reason to forget what was saved.
func (s *Subscriber) resubscribe(entry *subEntry, delay time.Duration) {
	sub, _ := entry.snapshot()
	if s.pace.wait(s.life, sub.Hub) != nil {
		return
	}
	s.askAgain(entry, delay)
}

// askAgain is resubscribe once its turn has come.
func (s *Subscriber) askAgain(entry *subEntry, delay time.Duration) {
	sub, _ := entry.snapshot()
	if entry.pending() != modeSubscribe || entry.isForgotten() {
		return
	}

	ctx, cancel := context.WithTimeout(s.life, time.Minute)
	defer cancel()
	if err := s.sendSubscribe(ctx, entry); err != nil {
		s.cfg.logger.Warn("websub: subscribing again failed, will retry",
			"topic", sub.Topic, "retry_in", delay, "err", err)
	}
	entry.armIfPending(modeSubscribe, delay, func() { s.track(func() { s.resubscribe(entry, min(2*delay, time.Hour)) }) })
}

// resendUnsubscribe finishes an unsubscribe that a restart cut off. It asks,
// ever less often, until the hub verifies it or the lease runs out, after
// which there is nothing left to end.
func (s *Subscriber) resendUnsubscribe(entry *subEntry, delay time.Duration) {
	sub, _ := entry.snapshot()
	if s.pace.wait(s.life, sub.Hub) != nil {
		return
	}
	s.endAgain(entry, delay)
}

// endAgain is resendUnsubscribe once its turn has come.
func (s *Subscriber) endAgain(entry *subEntry, delay time.Duration) {
	sub, _ := entry.snapshot()
	if entry.pending() != modeUnsubscribe || entry.isForgotten() {
		return
	}
	if sub.Expired(s.cfg.now()) {
		entry.settle(StateUnsubscribed, nil, nil)
		s.sync(entry)
		return
	}

	ctx, cancel := context.WithTimeout(s.life, time.Minute)
	defer cancel()
	if err := s.postToHub(ctx, sub.Hub, unsubscribeForm(sub)); err != nil {
		s.cfg.logger.Warn("websub: unsubscribing again failed, will retry",
			"topic", sub.Topic, "retry_in", delay, "err", err)
	}
	entry.armIfPending(modeUnsubscribe, delay, func() { s.track(func() { s.resendUnsubscribe(entry, min(2*delay, time.Hour)) }) })
}

func unsubscribeForm(sub Subscription) url.Values {
	return url.Values{
		paramCallback: {sub.Callback},
		paramMode:     {modeUnsubscribe},
		paramTopic:    {sub.Topic},
	}
}

// saved reads every record that might be this subscriber's.
//
// ListExpiring with a distant deadline returns everything that has an expiry
// in one query, which under [ModeWebSub] is every record. Permanent
// subscriptions are never returned by it, so a mode that allows them has to
// walk the topics as well, at one query each.
func (s *Subscriber) saved() ([]Subscription, error) {
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	// A century ahead, which is past any lease and still within what a
	// backend storing nanoseconds can represent.
	all, err := s.cfg.store.ListExpiring(ctx, s.cfg.now().AddDate(100, 0, 0))
	if err != nil || !s.cfg.mode.rules().permanentSubscriptions {
		return all, err
	}

	listing, cancelListing := context.WithTimeout(context.Background(), storeTimeout)
	defer cancelListing()
	topics, err := s.cfg.store.Topics(listing)
	if err != nil {
		return nil, err
	}
	for _, topic := range topics {
		one, done := context.WithTimeout(context.Background(), storeTimeout)
		subs, err := s.cfg.store.ListByTopic(one, topic)
		done()
		if err != nil {
			return nil, err
		}
		for _, sub := range subs {
			if sub.ExpiresAt.IsZero() {
				all = append(all, sub)
			}
		}
	}
	return all, nil
}

// discard deletes records of subscriptions that were being unsubscribed and
// have since lapsed.
func (s *Subscriber) discard(subs []Subscription) {
	for _, sub := range subs {
		ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
		if err := s.cfg.store.Delete(ctx, sub.Topic, sub.Callback); err != nil {
			s.cfg.logger.Error("websub: removing ended subscription", "topic", sub.Topic, "err", err)
		}
		cancel()
	}
}

// restoreEntry rebuilds the live state behind a saved record. A record saved
// partway through a handshake resumes it, so the hub's verification request
// is still recognized.
func restoreEntry(sub Subscription) *subEntry {
	entry := &subEntry{sub: sub, requested: sub.Lease}
	switch sub.State {
	case StatePending:
		// The saved expiry is provisional, there only so the record can be
		// listed and can lapse. Verification sets the real one.
		entry.sub.ExpiresAt = time.Time{}
		entry.begin(modeSubscribe)
	case StateUnsubscribed:
		// Saved while an unsubscribe awaited verification. It is on its way
		// out, and the record cannot say whether it was ever verified, so it
		// takes no more content.
		entry.sub.State = StatePending
		entry.begin(modeUnsubscribe)
	default:
		entry.done = make(chan struct{})
		close(entry.done)
	}
	return entry
}

// persist brings the store in line with entry. It reads the state under the
// same lock that serializes the writes, so concurrent callers cannot leave an
// older state behind a newer one.
func (s *Subscriber) persist(ctx context.Context, entry *subEntry) error {
	if s.cfg.store == nil {
		return nil
	}
	entry.storing.Lock()
	defer entry.storing.Unlock()

	sub, keep := entry.record()
	// A request the hub has not answered has no expiry yet. Saving one, from
	// the lease asked for, keeps it in reach of ListExpiring and lets a
	// request that is never answered lapse.
	unanswered := sub.State == StatePending || sub.State == StateUnsubscribed
	if unanswered && sub.ExpiresAt.IsZero() && sub.Lease > 0 {
		sub.ExpiresAt = s.cfg.now().Add(sub.Lease)
	}
	if !keep {
		return s.cfg.store.Delete(ctx, sub.Topic, sub.Callback)
	}
	return s.cfg.store.Save(ctx, sub)
}

// sync is persist for the paths with no caller to hand an error to.
func (s *Subscriber) sync(entry *subEntry) {
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	if err := s.persist(ctx, entry); err != nil {
		s.cfg.logger.Error("websub: saving subscription", "topic", entry.topic(), "err", err)
	}
}

// drop removes a subscription from memory and from the store.
func (s *Subscriber) drop(id string) {
	s.mu.Lock()
	entry := s.subs[id]
	delete(s.subs, id)
	s.mu.Unlock()

	if entry != nil {
		entry.forget()
		s.sync(entry)
	}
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

	// Saved before the hub hears of it, so a restart between the request and
	// the verification does not lose it.
	if err := s.persist(ctx, entry); err != nil {
		s.drop(id)
		return nil, fmt.Errorf("websub: saving subscription: %w", err)
	}

	err := s.pace.wait(ctx, hubURL)
	if err == nil {
		err = s.sendSubscribe(ctx, entry)
	}
	if err != nil {
		s.drop(id)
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
	previous := entry.pending()
	// Stop renewing something we are trying to tear down, or a renewal
	// racing the unsubscribe would resurrect it.
	entry.disarm()
	entry.begin(modeUnsubscribe)

	if err := s.persist(ctx, entry); err != nil {
		s.abandonUnsubscribe(entry, current.State, previous, err)
		return fmt.Errorf("websub: saving subscription: %w", err)
	}

	form := unsubscribeForm(current)
	err := s.pace.wait(ctx, current.Hub)
	if err == nil {
		err = s.postToHub(ctx, current.Hub, form)
	}
	if err != nil {
		s.abandonUnsubscribe(entry, current.State, previous, err)
		return err
	}
	return nil
}

// abandonUnsubscribe puts a subscription back the way it was when the hub
// could not be asked to end it. It is still wanted as far as the hub knows, so
// whatever was keeping it alive starts again: renewal for an active one, and
// retries for one that was never verified.
func (s *Subscriber) abandonUnsubscribe(entry *subEntry, was SubscriptionState, previous string, cause error) {
	if previous == "" {
		entry.settle(was, cause, nil)
	} else if !entry.reinstate(previous) {
		return // settled by the hub in the meantime
	}
	s.sync(entry)

	delay := s.retryDelay(entry)
	switch {
	case was == StateActive && previous != modeUnsubscribe:
		s.scheduleRenewal(entry)
	case was == StatePending && previous == modeSubscribe:
		entry.armIfPending(modeSubscribe, delay, func() { s.track(func() { s.resubscribe(entry, delay) }) })
	case was == StatePending && previous == modeUnsubscribe:
		entry.armIfPending(modeUnsubscribe, delay, func() { s.track(func() { s.resendUnsubscribe(entry, delay) }) })
	}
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
// Forget once it no longer cares. With [WithStore], the saved record goes too.
func (s *Subscriber) Forget(sub *Subscription) {
	s.drop(callbackID(sub.Callback))
}

// Close stops the renewal timers this subscriber holds. It does not
// unsubscribe anything: the subscriptions stay live at their hubs until
// their leases run out, which is what you want across a restart.
//
// A Subscriber with automatic renewal on holds one timer per active
// subscription, so a long lived program that creates subscribers should
// close them. ServeHTTP keeps working afterward; only renewal stops.
func (s *Subscriber) Close() error {
	s.closing.Lock()
	s.closed = true
	s.closing.Unlock()
	s.stop()
	// Deferred, so that timers are stopped before the wait.
	defer s.running.Wait()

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
		entry.deny(&DenialError{Topic: topic, Reason: reason})
		s.sync(entry)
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
		s.sync(entry)
		s.cfg.logger.Debug("websub: subscription verified", "topic", topic, "lease", lease)
		s.scheduleRenewal(entry)
	} else {
		entry.disarm()
		entry.settle(StateUnsubscribed, nil, nil)
		s.sync(entry)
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

	entry.arm(max(s.renewDelay(sub), minRenewDelay), func() { s.track(func() { s.renew(entry) }) })
}

// renewDelay is how long from now a subscription falls due for renewal, zero
// or less if it already has. It is measured back from expiry rather than
// forward from now, so a restored subscription renews when it would have, not
// a whole lease later.
func (s *Subscriber) renewDelay(sub Subscription) time.Duration {
	slack := time.Duration(float64(sub.Lease) * (1 - s.cfg.renewAt))
	return sub.ExpiresAt.Sub(s.cfg.now()) - slack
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

	// With no store, a lease already over means nothing is left to send, so
	// there is no turn to wait for. Otherwise the wait comes before the
	// deadline is set, so that a queue does not use up the time allowed for
	// the request itself.
	sends := s.cfg.store != nil || time.Until(sub.ExpiresAt) > 0
	if sends && s.pace.wait(s.life, sub.Hub) != nil {
		return
	}
	s.sendRenewal(entry)
}

// sendRenewal is renew once its turn has come. The lease may have run out in
// the meantime, which makes this a lapse rather than a renewal.
func (s *Subscriber) sendRenewal(entry *subEntry) {
	sub, _ := entry.snapshot()
	if sub.State != StateActive {
		return
	}
	if time.Until(sub.ExpiresAt) <= 0 {
		// With a store the subscription is still wanted, so ask again.
		// Without one it ends here, as far as this process is concerned.
		if s.cfg.store != nil {
			if entry.lapse() {
				s.sync(entry)
				s.askAgain(entry, s.retryDelay(entry))
			}
			return
		}
		if !entry.expire() {
			return
		}
		s.cfg.logger.Warn("websub: subscription expired without being renewed",
			"topic", sub.Topic, "callback", sub.Callback)
		return
	}

	remaining := time.Until(sub.ExpiresAt)
	timeout := time.Minute
	if remaining > 0 {
		timeout = min(remaining, timeout)
	}
	ctx, cancel := context.WithTimeout(s.life, timeout)
	defer cancel()

	if !entry.beginRenewal() {
		return
	}
	if err := s.sendSubscribe(ctx, entry); err != nil {
		// Put the subscription back the way it was. It is still live until
		// the lease actually runs out.
		// The hub may yet verify an earlier request it accepted, so that one
		// stays outstanding and only the retry is scheduled.
		if !entry.abortRenewal() && !entry.awaitingVerification() {
			return // unsubscribed or denied while the request was in flight
		}
		s.cfg.logger.Warn("websub: renewal failed, will retry",
			"topic", sub.Topic, "retry_in", remaining/2, "err", err)
		entry.arm(max(remaining/2, minRenewDelay), func() { s.track(func() { s.renew(entry) }) })
		return
	}
	// The hub accepting the request is not the renewal: its verification can
	// still go astray, say because a restarted server is not listening yet.
	// Try again unless verification arrives first.
	entry.accept()
	entry.armIfPending(modeSubscribe, max(remaining/2, minRenewDelay), func() { s.track(func() { s.renew(entry) }) })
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

	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
		if d := retryAfter(resp.Header.Get("Retry-After")); d > 0 {
			s.pace.pause(hubURL, d)
		}
	}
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

// retryAfter reads a Retry-After header, which holds either seconds or a date,
// capped at an hour. It returns zero or less if there is nothing to wait for.
//
// https://www.rfc-editor.org/rfc/rfc9110#field.retry-after
func retryAfter(value string) time.Duration {
	if seconds, err := strconv.Atoi(value); err == nil {
		return time.Duration(min(seconds, 3600)) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return min(time.Until(at), time.Hour)
	}
	return 0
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

	// storing serializes writes to the store. It is taken before mu.
	storing sync.Mutex

	mu          sync.Mutex
	forgotten   bool
	accepted    bool // the hub took the outstanding subscribe request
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

// armIfPending is arm for a handshake still waiting on the hub. If it has
// settled, whatever settling scheduled stands.
func (e *subEntry) armIfPending(mode string, delay time.Duration, fn func()) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pendingMode != mode || e.forgotten {
		return
	}
	if e.renewal != nil {
		e.renewal.Stop()
	}
	e.renewal = time.AfterFunc(delay, fn)
}

// lapse turns an active subscription whose lease ran out back into a pending
// request. It reports whether there was one to turn.
func (e *subEntry) lapse() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sub.State != StateActive || e.pendingMode == modeUnsubscribe || e.forgotten {
		return false
	}
	e.sub.State = StatePending
	e.sub.ExpiresAt = time.Time{}
	e.beginLocked(modeSubscribe)
	return true
}

func (e *subEntry) isForgotten() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.forgotten
}

// forget marks the entry as removed and stops its renewal.
func (e *subEntry) forget() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.forgotten = true
	if e.renewal != nil {
		e.renewal.Stop()
		e.renewal = nil
	}
}

// record returns what the store should hold for this entry, and whether it
// should hold anything. An unsubscribe awaiting verification is saved as
// [StateUnsubscribed] so that a restart can resume it.
func (e *subEntry) record() (Subscription, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	sub := e.sub
	switch {
	case e.forgotten:
		return sub, false
	case e.pendingMode == modeUnsubscribe:
		// Unsubscribing something already denied or expired leaves nothing
		// worth resuming, and a saved record would be restored as live.
		live := sub.State == StateActive || sub.State == StatePending
		sub.State = StateUnsubscribed
		return sub, live
	case e.pendingMode == modeSubscribe:
		return sub, true
	default:
		return sub, sub.State == StateActive || sub.State == StatePending || sub.State == StateExpired
	}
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
	e.beginLocked(mode)
}

// beginLocked is begin with mu held. A handshake already outstanding keeps its
// channel, so that whoever is waiting on it wakes when this one settles.
func (e *subEntry) beginLocked(mode string) {
	if e.pendingMode == "" {
		e.done = make(chan struct{})
		e.accepted = false
	}
	e.pendingMode = mode
	e.err = nil
}

// beginRenewal starts a renewal handshake, unless the subscription stopped
// being active since the timer fired. Checking and starting under one lock
// keeps a renewal from reviving a subscription the hub has just revoked.
func (e *subEntry) beginRenewal() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sub.State != StateActive || e.pendingMode == modeUnsubscribe || e.forgotten {
		return false
	}
	e.beginLocked(modeSubscribe)
	return true
}

// abortRenewal gives up on a renewal that could not be sent. It reports
// whether one was still outstanding.
func (e *subEntry) abortRenewal() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pendingMode != modeSubscribe || e.sub.State != StateActive || e.accepted {
		return false
	}
	e.pendingMode = ""
	close(e.done)
	return true
}

// accept records that the hub took the outstanding request.
func (e *subEntry) accept() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pendingMode == modeSubscribe {
		e.accepted = true
	}
}

// awaitingVerification reports whether an accepted renewal is still
// outstanding.
func (e *subEntry) awaitingVerification() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pendingMode == modeSubscribe && e.sub.State == StateActive && e.accepted
}

// reinstate returns to the handshake that an abandoned unsubscribe interrupted,
// without settling, so whoever is waiting on it goes on waiting. It reports
// whether the unsubscribe was still outstanding.
func (e *subEntry) reinstate(previous string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pendingMode != modeUnsubscribe {
		return false
	}
	e.pendingMode = previous
	return true
}

// expire ends a subscription whose lease ran out, unless something else is
// already ending it.
func (e *subEntry) expire() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sub.State != StateActive || e.pendingMode == modeUnsubscribe || e.forgotten {
		return false
	}
	if e.pendingMode != "" {
		e.pendingMode = ""
		close(e.done)
	}
	e.sub.State = StateExpired
	return true
}

// deny applies a denial notification. A hub may send one for a request it is
// still verifying, or at any later point to revoke a subscription it already
// accepted, so this covers an active subscription as well as a pending one.
// Renewal stops either way, or it would ask for the subscription back.
//
// https://www.w3.org/TR/websub/#subscription-validation
func (e *subEntry) deny(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	pending := e.pendingMode != ""
	if !pending && e.sub.State != StateActive {
		return
	}
	if e.renewal != nil {
		e.renewal.Stop()
		e.renewal = nil
	}
	e.sub.State = StateDenied
	e.err = err
	e.pendingMode = ""
	if pending {
		close(e.done)
	}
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
