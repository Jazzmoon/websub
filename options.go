package websub

import (
	"log/slog"
	"net/http"
	"time"
)

// Option configures any of the three roles. Options that only make sense for
// one of them implement the narrower interface instead.
type Option interface {
	SubscriberOption
	PublisherOption
	HubOption
}

// SubscriberOption configures a [Subscriber] at construction.
type SubscriberOption interface {
	applySubscriber(*subscriberConfig)
}

// PublisherOption configures a [Publisher] at construction.
type PublisherOption interface {
	applyPublisher(*publisherConfig)
}

// HubOption configures a [Hub] at construction.
type HubOption interface {
	applyHub(*hubConfig)
}

// SubscribeOption configures a single call to [Subscriber.Subscribe].
type SubscribeOption interface {
	applySubscribe(*subscribeConfig)
}

type subscriberConfig struct {
	mode        Mode
	client      *http.Client
	logger      *slog.Logger
	userAgent   string
	maxBodySize int64
	autoRenew   bool
	renewAt     float64
	store       SubscriptionStore
	rateLimit   float64
	now         func() time.Time
}

type publisherConfig struct {
	mode      Mode
	client    *http.Client
	logger    *slog.Logger
	userAgent string
	hubs      []string
}

type hubConfig struct {
	mode        Mode
	client      *http.Client
	logger      *slog.Logger
	userAgent   string
	store       SubscriptionStore
	algorithm   SignatureAlgorithm
	minLease    time.Duration
	maxLease    time.Duration
	maxBodySize int64
	hooks       Hooks
	attempts    int
	backoff     time.Duration
	concurrency int
	now         func() time.Time
}

type subscribeConfig struct {
	secret string
	lease  time.Duration
	hub    string
	topic  string
}

// WithMode selects the specification whose semantics apply. The default is
// [ModeWebSub].
func WithMode(m Mode) Option { return modeOption(m) }

type modeOption Mode

func (o modeOption) applySubscriber(c *subscriberConfig) { c.mode = Mode(o) }
func (o modeOption) applyPublisher(c *publisherConfig)   { c.mode = Mode(o) }
func (o modeOption) applyHub(c *hubConfig)               { c.mode = Mode(o) }

// WithHTTPClient sets the client used for outbound requests: discovery and
// subscription requests for a subscriber, publish notifications for a
// publisher, and content delivery for a hub. The default is a client with a
// 30 second timeout.
//
// Give a hub a client with a generous connection pool. It fans one publish
// out to every subscriber at once.
func WithHTTPClient(c *http.Client) Option { return clientOption{c} }

type clientOption struct{ c *http.Client }

func (o clientOption) applySubscriber(c *subscriberConfig) { c.client = o.c }
func (o clientOption) applyPublisher(c *publisherConfig)   { c.client = o.c }
func (o clientOption) applyHub(c *hubConfig)               { c.client = o.c }

// WithLogger sets the logger. The default discards everything, so nothing is
// written unless you ask for it.
func WithLogger(l *slog.Logger) Option { return loggerOption{l} }

type loggerOption struct{ l *slog.Logger }

func (o loggerOption) applySubscriber(c *subscriberConfig) { c.logger = o.l }
func (o loggerOption) applyPublisher(c *publisherConfig)   { c.logger = o.l }
func (o loggerOption) applyHub(c *hubConfig)               { c.logger = o.l }

// WithUserAgent sets the User-Agent sent on outbound requests. WebSub asks
// hubs to identify themselves as a hub, which the default does.
func WithUserAgent(ua string) Option { return userAgentOption(ua) }

type userAgentOption string

func (o userAgentOption) applySubscriber(c *subscriberConfig) { c.userAgent = string(o) }
func (o userAgentOption) applyPublisher(c *publisherConfig)   { c.userAgent = string(o) }
func (o userAgentOption) applyHub(c *hubConfig)               { c.userAgent = string(o) }

// WithMaxBodySize caps how much of a content distribution request body is
// read, in bytes. Bodies larger than the cap are rejected rather than
// truncated, since a truncated body would fail signature verification
// anyway. The default is 8 MiB.
func WithMaxBodySize(n int64) interface {
	SubscriberOption
	HubOption
} {
	return maxBodyOption(n)
}

type maxBodyOption int64

func (o maxBodyOption) applySubscriber(c *subscriberConfig) { c.maxBodySize = int64(o) }
func (o maxBodyOption) applyHub(c *hubConfig)               { c.maxBodySize = int64(o) }

// WithoutAutoRenew stops a subscriber renewing its leases.
//
// Renewal is on by default because WebSub leases are finite and hubs are
// required to enforce them, so a subscription that is never renewed just
// stops delivering, with nothing anywhere reporting that it did. Turn it off
// if your program manages subscription lifetime itself, or if it is not
// running continuously.
func WithoutAutoRenew() SubscriberOption { return autoRenewOption(false) }

type autoRenewOption bool

func (o autoRenewOption) applySubscriber(c *subscriberConfig) { c.autoRenew = bool(o) }

// WithRenewAt sets when a lease is renewed, as a fraction of the duration
// the hub granted. The default is [DefaultRenewAt], so a one hour lease is
// renewed after 48 minutes, leaving room for a failed attempt to be retried
// before the subscription actually lapses.
//
// Values outside the open interval (0, 1) are rejected: renewing at or after
// expiry is not renewal, and renewing immediately is a loop.
func WithRenewAt(fraction float64) SubscriberOption { return renewAtOption(fraction) }

type renewAtOption float64

func (o renewAtOption) applySubscriber(c *subscriberConfig) { c.renewAt = float64(o) }

// WithRateLimit caps how many subscribe, renew, and unsubscribe requests a
// subscriber sends each hub per second. Requests over the cap wait their turn,
// so [Subscriber.Subscribe] can block for as long as its context allows. The
// default, zero, sets no cap.
//
// Set it to what the hub allows. It matters most after a restart, when every
// lapsed subscription is asked for again.
func WithRateLimit(requestsPerSecond float64) SubscriberOption {
	return rateLimitOption(requestsPerSecond)
}

type rateLimitOption float64

func (o rateLimitOption) applySubscriber(c *subscriberConfig) { c.rateLimit = float64(o) }

// WithStore sets where subscription state is kept. Use a backend from
// storage/* for anything that has to outlive a process.
//
// A [Hub] defaults to [NewMemoryStore], which loses everything on restart.
//
// A [Subscriber] keeps no store by default. Given one, it saves its
// subscriptions as they change, and [NewSubscriber] loads them again, so that
// a restarted process still accepts content, can unsubscribe, and goes on
// renewing. Only subscriptions whose callback sits under this subscriber's
// callback URL are loaded, so that URL must stay the same across restarts.
// Secrets are stored along with everything else.
//
// Do not give a hub and a subscriber the same store: both key records on
// topic and callback, and would overwrite each other's. Running several
// subscriber instances over one store is not supported, since each loads the
// records only when it starts.
func WithStore(s SubscriptionStore) interface {
	SubscriberOption
	HubOption
} {
	return storeOption{s}
}

type storeOption struct{ s SubscriptionStore }

func (o storeOption) applyHub(c *hubConfig)               { c.store = o.s }
func (o storeOption) applySubscriber(c *subscriberConfig) { c.store = o.s }

// WithSignatureAlgorithm sets the hash a hub signs content with. The default
// is [DefaultSignatureAlgorithm]. WebSub allows sha1 for compatibility with
// older subscribers but recommends against it.
func WithSignatureAlgorithm(alg SignatureAlgorithm) HubOption { return algorithmOption(alg) }

type algorithmOption SignatureAlgorithm

func (o algorithmOption) applyHub(c *hubConfig) { c.algorithm = SignatureAlgorithm(o) }

// WithLeaseBounds sets the range of lease durations a hub grants. Requests
// outside it are clamped rather than refused, which is what the spec has in
// mind when it says a hub may respect the requested value or not.
//
// WebSub forbids perpetual leases, so a hub in [ModeWebSub] always grants
// something inside these bounds.
func WithLeaseBounds(minLease, maxLease time.Duration) HubOption {
	return leaseBoundsOption{minLease, maxLease}
}

type leaseBoundsOption struct{ min, max time.Duration }

func (o leaseBoundsOption) applyHub(c *hubConfig) {
	c.minLease, c.maxLease = o.min, o.max
}

// WithDeliveryRetry sets how hard a hub tries to deliver content. attempts
// counts the first try, so 1 means no retry. The delay doubles after each
// failure, starting at backoff.
//
// Be careful raising these. A hub retrying aggressively across many
// subscribers is a denial of service against itself.
func WithDeliveryRetry(attempts int, backoff time.Duration) HubOption {
	return retryOption{attempts, backoff}
}

type retryOption struct {
	attempts int
	backoff  time.Duration
}

func (o retryOption) applyHub(c *hubConfig) {
	c.attempts = max(o.attempts, 1)
	c.backoff = o.backoff
}

// WithDeliveryConcurrency caps how many subscribers a hub delivers to at
// once during a single publish.
func WithDeliveryConcurrency(n int) HubOption { return concurrencyOption(n) }

type concurrencyOption int

func (o concurrencyOption) applyHub(c *hubConfig) { c.concurrency = max(int(o), 1) }

// WithHubs sets the hubs a [Publisher] advertises and notifies. WebSub
// allows more than one, and expects a publisher that advertises several to
// notify all of them, which [Publisher.Publish] does.
func WithHubs(hubURLs ...string) PublisherOption { return hubsOption(hubURLs) }

type hubsOption []string

func (o hubsOption) applyPublisher(c *publisherConfig) { c.hubs = append(c.hubs, o...) }

// WithSecret sets the shared key the hub signs content with. Content that
// does not verify against it is dropped rather than delivered.
//
// WebSub caps a secret at [MaxSecretLength] bytes, which [Subscriber.Subscribe]
// enforces, and says one should only be sent over an HTTPS callback, which it
// logs a warning about rather than refusing.
//
// https://www.w3.org/TR/websub/#authenticated-content-distribution
func WithSecret(secret string) SubscribeOption { return secretOption(secret) }

type secretOption string

func (o secretOption) applySubscribe(c *subscribeConfig) { c.secret = string(o) }

// WithLease requests a lease duration. Hubs are free to grant less, and the
// granted value is what lands in [Subscription.Lease]. Under [ModePuSH04] a
// zero duration requests a permanent subscription; under [ModeWebSub] it
// falls back to [DefaultLease].
func WithLease(d time.Duration) SubscribeOption { return leaseOption(d) }

type leaseOption time.Duration

func (o leaseOption) applySubscribe(c *subscribeConfig) { c.lease = time.Duration(o) }

// WithHub subscribes at a known hub instead of discovering one. The topic
// URL is still used as given unless [WithTopic] overrides it.
func WithHub(hubURL string) SubscribeOption { return hubOption(hubURL) }

type hubOption string

func (o hubOption) applySubscribe(c *subscribeConfig) { c.hub = string(o) }

// WithTopic sets the canonical topic URL to send as hub.topic, for the case
// where it differs from the URL passed to Subscribe and discovery is being
// skipped.
func WithTopic(topicURL string) SubscribeOption { return topicOption(topicURL) }

type topicOption string

func (o topicOption) applySubscribe(c *subscribeConfig) { c.topic = string(o) }
