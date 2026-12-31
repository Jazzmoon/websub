package websub

import (
	"context"
	"net/url"
	"sync"
	"time"
)

// pacer spaces out requests to each hub. Hubs limit how fast they may be
// asked, so the spacing is per hub host, and one hub's backlog does not hold
// up another's.
type pacer struct {
	interval time.Duration

	mu     sync.Mutex
	turn   map[string]chan struct{} // host -> held by whoever is next to send
	next   map[string]time.Time     // host -> earliest start of the next request
	paused map[string]time.Time     // host -> when the hub said to come back
}

func newPacer(perSecond float64) *pacer {
	p := &pacer{
		turn:   make(map[string]chan struct{}),
		next:   make(map[string]time.Time),
		paused: make(map[string]time.Time),
	}
	if perSecond > 0 {
		// Capped before converting, since a tiny rate overflows a Duration.
		p.interval = time.Duration(min(float64(time.Second)/perSecond, float64(time.Hour)))
	}
	return p
}

// wait blocks until a request to hubURL may be sent, or ctx ends.
//
// Callers queue for a turn and only the one holding it waits out the spacing,
// so a caller that gives up leaves no slot reserved behind it.
func (p *pacer) wait(ctx context.Context, hubURL string) error {
	host := hubHost(hubURL)

	p.mu.Lock()
	turn, ok := p.turn[host]
	if !ok {
		turn = make(chan struct{}, 1)
		p.turn[host] = turn
	}
	p.mu.Unlock()

	select {
	case turn <- struct{}{}:
		defer func() { <-turn }()
	case <-ctx.Done():
		return ctx.Err()
	}

	for {
		p.mu.Lock()
		now := time.Now()
		at := p.next[host]
		if until := p.paused[host]; until.After(at) {
			at = until
		}
		if !at.After(now) {
			p.next[host] = now.Add(p.interval)
			p.mu.Unlock()
			return ctx.Err()
		}
		p.mu.Unlock()

		// Looped rather than trusted, since a pause may arrive meanwhile.
		if err := sleep(ctx, at.Sub(now)); err != nil {
			return err
		}
	}
}

// pause holds back every request to hubURL for d.
func (p *pacer) pause(hubURL string, d time.Duration) {
	host := hubHost(hubURL)
	p.mu.Lock()
	defer p.mu.Unlock()
	if until := time.Now().Add(d); until.After(p.paused[host]) {
		p.paused[host] = until
	}
}

func hubHost(hubURL string) string {
	if u, err := url.Parse(hubURL); err == nil {
		return u.Host
	}
	return hubURL
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
