package websub

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
)

// MaxDiscoveryBody caps how much of a discovery response this package reads.
// Discovery only needs headers and, for document based mechanisms, the head
// of the document, so a hostile or runaway topic URL cannot exhaust memory.
const MaxDiscoveryBody = 1 << 20

// Discovery is what a topic URL advertises about itself.
//
// https://www.w3.org/TR/websub/#discovery
type Discovery struct {
	// Topic is the canonical topic URL, taken from the rel=self link. It
	// falls back to the URL discovery finished at, following redirects, when
	// no rel=self is advertised.
	Topic string

	// Hubs are the advertised rel=hub URLs, in the order found. WebSub
	// permits more than one; a subscriber that wants redundancy subscribes
	// at several, and one that does not uses the first.
	Hubs []string

	// ContentType is the media type of the discovery response, with
	// parameters stripped.
	ContentType string
}

// Hub returns the first advertised hub, or the empty string if the topic
// advertised none.
func (d *Discovery) Hub() string {
	if len(d.Hubs) == 0 {
		return ""
	}
	return d.Hubs[0]
}

// Discover fetches topicURL and reports the hub and canonical topic it
// advertises, using [http.DefaultClient] and [ModeWebSub] rules. Subscribers
// should call [Subscriber.Discover] instead so the configured client, mode,
// and logger apply.
func Discover(ctx context.Context, topicURL string) (*Discovery, error) {
	return discover(ctx, http.DefaultClient, ModeWebSub, topicURL)
}

func discover(ctx context.Context, client *http.Client, mode Mode, topicURL string) (*Discovery, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, topicURL, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDiscoveryFailed, err)
	}
	req.Header.Set("Accept", discoveryAccept)

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDiscoveryFailed, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%w: %s responded %s", ErrDiscoveryFailed, topicURL, resp.Status)
	}

	// Relative links resolve against the URL the request finished at, not
	// the one it started at, so a redirected topic still resolves correctly.
	base := resp.Request.URL

	d := &Discovery{ContentType: mediaType(resp.Header.Get("Content-Type"))}
	for _, link := range ParseLinkHeader(resp.Header.Values("Link"), base) {
		d.absorb(link)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxDiscoveryBody))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDiscoveryFailed, err)
	}

	// Headers win. The document is only consulted for a relation the headers
	// did not supply, which is the priority order the spec sets out.
	if d.Topic == "" || len(d.Hubs) == 0 {
		for _, link := range documentLinks(body, d.ContentType, mode, base) {
			d.absorb(link)
		}
	}

	if d.Topic == "" {
		d.Topic = base.String()
	}
	if len(d.Hubs) == 0 {
		return nil, fmt.Errorf("%w: %s advertises no hub", ErrDiscoveryFailed, topicURL)
	}
	return d, nil
}

// documentLinks extracts links from a topic document, choosing a parser by
// media type.
//
// WebSub sniffs when the media type is missing or unrecognized, since the
// ordered fallback chain is required there. PubSubHubbub 0.4 treats document
// discovery as best effort, so it only parses what the response declares.
func documentLinks(body []byte, contentType string, mode Mode, base *url.URL) []Link {
	switch {
	case isHTMLType(contentType):
		return parseHTMLLinks(body, base)
	case isXMLType(contentType):
		return parseXMLLinks(body, base)
	case mode.rules().discoveryBestEffort:
		return nil
	}

	if trimmed := bytes.TrimLeft(body, " \t\r\n\ufeff"); bytes.HasPrefix(trimmed, []byte("<?xml")) {
		return parseXMLLinks(body, base)
	}
	if links := parseXMLLinks(body, base); len(links) > 0 {
		return links
	}
	return parseHTMLLinks(body, base)
}

func isHTMLType(contentType string) bool {
	return contentType == "text/html" || contentType == "application/xhtml+xml"
}

func isXMLType(contentType string) bool {
	switch contentType {
	case "application/atom+xml", "application/rss+xml", "application/xml", "text/xml", "application/rdf+xml":
		return true
	}
	return strings.HasSuffix(contentType, "+xml")
}

const discoveryAccept = "text/html, application/xhtml+xml, application/atom+xml, application/rss+xml, application/xml;q=0.9, */*;q=0.8"

// absorb records a link if it carries a rel this package cares about. The
// first rel=self wins, since WebSub takes the first match in document order.
func (d *Discovery) absorb(l Link) {
	for _, rel := range l.Rels {
		switch rel {
		case "hub":
			d.Hubs = append(d.Hubs, l.URL)
		case "self":
			if d.Topic == "" {
				d.Topic = l.URL
			}
		}
	}
}

// Link is one entry of an HTTP Link header.
//
// https://www.rfc-editor.org/rfc/rfc8288
type Link struct {
	// URL is the link target, resolved against the document it came from.
	URL string

	// Rels are the lowercased values of the rel parameter. RFC 8288 allows
	// several in one parameter, separated by whitespace.
	Rels []string
}

// HasRel reports whether l carries rel.
func (l Link) HasRel(rel string) bool {
	for _, r := range l.Rels {
		if r == rel {
			return true
		}
	}
	return false
}

// ParseLinkHeader parses the values of one or more Link headers. Relative
// targets are resolved against base when it is non-nil. Entries that are not
// parseable are skipped rather than failing the whole header, which is what
// RFC 8288 asks of consumers.
func ParseLinkHeader(values []string, base *url.URL) []Link {
	var links []Link
	for _, value := range values {
		for _, field := range splitLinkFields(value) {
			if l, ok := parseLinkField(field, base); ok {
				links = append(links, l)
			}
		}
	}
	return links
}

// splitLinkFields splits a Link header on commas that separate entries,
// ignoring commas inside a quoted parameter value.
func splitLinkFields(value string) []string {
	var (
		fields []string
		start  int
		quoted bool
	)
	for i := 0; i < len(value); i++ {
		switch value[i] {
		case '"':
			quoted = !quoted
		case '\\':
			if quoted {
				i++
			}
		case ',':
			if !quoted {
				fields = append(fields, value[start:i])
				start = i + 1
			}
		}
	}
	return append(fields, value[start:])
}

func parseLinkField(field string, base *url.URL) (Link, bool) {
	field = strings.TrimSpace(field)
	if !strings.HasPrefix(field, "<") {
		return Link{}, false
	}
	end := strings.Index(field, ">")
	if end < 0 {
		return Link{}, false
	}

	target := strings.TrimSpace(field[1:end])
	ref, err := url.Parse(target)
	if err != nil {
		return Link{}, false
	}
	if base != nil {
		ref = base.ResolveReference(ref)
	}

	l := Link{URL: ref.String()}
	for _, param := range splitParams(field[end+1:]) {
		name, value, ok := strings.Cut(param, "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(name), "rel") {
			continue
		}
		if l.Rels != nil {
			// RFC 8288: a second rel parameter on the same link is ignored.
			continue
		}
		l.Rels = strings.Fields(strings.ToLower(unquote(strings.TrimSpace(value))))
	}
	if len(l.Rels) == 0 {
		return Link{}, false
	}
	return l, true
}

// splitParams splits the parameter part of a link field on semicolons that
// are not inside a quoted value.
func splitParams(s string) []string {
	var (
		params []string
		start  int
		quoted bool
	)
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"':
			quoted = !quoted
		case '\\':
			if quoted {
				i++
			}
		case ';':
			if !quoted {
				params = append(params, s[start:i])
				start = i + 1
			}
		}
	}
	params = append(params, s[start:])

	out := params[:0]
	for _, p := range params {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func unquote(s string) string {
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return s
	}
	return strings.ReplaceAll(s[1:len(s)-1], `\`, "")
}

func mediaType(header string) string {
	if header == "" {
		return ""
	}
	mt, _, err := mime.ParseMediaType(header)
	if err != nil {
		return strings.TrimSpace(strings.ToLower(header))
	}
	return mt
}
