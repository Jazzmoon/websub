package websub

import (
	"bytes"
	"encoding/xml"
	"html"
	"io"
	"net/url"
	"strings"
)

// Link discovery inside a document body, for topics that advertise through
// markup instead of, or in addition to, HTTP headers.
//
// https://www.w3.org/TR/websub/#discovery

// parseXMLLinks pulls link elements out of an Atom or RSS document. Atom
// spells them <link rel="hub" href="...">; RSS borrows the same element from
// the Atom namespace. Both land on the same element name, so namespaces do
// not need to be resolved to find them.
//
// An RSS <link>https://example.com/</link> carries no rel and is skipped.
func parseXMLLinks(doc []byte, base *url.URL) []Link {
	decoder := xml.NewDecoder(bytes.NewReader(doc))
	decoder.Strict = false
	decoder.Entity = xml.HTMLEntity
	// Deliberately no AutoClose. It treats <link> as void, which is right
	// for HTML but wrong for RSS, where <link>https://example.com/</link>
	// has content and the closing tag would abort the parse.
	// Feeds in the wild declare all sorts of encodings. Reading the bytes as
	// they are finds ASCII attribute values in any of them, which is all
	// discovery needs.
	decoder.CharsetReader = func(_ string, input io.Reader) (io.Reader, error) {
		return input, nil
	}

	var links []Link
	for {
		token, err := decoder.Token()
		if err != nil {
			return links
		}
		start, ok := token.(xml.StartElement)
		if !ok || !strings.EqualFold(start.Name.Local, "link") {
			continue
		}

		var rel, href string
		for _, attr := range start.Attr {
			switch {
			case strings.EqualFold(attr.Name.Local, "rel"):
				rel = attr.Value
			case strings.EqualFold(attr.Name.Local, "href"):
				href = attr.Value
			}
		}
		if l, ok := makeLink(href, rel, base); ok {
			links = append(links, l)
		}
	}
}

// parseHTMLLinks scans an HTML document for <link> and <a> elements that
// carry a rel attribute, which is what Appendix A of RFC 8288 defines as the
// HTML serialization of a web link.
//
// HTML is not well formed XML, so this is a deliberately small scanner
// rather than a real parser: it walks tags, skips comments and the contents
// of script and style, and reads attributes off the two element names that
// matter. Anything it cannot make sense of it skips, since a malformed
// document should yield no links rather than an error.
func parseHTMLLinks(doc []byte, base *url.URL) []Link {
	var links []Link
	for i := 0; i < len(doc); {
		next := bytes.IndexByte(doc[i:], '<')
		if next < 0 {
			return links
		}
		i += next + 1

		switch {
		case bytes.HasPrefix(doc[i:], []byte("!--")):
			i = skipPast(doc, i+3, "-->")
			continue
		case i < len(doc) && (doc[i] == '!' || doc[i] == '?'):
			i = skipPast(doc, i, ">")
			continue
		case i < len(doc) && doc[i] == '/':
			i = skipPast(doc, i, ">")
			continue
		}

		name, rest := htmlTagName(doc[i:])
		offset := len(doc) - len(rest)

		switch strings.ToLower(name) {
		case "script", "style":
			// Their contents can hold anything that looks like a tag.
			i = skipPast(doc, offset, "</"+strings.ToLower(name))
			continue
		case "link", "a":
			attrs, end := htmlAttrs(doc, offset)
			if l, ok := makeLink(attrs["href"], attrs["rel"], base); ok {
				links = append(links, l)
			}
			i = end
		default:
			i = offset
		}
	}
	return links
}

// makeLink builds a Link from a raw href and rel pair, resolving the href
// against base. It reports false when either is missing or the href is not a
// URL.
func makeLink(href, rel string, base *url.URL) (Link, bool) {
	href, rel = strings.TrimSpace(html.UnescapeString(href)), html.UnescapeString(rel)
	rels := strings.Fields(strings.ToLower(rel))
	if href == "" || len(rels) == 0 {
		return Link{}, false
	}

	ref, err := url.Parse(href)
	if err != nil {
		return Link{}, false
	}
	if base != nil {
		ref = base.ResolveReference(ref)
	}
	return Link{URL: ref.String(), Rels: rels}, true
}

// htmlTagName reads the element name at the start of doc and returns it
// along with everything after it.
func htmlTagName(doc []byte) (string, []byte) {
	end := 0
	for end < len(doc) && !isHTMLSpace(doc[end]) && doc[end] != '>' && doc[end] != '/' {
		end++
	}
	return string(doc[:end]), doc[end:]
}

// htmlAttrs reads attributes until the end of the tag, and returns them
// keyed by lowercased name along with the offset just past the tag.
func htmlAttrs(doc []byte, i int) (map[string]string, int) {
	attrs := make(map[string]string)
	for i < len(doc) {
		for i < len(doc) && (isHTMLSpace(doc[i]) || doc[i] == '/') {
			i++
		}
		if i >= len(doc) || doc[i] == '>' {
			return attrs, i + 1
		}

		start := i
		for i < len(doc) && !isHTMLSpace(doc[i]) && doc[i] != '=' && doc[i] != '>' {
			i++
		}
		name := strings.ToLower(string(doc[start:i]))

		for i < len(doc) && isHTMLSpace(doc[i]) {
			i++
		}
		if i >= len(doc) || doc[i] != '=' {
			// A bare attribute, such as <link hidden rel=hub href=...>.
			attrs[name] = ""
			continue
		}
		i++
		for i < len(doc) && isHTMLSpace(doc[i]) {
			i++
		}
		if i >= len(doc) {
			return attrs, i
		}

		var value string
		switch quote := doc[i]; quote {
		case '"', '\'':
			i++
			start = i
			for i < len(doc) && doc[i] != quote {
				i++
			}
			value = string(doc[start:i])
			if i < len(doc) {
				i++
			}
		default:
			start = i
			for i < len(doc) && !isHTMLSpace(doc[i]) && doc[i] != '>' {
				i++
			}
			value = string(doc[start:i])
		}
		attrs[name] = value
	}
	return attrs, i
}

// skipPast returns the offset just past the next occurrence of sep, or the
// end of doc when there is none.
func skipPast(doc []byte, i int, sep string) int {
	if i >= len(doc) {
		return len(doc)
	}
	next := bytes.Index(bytes.ToLower(doc[i:]), []byte(sep))
	if next < 0 {
		return len(doc)
	}
	return i + next + len(sep)
}

func isHTMLSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f'
}
