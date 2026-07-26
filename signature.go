package websub

import (
	"crypto/hmac"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"fmt"
	"hash"
	"strings"
)

// SignatureHeader carries the HMAC of a content distribution request body.
//
// https://www.w3.org/TR/websub/#authenticated-content-distribution
const SignatureHeader = "X-Hub-Signature"

// SignatureAlgorithm names the hash a hub uses to sign distributed content.
// The wire format is the algorithm name, an equals sign, then the HMAC in
// lowercase hex.
type SignatureAlgorithm string

// Algorithms WebSub permits. SHA1 exists for PubSubHubbub 0.4 hubs. It is
// accepted on verify but never chosen for signing.
const (
	SHA1   SignatureAlgorithm = "sha1"
	SHA256 SignatureAlgorithm = "sha256"
	SHA384 SignatureAlgorithm = "sha384"
	SHA512 SignatureAlgorithm = "sha512"
)

// DefaultSignatureAlgorithm is what a hub signs with unless configured
// otherwise. WebSub requires hubs to support SHA1 but recommends against it.
const DefaultSignatureAlgorithm = SHA256

// MaxSecretLength is the longest secret WebSub permits. Subscribers must not
// send more, and hubs may reject more.
//
// https://www.w3.org/TR/websub/#subscriber-sends-subscription-request
const MaxSecretLength = 200

func (a SignatureAlgorithm) hashFunc() (func() hash.Hash, bool) {
	switch a {
	case SHA1:
		return sha1.New, true
	case SHA256:
		return sha256.New, true
	case SHA384:
		return sha512.New384, true
	case SHA512:
		return sha512.New, true
	default:
		return nil, false
	}
}

// Valid reports whether a names an algorithm this package can compute.
func (a SignatureAlgorithm) Valid() bool {
	_, ok := a.hashFunc()
	return ok
}

// Sign returns an X-Hub-Signature value for body, keyed by secret.
func Sign(alg SignatureAlgorithm, secret string, body []byte) (string, error) {
	sum, err := mac(alg, secret, body)
	if err != nil {
		return "", err
	}
	return string(alg) + "=" + hex.EncodeToString(sum), nil
}

// Verify checks an X-Hub-Signature header value against body and secret. It
// returns nil only if the header is well formed, names a supported
// algorithm, and matches.
//
// An empty header is an error whenever a secret is configured. WebSub
// requires subscribers to reject unsigned content on an authenticated
// subscription rather than fall back to trusting it.
func Verify(header, secret string, body []byte) error {
	alg, want, err := parseSignature(header)
	if err != nil {
		return err
	}
	got, err := mac(alg, secret, body)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, err)
	}
	if !hmac.Equal(want, got) {
		return fmt.Errorf("%w: %s digest mismatch", ErrInvalidSignature, alg)
	}
	return nil
}

func mac(alg SignatureAlgorithm, secret string, body []byte) ([]byte, error) {
	newHash, ok := alg.hashFunc()
	if !ok {
		return nil, fmt.Errorf("websub: unsupported signature algorithm %q", string(alg))
	}
	h := hmac.New(newHash, []byte(secret))
	h.Write(body)
	return h.Sum(nil), nil
}

// parseSignature splits an X-Hub-Signature value into its algorithm and its
// decoded digest.
func parseSignature(header string) (SignatureAlgorithm, []byte, error) {
	header = strings.TrimSpace(header)
	if header == "" {
		return "", nil, fmt.Errorf("%w: no %s header", ErrInvalidSignature, SignatureHeader)
	}
	name, digest, ok := strings.Cut(header, "=")
	if !ok {
		return "", nil, fmt.Errorf("%w: malformed %s header", ErrInvalidSignature, SignatureHeader)
	}
	alg := SignatureAlgorithm(strings.ToLower(strings.TrimSpace(name)))
	if !alg.Valid() {
		return "", nil, fmt.Errorf("%w: unsupported algorithm %q", ErrInvalidSignature, name)
	}
	raw, err := hex.DecodeString(strings.TrimSpace(digest))
	if err != nil {
		return "", nil, fmt.Errorf("%w: digest is not hex", ErrInvalidSignature)
	}
	return alg, raw, nil
}
