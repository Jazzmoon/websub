package tests

import (
	"errors"
	"strings"
	"testing"

	"github.com/Jazzmoon/websub"
)

// RFC 2202 and RFC 4231 test vectors, so a refactor that quietly changes how
// the HMAC is computed fails here rather than in the field.
const (
	vectorKey  = "key"
	vectorBody = "The quick brown fox jumps over the lazy dog"
)

func TestSignKnownVectors(t *testing.T) {
	t.Parallel()

	cases := []struct {
		alg  websub.SignatureAlgorithm
		want string
	}{
		{websub.SHA1, "sha1=de7c9b85b8b78aa6bc8a7a36f70a90701c9db4d9"},
		{websub.SHA256, "sha256=f7bc83f430538424b13298e6aa6fb143ef4d59a14946175997479dbc2d1a3cd8"},
	}
	for _, tc := range cases {
		t.Run(string(tc.alg), func(t *testing.T) {
			got, err := websub.Sign(tc.alg, vectorKey, []byte(vectorBody))
			if err != nil {
				t.Fatalf("Sign: %v", err)
			}
			if got != tc.want {
				t.Errorf("Sign = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestSignVerifyRoundTrip(t *testing.T) {
	t.Parallel()

	algorithms := []websub.SignatureAlgorithm{websub.SHA1, websub.SHA256, websub.SHA384, websub.SHA512}
	for _, alg := range algorithms {
		t.Run(string(alg), func(t *testing.T) {
			signature, err := websub.Sign(alg, "secret", []byte("payload"))
			if err != nil {
				t.Fatalf("Sign: %v", err)
			}
			if err := websub.Verify(signature, "secret", []byte("payload")); err != nil {
				t.Errorf("Verify: %v", err)
			}
		})
	}
}

func TestSignUnsupportedAlgorithm(t *testing.T) {
	t.Parallel()

	if _, err := websub.Sign("md5", "secret", nil); err == nil {
		t.Fatal("Sign accepted md5")
	}
	if websub.SignatureAlgorithm("md5").Valid() {
		t.Error("md5 reported as valid")
	}
	if !websub.DefaultSignatureAlgorithm.Valid() {
		t.Error("the default algorithm is not valid")
	}
}

func TestVerifyRejects(t *testing.T) {
	t.Parallel()

	good, err := websub.Sign(websub.SHA256, "secret", []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}

	cases := map[string]struct {
		header string
		secret string
		body   string
	}{
		"empty header":          {"", "secret", "payload"},
		"no separator":          {"sha256", "secret", "payload"},
		"unsupported algorithm": {"md5=d41d8cd98f00b204e9800998ecf8427e", "secret", "payload"},
		"digest is not hex":     {"sha256=nothex", "secret", "payload"},
		"truncated digest":      {"sha256=f7bc83", "secret", "payload"},
		"wrong secret":          {good, "other", "payload"},
		"tampered body":         {good, "secret", "payload."},
		"algorithm swapped":     {strings.Replace(good, "sha256", "sha1", 1), "secret", "payload"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			err := websub.Verify(tc.header, tc.secret, []byte(tc.body))
			if !errors.Is(err, websub.ErrInvalidSignature) {
				t.Errorf("err = %v, want ErrInvalidSignature", err)
			}
		})
	}
}

func TestVerifyToleratesHeaderWhitespaceAndCase(t *testing.T) {
	t.Parallel()

	signature, err := websub.Sign(websub.SHA256, "secret", []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	for _, header := range []string{
		signature,
		" " + signature + " ",
		strings.ToUpper(strings.SplitN(signature, "=", 2)[0]) + "=" + strings.SplitN(signature, "=", 2)[1],
	} {
		if err := websub.Verify(header, "secret", []byte("payload")); err != nil {
			t.Errorf("Verify(%q): %v", header, err)
		}
	}
}

func TestVerifyEmptyBody(t *testing.T) {
	t.Parallel()

	signature, err := websub.Sign(websub.SHA256, "secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := websub.Verify(signature, "secret", []byte{}); err != nil {
		t.Errorf("Verify on an empty body: %v", err)
	}
}

// FuzzVerify checks the two properties that matter for the most security
// sensitive parsing in the package: it never panics, and it never accepts a
// header that was not produced from the same secret and body.
func FuzzVerify(f *testing.F) {
	f.Add("sha256=deadbeef", "secret", []byte("payload"))
	f.Add("", "", []byte(nil))
	f.Add("sha1=", "k", []byte("x"))
	f.Add("=====", "k", []byte("x"))
	f.Add("sha512=00", "k", []byte(""))

	f.Fuzz(func(t *testing.T, header, secret string, body []byte) {
		err := websub.Verify(header, secret, body)
		if err == nil {
			want, signErr := websub.Sign(websub.SignatureAlgorithm(strings.ToLower(strings.SplitN(strings.TrimSpace(header), "=", 2)[0])), secret, body)
			if signErr != nil {
				t.Fatalf("Verify accepted a header whose algorithm cannot sign: %q", header)
			}
			if !strings.EqualFold(strings.ReplaceAll(want, " ", ""), strings.ReplaceAll(strings.TrimSpace(header), " ", "")) {
				t.Fatalf("Verify accepted %q, which is not %q", header, want)
			}
		}
	})
}
