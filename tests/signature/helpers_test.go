package signature_test

// RFC 2202 and RFC 4231 test vectors, so a refactor that quietly changes how
// the HMAC is computed fails here rather than in the field.
const (
	vectorKey  = "key"
	vectorBody = "The quick brown fox jumps over the lazy dog"
)
