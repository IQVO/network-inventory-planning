package http

import (
	"testing"

	"pgregory.net/rapid"
)

// TestIdempotencyKeyShapeProp: validIdempotencyKey accepts exactly the strings of at most
// maxIdempotencyKeyLen printable, non-space ASCII bytes (0x21..0x7e); a control byte, space, DEL or
// any non-ASCII byte anywhere, or one byte too many, makes it invalid. (The empty key is refused
// earlier, by checkIdempotencyKey, as "required".)
func TestIdempotencyKeyShapeProp(t *testing.T) {
	var printable []rune
	for r := rune(0x21); r <= 0x7e; r++ {
		printable = append(printable, r)
	}
	rapid.Check(t, func(t *rapid.T) {
		valid := rapid.StringOfN(rapid.RuneFrom(printable), 1, maxIdempotencyKeyLen, -1).Draw(t, "valid")
		if !validIdempotencyKey(valid) {
			t.Fatalf("%q must be valid", valid)
		}
		if tooLong := valid + rapid.StringOfN(rapid.RuneFrom(printable), maxIdempotencyKeyLen, maxIdempotencyKeyLen+5, -1).Draw(t, "tail"); validIdempotencyKey(tooLong) {
			t.Fatalf("%d-byte key must be invalid", len(tooLong))
		}
		bad := rapid.RuneFrom([]rune{0x00, 0x09, 0x0a, 0x1f, ' ', 0x7f, 0x80, 'é', '界'}).Draw(t, "bad")
		cut := rapid.IntRange(0, len(valid)).Draw(t, "cut")
		if polluted := valid[:cut] + string(bad) + valid[cut:]; len(polluted) <= maxIdempotencyKeyLen && validIdempotencyKey(polluted) {
			t.Fatalf("%q carries %U and must be invalid", polluted, bad)
		}
	})
}

// TestIdempotencyKeyAgreesWithItsDefinitionProp: on arbitrary strings the verdict equals the
// definition "short enough and every byte in 0x21..0x7e".
func TestIdempotencyKeyAgreesWithItsDefinitionProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		key := rapid.String().Draw(t, "key")
		want := len(key) <= maxIdempotencyKeyLen
		for _, b := range []byte(key) {
			want = want && b >= 0x21 && b <= 0x7e
		}
		if got := validIdempotencyKey(key); got != want {
			t.Fatalf("validIdempotencyKey(%q) = %v, want %v", key, got, want)
		}
	})
}
