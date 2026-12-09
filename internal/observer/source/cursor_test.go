package source

import "testing"

func TestReadCursorRoundTrip(t *testing.T) {
	for _, cursor := range []int64{0, 1, 778, 1<<62 + 1} {
		encoded := EncodeReadCursor(cursor)
		decoded, err := DecodeReadCursor(encoded)
		if err != nil {
			t.Fatalf("DecodeReadCursor(%q): %v", encoded, err)
		}
		if decoded != cursor {
			t.Fatalf("round trip = %d, want %d", decoded, cursor)
		}
	}
}

func TestDecodeReadCursorRejectsForeignValues(t *testing.T) {
	for _, value := range []string{
		"",
		"dlv1_eyJzZXEiOjF9",
		"src1_",
		"src1_!!!!",
		"src1_e30", // {}
	} {
		if _, err := DecodeReadCursor(value); err == nil {
			t.Errorf("DecodeReadCursor(%q) succeeded, want an error", value)
		}
	}
}
