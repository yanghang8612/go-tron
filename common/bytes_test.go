package common

import "testing"

func TestFromHexInvalidInput(t *testing.T) {
	for _, s := range []string{"0xdeadZZ", "0Xabcd!", "ffzz", "z"} {
		if got := FromHex(s); got != nil {
			t.Errorf("FromHex(%q) = %x, want nil", s, got)
		}
	}
	if got := ToHex(FromHex("0Xabc")); got != "0abc" {
		t.Fatalf("odd-length input decoded as %q", got)
	}
}
