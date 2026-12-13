package payments

import "testing"

// Checkout may send the driver back only to a page on this site.
func TestSafeReturnPath(t *testing.T) {
	for p, want := range map[string]bool{
		"/drive/": true, "/": true,
		"": false, "drive/": false, "//evil.example/": false, "https://evil.example/": false,
		"/\\evil.example": false, "/drive/?x=1": false, "/a\r\nSet-Cookie: x": false,
	} {
		if got := SafeReturnPath(p); got != want {
			t.Errorf("SafeReturnPath(%q) = %v, want %v", p, got, want)
		}
	}
}
