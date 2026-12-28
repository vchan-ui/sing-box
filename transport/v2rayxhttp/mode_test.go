package v2rayxhttp

import "testing"

func TestValidateMode(t *testing.T) {
	for _, mode := range []string{"", "stream-one"} {
		if err := validateMode(mode); err != nil {
			t.Fatalf("mode %q should be accepted: %v", mode, err)
		}
	}
	for _, mode := range []string{"auto", "stream-up", "stream-up-down", "packet-up"} {
		if err := validateMode(mode); err == nil {
			t.Fatalf("mode %q should be rejected until implemented", mode)
		}
	}
}
