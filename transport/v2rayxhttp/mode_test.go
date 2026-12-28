package v2rayxhttp

import "testing"

func TestValidateMode(t *testing.T) {
	for _, mode := range []string{"", "stream-one", "stream-up", "packet-up"} {
		if err := validateMode(mode); err != nil {
			t.Fatalf("mode %q should be accepted: %v", mode, err)
		}
	}
	for _, mode := range []string{"auto", "stream-up-down"} {
		if err := validateMode(mode); err == nil {
			t.Fatalf("mode %q should be rejected until implemented", mode)
		}
	}
}
