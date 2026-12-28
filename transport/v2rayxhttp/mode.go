package v2rayxhttp

import E "github.com/sagernet/sing/common/exceptions"

// validateMode accepts only modes implemented by this transport. Unsupported
// XHTTP modes must not be silently mapped to a different wire protocol.
func validateMode(mode string) error {
	switch mode {
	case "", "stream-one", "stream-up":
		return nil
	default:
		return E.New("unsupported XHTTP mode: ", mode)
	}
}
