package v2rayxhttp

import E "github.com/sagernet/sing/common/exceptions"

// validateMode accepts only XHTTP wire modes implemented by this transport.
func validateMode(mode string) error {
	switch mode {
	case "", "stream-one", "stream-up", "packet-up":
		return nil
	default:
		return E.New("unsupported XHTTP mode: ", mode)
	}
}
