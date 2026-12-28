package v2rayxhttp

import E "github.com/sagernet/sing/common/exceptions"

// validateMode accepts only the XHTTP mode implemented by this transport.
// Other modes have different session and request semantics and must not be
// silently treated as stream-one.
func validateMode(mode string) error {
	if mode == "" || mode == "stream-one" {
		return nil
	}
	return E.New("unsupported XHTTP mode: ", mode, " (implemented: stream-one)")
}
