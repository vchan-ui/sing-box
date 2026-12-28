package v2rayxhttp

import E "github.com/sagernet/sing/common/exceptions"

func validateMode(mode string) error {
	switch mode {
	case "", "stream-one", "stream-up":
		return nil
	default:
		return E.New("unsupported XHTTP mode: ", mode)
	}
}
