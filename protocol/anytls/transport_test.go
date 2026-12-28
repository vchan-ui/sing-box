package anytls

import (
	"testing"

	C "github.com/sagernet/sing-box/constant"
)

func TestSupportsAnyTLSTCPTransport(t *testing.T) {
	for _, transportType := range []string{
		C.V2RayTransportTypeHTTP,
		C.V2RayTransportTypeHTTP2,
		C.V2RayTransportTypeXHTTP,
		C.V2RayTransportTypeWebsocket,
		C.V2RayTransportTypeGRPC,
		C.V2RayTransportTypeHTTPUpgrade,
	} {
		if !supportsAnyTLSTCPTransport(transportType) {
			t.Errorf("expected TCP transport %q to be supported", transportType)
		}
	}
	for _, transportType := range []string{
		C.V2RayTransportTypeH2C,
		C.V2RayTransportTypeQUIC,
		"unknown",
	} {
		if supportsAnyTLSTCPTransport(transportType) {
			t.Errorf("unexpectedly accepted transport %q", transportType)
		}
	}
}
