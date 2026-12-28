package option

import (
	"encoding/json"
	"testing"
)

func TestAnyTLSInboundTransportOptions(t *testing.T) {
	var options AnyTLSInboundOptions
	if err := json.Unmarshal([]byte(`{"transport":{"type":"ws","path":"/anytls"}}`), &options); err != nil {
		t.Fatal(err)
	}
	if options.Transport == nil || options.Transport.Type != "ws" || options.Transport.WebsocketOptions.Path != "/anytls" {
		t.Fatalf("unexpected AnyTLS inbound transport options: %#v", options.Transport)
	}
}

func TestAnyTLSOutboundXHTTPOptions(t *testing.T) {
	var options AnyTLSOutboundOptions
	if err := json.Unmarshal([]byte(`{"transport":{"type":"xhttp","mode":"stream-up","path":"/anytls"}}`), &options); err != nil {
		t.Fatal(err)
	}
	if options.Transport == nil || options.Transport.Type != "xhttp" || options.Transport.XHTTPOptions.Mode != "stream-up" {
		t.Fatalf("unexpected AnyTLS outbound transport options: %#v", options.Transport)
	}
}
