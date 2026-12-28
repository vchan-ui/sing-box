package option

import (
	"encoding/json"
	"testing"
)

func TestAnyTLSTransportOptionsRoundTrip(t *testing.T) {
	inboundJSON := []byte(`{"tls":{"enabled":true},"users":[{"name":"test","password":"secret"}],"transport":{"type":"ws","path":"/anytls"}}`)
	var inbound AnyTLSInboundOptions
	if err := json.Unmarshal(inboundJSON, &inbound); err != nil {
		t.Fatal(err)
	}
	if inbound.Transport == nil || inbound.Transport.Type != "ws" || inbound.Transport.WebsocketOptions.Path != "/anytls" {
		t.Fatalf("unexpected AnyTLS inbound transport: %#v", inbound.Transport)
	}
	encodedInbound, err := json.Marshal(inbound)
	if err != nil {
		t.Fatal(err)
	}
	var decodedInbound AnyTLSInboundOptions
	if err = json.Unmarshal(encodedInbound, &decodedInbound); err != nil {
		t.Fatal(err)
	}
	if decodedInbound.Transport == nil || decodedInbound.Transport.Type != "ws" {
		t.Fatalf("unexpected AnyTLS inbound round-trip: %#v", decodedInbound.Transport)
	}

	outboundJSON := []byte(`{"server":"edge.example.com","server_port":443,"password":"secret","tls":{"enabled":true},"transport":{"type":"xhttp","mode":"stream-up","path":"/anytls"}}`)
	var outbound AnyTLSOutboundOptions
	if err = json.Unmarshal(outboundJSON, &outbound); err != nil {
		t.Fatal(err)
	}
	if outbound.Transport == nil || outbound.Transport.Type != "xhttp" || outbound.Transport.XHTTPOptions.Mode != "stream-up" {
		t.Fatalf("unexpected AnyTLS outbound transport: %#v", outbound.Transport)
	}
	encodedOutbound, err := json.Marshal(outbound)
	if err != nil {
		t.Fatal(err)
	}
	var decodedOutbound AnyTLSOutboundOptions
	if err = json.Unmarshal(encodedOutbound, &decodedOutbound); err != nil {
		t.Fatal(err)
	}
	if decodedOutbound.Transport == nil || decodedOutbound.Transport.Type != "xhttp" || decodedOutbound.Transport.XHTTPOptions.Mode != "stream-up" {
		t.Fatalf("unexpected AnyTLS outbound round-trip: %#v", decodedOutbound.Transport)
	}
}
