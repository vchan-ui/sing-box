package option

import (
	"encoding/json"
	"testing"
)

func TestV2RayHTTP2TransportOptions(t *testing.T) {
	var options V2RayTransportOptions
	if err := json.Unmarshal([]byte(`{"type":"h2","path":"/edge"}`), &options); err != nil {
		t.Fatal(err)
	}
	if options.Type != "h2" {
		t.Fatalf("unexpected transport type: %q", options.Type)
	}
	if options.HTTPOptions.Path != "/edge" {
		t.Fatalf("unexpected HTTP/2 path: %q", options.HTTPOptions.Path)
	}

	encoded, err := json.Marshal(options)
	if err != nil {
		t.Fatal(err)
	}
	var decoded V2RayTransportOptions
	if err = json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Type != "h2" || decoded.HTTPOptions.Path != "/edge" {
		t.Fatalf("unexpected round-trip result: %#v", decoded)
	}
}

func TestV2RayXHTTPTransportOptions(t *testing.T) {
	var options V2RayTransportOptions
	if err := json.Unmarshal([]byte(`{"type":"xhttp","mode":"stream-one","host":"edge.example.com","path":"/edge"}`), &options); err != nil {
		t.Fatal(err)
	}
	if options.Type != "xhttp" {
		t.Fatalf("unexpected transport type: %q", options.Type)
	}
	if options.XHTTPOptions.Host != "edge.example.com" || options.XHTTPOptions.Path != "/edge" {
		t.Fatalf("unexpected XHTTP options: %#v", options.XHTTPOptions)
	}
	encoded, err := json.Marshal(options)
	if err != nil {
		t.Fatal(err)
	}
	var decoded V2RayTransportOptions
	if err = json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Type != "xhttp" || decoded.XHTTPOptions.Mode != "stream-one" || decoded.XHTTPOptions.Path != "/edge" {
		t.Fatalf("unexpected XHTTP round-trip result: %#v", decoded)
	}
}

func TestV2RayXHTTPStreamUpOptions(t *testing.T) {
	var options V2RayTransportOptions
	if err := json.Unmarshal([]byte(`{"type":"xhttp","mode":"stream-up","host":"edge.example.com","path":"/edge?token=abc"}`), &options); err != nil {
		t.Fatal(err)
	}
	if options.XHTTPOptions.Mode != "stream-up" || options.XHTTPOptions.Path != "/edge?token=abc" {
		t.Fatalf("unexpected XHTTP stream-up options: %#v", options.XHTTPOptions)
	}
	encoded, err := json.Marshal(options)
	if err != nil { t.Fatal(err) }
	var decoded V2RayTransportOptions
	if err = json.Unmarshal(encoded, &decoded); err != nil { t.Fatal(err) }
	if decoded.XHTTPOptions.Mode != "stream-up" {
		t.Fatalf("unexpected XHTTP stream-up round-trip: %#v", decoded.XHTTPOptions)
	}
}

func TestV2RayXHTTPPacketUpOptions(t *testing.T) {
	var options V2RayTransportOptions
	if err := json.Unmarshal([]byte(`{"type":"xhttp","mode":"packet-up","path":"/edge"}`), &options); err != nil {
		t.Fatal(err)
	}
	if options.XHTTPOptions.Mode != "packet-up" {
		t.Fatalf("unexpected XHTTP mode: %q", options.XHTTPOptions.Mode)
	}
	encoded, err := json.Marshal(options)
	if err != nil { t.Fatal(err) }
	var decoded V2RayTransportOptions
	if err = json.Unmarshal(encoded, &decoded); err != nil { t.Fatal(err) }
	if decoded.XHTTPOptions.Mode != "packet-up" {
		t.Fatalf("unexpected XHTTP packet-up round-trip: %#v", decoded.XHTTPOptions)
	}
}

func TestV2RayH2CTransportOptions(t *testing.T) {
	var options V2RayTransportOptions
	if err := json.Unmarshal([]byte(`{"type":"h2c","path":"/cleartext","method":"POST"}`), &options); err != nil {
		t.Fatal(err)
	}
	if options.Type != "h2c" || options.HTTPOptions.Path != "/cleartext" || options.HTTPOptions.Method != "POST" {
		t.Fatalf("unexpected H2C options: %#v", options)
	}
	encoded, err := json.Marshal(options)
	if err != nil { t.Fatal(err) }
	var decoded V2RayTransportOptions
	if err = json.Unmarshal(encoded, &decoded); err != nil { t.Fatal(err) }
	if decoded.Type != "h2c" || decoded.HTTPOptions.Method != "POST" {
		t.Fatalf("unexpected H2C round-trip: %#v", decoded)
	}
}
