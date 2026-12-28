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
