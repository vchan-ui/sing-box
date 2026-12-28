package v2rayxhttp

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestValidateMode(t *testing.T) {
	for _, mode := range []string{"", "stream-one", "stream-up"} {
		if err := validateMode(mode); err != nil { t.Fatalf("mode %q rejected: %v", mode, err) }
	}
	if err := validateMode("packet-up"); err == nil { t.Fatal("packet-up must remain unsupported") }
}

func TestSplitSessionActivation(t *testing.T) {
	session := &splitSession{ready: make(chan struct{}), done: make(chan struct{})}
	if !session.setUpstream(io.NopCloser(strings.NewReader("uplink"))) { t.Fatal("failed to set uplink") }
	recorder := httptest.NewRecorder()
	if !session.setDownstream(context.Background(), recorder, nil, nil) { t.Fatal("failed to set downlink") }
	select {
	case <-session.ready:
		t.Fatal("session activated before downstream response headers were flushed")
	default:
	}
	session.activateDownstream()
	select {
	case <-session.ready:
	default:
		t.Fatal("session did not activate after both streams were ready")
	}
	if session.setUpstream(io.NopCloser(strings.NewReader("duplicate"))) { t.Fatal("accepted duplicate uplink") }
	if session.setDownstream(context.Background(), httptest.NewRecorder(), nil, nil) { t.Fatal("accepted duplicate downlink") }

	conn := &splitServerConn{session: session}
	buf := make([]byte, 16)
	n, err := conn.Read(buf)
	if err != nil || string(buf[:n]) != "uplink" { t.Fatalf("unexpected uplink read: %q, %v", buf[:n], err) }
	if _, err = conn.Write([]byte("downlink")); err != nil { t.Fatalf("downlink write failed: %v", err) }
	if got := recorder.Body.String(); got != "downlink" { t.Fatalf("unexpected downlink body: %q", got) }
	session.close()
	select {
	case <-session.done:
	default:
		t.Fatal("session close did not signal completion")
	}
}
