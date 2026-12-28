package v2rayxhttp

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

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


type blockingReadCloser struct {
	entered chan struct{}
	release chan struct{}
}

func (r *blockingReadCloser) Read([]byte) (int, error) { return 0, io.EOF }
func (r *blockingReadCloser) Close() error {
	close(r.entered)
	<-r.release
	return nil
}

func TestSplitSessionRejectsAttachmentsAfterClose(t *testing.T) {
	session := &splitSession{ready: make(chan struct{}), done: make(chan struct{})}
	session.close()

	if session.setUpstream(io.NopCloser(strings.NewReader("late"))) {
		t.Fatal("closed session accepted an upstream")
	}
	if session.setDownstream(context.Background(), httptest.NewRecorder(), nil, nil) {
		t.Fatal("closed session accepted a downstream")
	}
	session.activateDownstream()

	select {
	case <-session.ready:
		t.Fatal("closed session was marked ready")
	default:
	}
}

func TestSplitSessionCloseDoesNotHoldMutexWhileClosingUpstream(t *testing.T) {
	session := &splitSession{ready: make(chan struct{}), done: make(chan struct{})}
	upstream := &blockingReadCloser{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	if !session.setUpstream(upstream) {
		t.Fatal("failed to attach upstream")
	}

	closed := make(chan struct{})
	go func() {
		session.close()
		close(closed)
	}()

	select {
	case <-upstream.entered:
	case <-time.After(time.Second):
		t.Fatal("upstream Close was not called")
	}

	lockAcquired := make(chan struct{})
	go func() {
		session.mu.Lock()
		session.mu.Unlock()
		close(lockAcquired)
	}()
	select {
	case <-lockAcquired:
	case <-time.After(time.Second):
		close(upstream.release)
		t.Fatal("session mutex remained locked while upstream was closing")
	}

	close(upstream.release)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("session close did not finish")
	}
}

func TestSplitSessionPathRequiresExactBaseAndSingleSegment(t *testing.T) {
	server := &Server{path: "/xhttp"}
	tests := []struct {
		path string
		want string
		ok bool
	}{
		{path: "/xhttp/session-1", want: "session-1", ok: true},
		{path: "/xhttp", ok: false},
		{path: "/xhttp/", ok: false},
		{path: "/xhttp-other/session-1", ok: false},
		{path: "/xhttp/session-1/extra", ok: false},
		{path: "/other/session-1", ok: false},
	}
	for _, test := range tests {
		got, ok := server.parseSplitSessionPath(test.path)
		if ok != test.ok || got != test.want {
			t.Errorf("parseSplitSessionPath(%q) = (%q, %v), want (%q, %v)", test.path, got, ok, test.want, test.ok)
		}
	}
}

func TestSplitSessionPathAtRoot(t *testing.T) {
	server := &Server{path: "/"}
	if got, ok := server.parseSplitSessionPath("/id"); !ok || got != "id" {
		t.Fatalf("root path parse = (%q, %v), want (id, true)", got, ok)
	}
	for _, path := range []string{"", "/", "//id", "/id/extra"} {
		if got, ok := server.parseSplitSessionPath(path); ok {
			t.Errorf("accepted invalid root session path %q as %q", path, got)
		}
	}
}

func TestExpiredSplitSessionRejectsAttachments(t *testing.T) {
	session := &splitSession{ready: make(chan struct{}), done: make(chan struct{}), expired: true}
	if session.setUpstream(io.NopCloser(strings.NewReader("late"))) {
		t.Fatal("expired session accepted an upstream")
	}
	if session.setDownstream(context.Background(), httptest.NewRecorder(), nil, nil) {
		t.Fatal("expired session accepted a downstream")
	}
	session.activateDownstream()
	select {
	case <-session.ready:
		t.Fatal("expired session became ready")
	default:
	}
	session.close()
}

func TestPacketUpRejectsMalformedRoutesWithoutCreatingSessions(t *testing.T) {
	server := &Server{path: "/xhttp", mode: "packet-up", sessions: make(map[string]*splitSession)}
	tests := []struct {
		method string
		path string
	}{
		{method: "POST", path: "/xhttp/session/not-a-number"},
		{method: "GET", path: "/xhttp/session/extra"},
		{method: "POST", path: "/wrong/session/0"},
	}
	for _, test := range tests {
		request := httptest.NewRequest(test.method, test.path, strings.NewReader("payload"))
		recorder := httptest.NewRecorder()
		server.servePacketUp(recorder, request)
		if len(server.sessions) != 0 {
			t.Errorf("malformed request %s %s created a session", test.method, test.path)
			server.sessions = make(map[string]*splitSession)
		}
	}
}

func TestServerCloseCleansActiveSessions(t *testing.T) {
	session := &splitSession{ready: make(chan struct{}), done: make(chan struct{}), packets: newPacketReader(4)}
	server := &Server{
		httpServer: &http.Server{},
		sessions: map[string]*splitSession{"active": session},
	}
	if err := server.Close(); err != nil {
		t.Fatalf("server close failed: %v", err)
	}
	select {
	case <-session.done:
	default:
		t.Fatal("server close did not close active session")
	}
	if len(server.sessions) != 0 {
		t.Fatalf("server retained %d sessions after close", len(server.sessions))
	}
}
