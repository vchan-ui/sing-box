package v2rayxhttp

import (
	"context"
	"io"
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
