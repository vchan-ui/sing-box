package v2rayxhttp

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/badhttp"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	aTLS "github.com/sagernet/sing/common/tls"
)

var _ adapter.V2RayServerTransport = (*Server)(nil)

type Server struct {
	ctx context.Context
	logger logger.ContextLogger
	tlsConfig tls.ServerConfig
	handler adapter.V2RayServerTransportHandler
	httpServer *http.Server
	host string
	path string
	mode string
	sessionMu sync.Mutex
	sessions map[string]*splitSession
}

type splitSession struct {
	mu sync.Mutex
	upstream io.ReadCloser
	downstream http.ResponseWriter
	flusher *http.ResponseController
	remoteAddr net.Addr
	localAddr net.Addr
	getContext context.Context
	downstreamActive bool
	packets *packetReader
	ready chan struct{}
	done chan struct{}
	readyOnce sync.Once
	closeOnce sync.Once
	startOnce sync.Once
	timer *time.Timer
	expired bool
}

func (ss *splitSession) close() {
	ss.closeOnce.Do(func() {
		close(ss.done)
		ss.mu.Lock()
		upstream := ss.upstream
		packets := ss.packets
		ss.upstream = nil
		if ss.timer != nil { ss.timer.Stop(); ss.timer = nil }
		ss.mu.Unlock()

		// Closing an HTTP request body can block while the HTTP/2 stream is
		// being torn down. Never hold the session mutex across that operation:
		// request cancellation and connection cleanup may need the same lock.
		if upstream != nil {
			_ = upstream.Close()
		}
		if packets != nil {
			_ = packets.Close()
		}
	})
}

func (ss *splitSession) setUpstream(body io.ReadCloser) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	select {
	case <-ss.done:
		return false
	default:
	}
	if ss.expired { return false }
	if ss.upstream != nil { return false }
	ss.upstream = body
	ss.signalReady()
	return true
}

func (ss *splitSession) setDownstream(ctx context.Context, writer http.ResponseWriter, remote, local net.Addr) bool {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	select {
	case <-ss.done:
		return false
	default:
	}
	if ss.expired { return false }
	if ss.downstream != nil { return false }
	ss.downstream = writer
	ss.flusher = http.NewResponseController(writer)
	ss.remoteAddr = remote
	ss.localAddr = local
	ss.getContext = ctx
	return true
}

func (ss *splitSession) activateDownstream() {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	select {
	case <-ss.done:
		return
	default:
	}
	if ss.expired { return }
	ss.downstreamActive = true
	ss.signalReady()
}

func (ss *splitSession) signalReady() {
	if (ss.upstream != nil || ss.packets != nil) && ss.downstream != nil && ss.downstreamActive {
		ss.readyOnce.Do(func() { close(ss.ready) })
		if ss.timer != nil { ss.timer.Stop(); ss.timer = nil }
	}
}

func NewServer(ctx context.Context, logger logger.ContextLogger, options option.V2RayXHTTPOptions, tlsConfig tls.ServerConfig, handler adapter.V2RayServerTransportHandler) (*Server, error) {
	if err := validateMode(options.Mode); err != nil {
		return nil, err
	}
	if tlsConfig == nil {
		return nil, E.New("XHTTP currently requires TLS; h2c will be added separately")
	}
	mode := options.Mode
	if mode == "" { mode = "stream-one" }
	if mode != "stream-one" && mode != "stream-up" && mode != "packet-up" {
		return nil, E.New("unsupported XHTTP mode: ", mode)
	}
	path := options.Path
	if path == "" { path = "/" }
	if !strings.HasPrefix(path, "/") { path = "/" + path }
	parsed, err := url.ParseRequestURI(path)
	if err != nil { return nil, E.Cause(err, "parse XHTTP path") }
	path = parsed.Path
	s := &Server{
		ctx: ctx, logger: logger, tlsConfig: tlsConfig, handler: handler,
		host: options.Host, path: path, mode: mode,
		sessions: make(map[string]*splitSession),
	}
	s.httpServer = &http.Server{
		Handler: s,
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx },
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context { return log.ContextWithNewID(ctx) },
	}
	badhttp.ConfigureHTTP2(s.httpServer)
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.host != "" && !strings.EqualFold(r.Host, s.host) {
		http.NotFound(w, r)
		return
	}
	if s.mode == "stream-up" {
		s.serveSplit(w, r)
		return
	}
	if s.mode == "packet-up" {
		s.servePacketUp(w, r)
		return
	}
	s.serveStreamOne(w, r)
}

func (s *Server) serveStreamOne(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || !s.validBasePath(r.URL.Path) {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if flusher, ok := w.(http.Flusher); ok { flusher.Flush() }

	done := make(chan struct{})
	conn := &serverConn{reader: r.Body, writer: w, flusher: http.NewResponseController(w), request: r}
	source := badhttp.SourceAddress(r)
	s.handler.NewConnectionEx(r.Context(), conn, source, M.Socksaddr{}, N.OnceClose(func(error) {
		close(done)
	}))
	select {
	case <-r.Context().Done():
	case <-done:
	}
	_ = conn.Close()
}

func (s *Server) validBasePath(requestPath string) bool {
	base := strings.TrimSuffix(s.path, "/")
	if base == "" { base = "/" }
	return requestPath == base || strings.HasPrefix(requestPath, base+"/")
}

func (s *Server) sessionFor(id string) *splitSession {
	s.sessionMu.Lock()
	defer s.sessionMu.Unlock()
	if session := s.sessions[id]; session != nil { return session }
	session := &splitSession{ready: make(chan struct{}), done: make(chan struct{})}
	if s.mode == "packet-up" { session.packets = newPacketReader(64) }
	// Install the expiry timer before publishing the session in the map.
	// Otherwise another request can attach immediately after the map insert
	// and signalReady can read session.timer while this goroutine is writing it.
	session.timer = time.AfterFunc(30*time.Second, func() {
		session.mu.Lock()
		select {
		case <-session.ready:
			session.mu.Unlock()
			return
		default:
		}
		session.expired = true
		session.mu.Unlock()
		session.close()
		s.removeSession(id, session)
	})
	s.sessions[id] = session
	return session
}

func (s *Server) removeSession(id string, session *splitSession) {
	s.sessionMu.Lock()
	if s.sessions[id] == session { delete(s.sessions, id) }
	s.sessionMu.Unlock()
}


const maxPacketPayload = 1 << 20

func remoteSocksaddr(addr net.Addr) M.Socksaddr {
	if addr == nil {
		return M.Socksaddr{}
	}
	if socksaddr, ok := addr.(M.Socksaddr); ok {
		return socksaddr
	}
	return M.ParseSocksaddr(addr.String())
}

func (s *Server) parseSessionPath(requestPath string) (string, []string, bool) {
	base := strings.TrimSuffix(s.path, "/")
	var suffix string
	if base == "" {
		suffix = strings.TrimPrefix(requestPath, "/")
	} else {
		if !strings.HasPrefix(requestPath, base+"/") { return "", nil, false }
		suffix = strings.TrimPrefix(requestPath, base+"/")
	}
	parts := strings.Split(suffix, "/")
	if len(parts) == 0 || parts[0] == "" { return "", nil, false }
	for _, part := range parts {
		if part == "" { return "", nil, false }
	}
	return parts[0], parts[1:], true
}

func (s *Server) servePacketUp(w http.ResponseWriter, r *http.Request) {
	sessionID, suffix, ok := s.parseSessionPath(r.URL.Path)
	if !ok { http.NotFound(w, r); return }
	if len(sessionID) > 128 { http.NotFound(w, r); return }

	switch r.Method {
	case http.MethodPost:
		if len(suffix) != 1 {
			http.NotFound(w, r)
			return
		}
		sequence, err := strconv.ParseUint(suffix[0], 10, 64)
		if err != nil {
			http.Error(w, "invalid packet sequence", http.StatusBadRequest)
			return
		}
		payload, err := io.ReadAll(io.LimitReader(r.Body, maxPacketPayload+1))
		if err != nil {
			http.Error(w, "failed to read packet payload", http.StatusBadRequest)
			return
		}
		if len(payload) > maxPacketPayload {
			http.Error(w, "packet payload too large", http.StatusRequestEntityTooLarge)
			return
		}
		session := s.sessionFor(sessionID)
		if err = session.packets.Push(sequence, payload); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		if len(suffix) != 0 {
			http.NotFound(w, r)
			return
		}
		session := s.sessionFor(sessionID)
		if !session.setDownstream(r.Context(), w, badhttp.SourceAddress(r), localAddress(r)) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Accel-Buffering", "no")
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok { flusher.Flush() }
		session.activateDownstream()
		select {
		case <-session.ready:
			session.startOnce.Do(func() {
				conn := &splitServerConn{session: session}
				s.handler.NewConnectionEx(session.getContext, conn, remoteSocksaddr(session.remoteAddr), M.Socksaddr{}, N.OnceClose(func(error) {
					session.close()
					s.removeSession(sessionID, session)
				}))
			})
		case <-session.done:
			return
		case <-r.Context().Done():
			session.close()
			s.removeSession(sessionID, session)
			return
		}
		select {
		case <-session.done:
		case <-r.Context().Done():
			session.close()
			s.removeSession(sessionID, session)
		}
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) parseSplitSessionPath(requestPath string) (string, bool) {
	base := strings.TrimSuffix(s.path, "/")
	var suffix string
	if base == "" {
		if !strings.HasPrefix(requestPath, "/") { return "", false }
		suffix = strings.TrimPrefix(requestPath, "/")
	} else {
		prefix := base + "/"
		if !strings.HasPrefix(requestPath, prefix) { return "", false }
		suffix = strings.TrimPrefix(requestPath, prefix)
	}
	if suffix == "" || strings.Contains(suffix, "/") || len(suffix) > 128 {
		return "", false
	}
	return suffix, true
}

func (s *Server) serveSplit(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := s.parseSplitSessionPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	session := s.sessionFor(sessionID)
	switch r.Method {
	case http.MethodPost:
		if !session.setUpstream(r.Body) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok { flusher.Flush() }
	case http.MethodGet:
		if !session.setDownstream(r.Context(), w, badhttp.SourceAddress(r), localAddress(r)) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Accel-Buffering", "no")
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok { flusher.Flush() }
		session.activateDownstream()
	}

	select {
	case <-session.ready:
		session.startOnce.Do(func() {
			conn := &splitServerConn{session: session}
			s.handler.NewConnectionEx(session.getContext, conn, remoteSocksaddr(session.remoteAddr), M.Socksaddr{}, N.OnceClose(func(error) {
				session.close()
				s.removeSession(sessionID, session)
			}))
		})
	case <-session.done:
		return
	case <-r.Context().Done():
		session.close()
		s.removeSession(sessionID, session)
		return
	}

	select {
	case <-session.done:
	case <-r.Context().Done():
		session.close()
		s.removeSession(sessionID, session)
	}
}

func localAddress(r *http.Request) net.Addr {
	if addr, ok := r.Context().Value(http.LocalAddrContextKey).(net.Addr); ok && addr != nil { return addr }
	return &net.TCPAddr{}
}

func (s *Server) Network() []string { return []string{N.NetworkTCP} }

func (s *Server) Serve(listener net.Listener) error {
	protos := s.tlsConfig.NextProtos()
	if len(protos) == 0 {
		s.tlsConfig.SetNextProtos([]string{"h2"})
	} else if !slices.Contains(protos, "h2") {
		s.tlsConfig.SetNextProtos(append([]string{"h2"}, protos...))
	}
	return s.httpServer.Serve(aTLS.NewListener(listener, s.tlsConfig))
}

func (s *Server) ServePacket(net.PacketConn) error { return os.ErrInvalid }

func (s *Server) Close() error {
	s.sessionMu.Lock()
	sessions := make([]*splitSession, 0, len(s.sessions))
	for _, session := range s.sessions { sessions = append(sessions, session) }
	s.sessions = make(map[string]*splitSession)
	s.sessionMu.Unlock()
	for _, session := range sessions { session.close() }
	return common.Close(common.PtrOrNil(s.httpServer))
}
