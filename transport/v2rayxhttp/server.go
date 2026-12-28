package v2rayxhttp

import (
	"context"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/badhttp"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	aTLS "github.com/sagernet/sing/common/tls"
	E "github.com/sagernet/sing/common/exceptions"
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
}

func NewServer(ctx context.Context, logger logger.ContextLogger, options option.V2RayXHTTPOptions, tlsConfig tls.ServerConfig, handler adapter.V2RayServerTransportHandler) (*Server, error) {
	if tlsConfig == nil {
		return nil, E.New("XHTTP currently requires TLS; h2c will be added separately")
	}
	path := options.Path
	if path == "" { path = "/" }
	if !strings.HasPrefix(path, "/") { path = "/" + path }
	s := &Server{ctx: ctx, logger: logger, tlsConfig: tlsConfig, handler: handler, host: options.Host, path: path}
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
	if r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	if s.host != "" && r.Host != s.host {
		http.NotFound(w, r)
		return
	}
	if r.URL.Path != s.path && !strings.HasPrefix(r.URL.Path, strings.TrimSuffix(s.path, "/")+"/") {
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
func (s *Server) Close() error { return common.Close(common.PtrOrNil(s.httpServer)) }
