package v2rayxhttp

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/http2client"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

var _ adapter.V2RayClientTransport = (*Client)(nil)

type Client struct {
	client *http2client.Client
	host string
	path string
	header http2client.Header
	mode string
}

func NewClient(ctx context.Context, dialer N.Dialer, serverAddr M.Socksaddr, options option.V2RayXHTTPOptions, tlsConfig tls.Config) (*Client, error) {
	if err := validateMode(options.Mode); err != nil {
		return nil, err
	}
	if tlsConfig == nil {
		return nil, E.New("XHTTP currently requires TLS; h2c will be added separately")
	}
	if options.Mode == "" {
		options.Mode = "stream-one"
	}
	if options.Mode != "stream-one" && options.Mode != "stream-up" && options.Mode != "packet-up" {
		return nil, E.New("unsupported XHTTP mode: ", options.Mode)
	}
	if !contains(tlsConfig.NextProtos(), "h2") {
		tlsConfig.SetNextProtos(append([]string{"h2"}, tlsConfig.NextProtos()...))
	}
	requestURL := url.URL{Host: serverAddr.String()}
	path := options.Path
	if path == "" { path = "/" }
	if !strings.HasPrefix(path, "/") { path = "/" + path }
	if strings.Contains(path, "?") {
		parsed, err := url.ParseRequestURI(path)
		if err != nil { return nil, E.Cause(err, "parse XHTTP path") }
		requestURL.Path, requestURL.RawQuery = parsed.Path, parsed.RawQuery
	} else { requestURL.Path = path }
	host := options.Host
	if host == "" { host = serverAddr.String() }
	header, err := http2client.NewHeader(options.Headers.Build())
	if err != nil { return nil, err }
	tlsDialer := tls.NewDialer(dialer, tlsConfig)
	client := http2client.NewClient(http2client.Config{
		SendPingTimeout: 30 * time.Second,
		PingTimeout: 15 * time.Second,
	}, func(ctx context.Context) (net.Conn, bool, error) {
		conn, err := tlsDialer.DialContext(ctx, N.NetworkTCP, serverAddr)
		return conn, true, err
	})
	return &Client{client: client, host: host, path: requestURL.RequestURI(), header: header, mode: options.Mode}, nil
}

func (c *Client) DialContext(ctx context.Context) (net.Conn, error) {
	if c.mode == "stream-one" {
		return c.open(ctx, http.MethodPost, c.path)
	}
	var raw [18]byte
	if _, err := rand.Read(raw[:]); err != nil { return nil, err }
	sessionID := base64.RawURLEncoding.EncodeToString(raw[:])
	baseURL, err := url.ParseRequestURI(c.path)
	if err != nil { return nil, E.Cause(err, "parse XHTTP request path") }
	baseURL.Path = strings.TrimSuffix(baseURL.Path, "/") + "/" + sessionID
	path := baseURL.RequestURI()
	if c.mode == "packet-up" {
		downlink, err := c.openStream(ctx, http.MethodGet, path)
		if err != nil { return nil, err }
		packetCtx, packetCancel := context.WithCancel(context.WithoutCancel(ctx))
		return &packetClientConn{client: c.client, ctx: packetCtx, cancel: packetCancel, host: c.host, sessionPath: path, header: c.header, downlink: downlink}, nil
	}
	uplink, err := c.openStream(ctx, http.MethodPost, path)
	if err != nil { return nil, err }
	downlink, err := c.openStream(ctx, http.MethodGet, path)
	if err != nil {
		_ = uplink.Close()
		return nil, err
	}
	return &splitClientConn{uplink: uplink, downlink: downlink}, nil
}

func (c *Client) open(ctx context.Context, method, path string) (net.Conn, error) {
	stream, err := c.openStream(ctx, method, path)
	if err != nil { return nil, err }
	return stream, nil
}

func (c *Client) openRawStream(ctx context.Context, method, path string) (*http2client.StreamConn, error) {
	deadline := deadlineOrDefault(ctx)
	stream, fallback, err := c.client.Open(ctx, http2client.Request{
		Method: method,
		Authority: c.host,
		Scheme: "https",
		Path: path,
		Header: c.header,
		ResponseDeadline: deadline,
	})
	if err != nil { return nil, err }
	if fallback != nil {
		_ = fallback.Close()
		return nil, E.New("XHTTP requires negotiated HTTP/2")
	}
	return stream, nil
}

func (c *Client) openStream(ctx context.Context, method, path string) (*http2client.StreamConn, error) {
	stream, err := c.openRawStream(ctx, method, path)
	if err != nil { return nil, err }
	if err = stream.WaitResponse(ctx); err != nil {
		_ = stream.Close()
		return nil, err
	}
	return stream, nil
}

func (c *Client) CloseIdleConnections() {
	c.client.CloseIdleConnections()
}

func (c *Client) Close() error { return c.client.Close() }

func contains(values []string, value string) bool {
	for _, item := range values { if item == value { return true } }
	return false
}

func deadlineOrDefault(ctx context.Context) time.Time {
	if deadline, ok := ctx.Deadline(); ok { return deadline }
	return time.Now().Add(30 * time.Second)
}

type splitClientConn struct {
	uplink *http2client.StreamConn
	downlink *http2client.StreamConn
}

func (c *splitClientConn) Read(p []byte) (int, error) { return c.downlink.Read(p) }
func (c *splitClientConn) Write(p []byte) (int, error) { return c.uplink.Write(p) }
func (c *splitClientConn) Close() error {
	err := c.uplink.Close()
	_ = c.downlink.Close()
	return err
}
func (c *splitClientConn) CloseWrite() error { return c.uplink.CloseWrite() }
func (c *splitClientConn) LocalAddr() net.Addr { return M.Socksaddr{} }
func (c *splitClientConn) RemoteAddr() net.Addr { return M.Socksaddr{} }
func (c *splitClientConn) SetDeadline(t time.Time) error {
	_ = c.uplink.SetDeadline(t)
	return c.downlink.SetDeadline(t)
}
func (c *splitClientConn) SetReadDeadline(t time.Time) error { return c.downlink.SetReadDeadline(t) }
func (c *splitClientConn) SetWriteDeadline(t time.Time) error { return c.uplink.SetWriteDeadline(t) }

const maxClientPacketPayload = 64 << 10

type packetClientConn struct {
	client *http2client.Client
	ctx context.Context
	cancel context.CancelFunc
	host string
	sessionPath string
	header http2client.Header
	downlink *http2client.StreamConn
	writeMu sync.Mutex
	sequence uint64
	writeDeadline time.Time
	closed bool
	writeClosed bool
}

func (c *packetClientConn) Read(p []byte) (int, error) { return c.downlink.Read(p) }

func (c *packetClientConn) Write(p []byte) (int, error) {
	if len(p) == 0 { return 0, nil }
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed || c.writeClosed { return 0, net.ErrClosed }
	written := 0
	for written < len(p) {
		end := min(written+maxClientPacketPayload, len(p))
		packetURL, err := url.ParseRequestURI(c.sessionPath)
		if err != nil { return written, err }
		packetURL.Path = strings.TrimSuffix(packetURL.Path, "/") + "/" + fmt.Sprint(c.sequence)
		ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
		if !c.writeDeadline.IsZero() {
			cancel()
			ctx, cancel = context.WithDeadline(c.ctx, c.writeDeadline)
		}
		stream, fallback, err := c.client.Open(ctx, http2client.Request{
			Method: http.MethodPost,
			Authority: c.host,
			Scheme: "https",
			Path: packetURL.RequestURI(),
			Header: c.header,
			ResponseDeadline: deadlineOrDefault(ctx),
		})
		if err == nil && fallback != nil {
			_ = fallback.Close()
			err = E.New("XHTTP packet-up requires negotiated HTTP/2")
		}
		if err == nil {
			_, err = stream.Write(p[written:end])
			if err == nil { err = stream.CloseWrite() }
			if err == nil { err = stream.WaitResponse(ctx) }
			_ = stream.Close()
		}
		cancel()
		if err != nil { return written, err }
		written = end
		c.sequence++
	}
	return written, nil
}

func (c *packetClientConn) Close() error {
	// Cancel an in-flight packet upload before waiting for writeMu: Write holds
	// that lock while waiting for the HTTP/2 response.
	c.cancel()
	c.writeMu.Lock()
	c.closed = true
	c.writeMu.Unlock()
	return c.downlink.Close()
}
func (c *packetClientConn) CloseWrite() error {
	c.writeMu.Lock()
	c.writeClosed = true
	c.writeMu.Unlock()
	return nil
}
func (c *packetClientConn) LocalAddr() net.Addr { return M.Socksaddr{} }
func (c *packetClientConn) RemoteAddr() net.Addr { return M.Socksaddr{} }
func (c *packetClientConn) SetDeadline(t time.Time) error {
	_ = c.SetWriteDeadline(t)
	return c.downlink.SetDeadline(t)
}
func (c *packetClientConn) SetReadDeadline(t time.Time) error { return c.downlink.SetReadDeadline(t) }
func (c *packetClientConn) SetWriteDeadline(t time.Time) error {
	c.writeMu.Lock()
	c.writeDeadline = t
	c.writeMu.Unlock()
	return nil
}
