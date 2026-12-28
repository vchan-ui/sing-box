package v2rayxhttp

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/tls"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-box/transport/http2client"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	E "github.com/sagernet/sing/common/exceptions"
)

var _ adapter.V2RayClientTransport = (*Client)(nil)

type Client struct {
	client *http2client.Client
	host string
	path string
}

func NewClient(ctx context.Context, dialer N.Dialer, serverAddr M.Socksaddr, options option.V2RayXHTTPOptions, tlsConfig tls.Config) (*Client, error) {
	if tlsConfig == nil {
		return nil, E.New("XHTTP currently requires TLS; h2c will be added separately")
	}
	if !contains(tlsConfig.NextProtos(), "h2") {
		tlsConfig.SetNextProtos(append([]string{"h2"}, tlsConfig.NextProtos()...))
	}
	requestURL := url.URL{Host: serverAddr.String()}
	path := options.Path
	if path == "" {
		path = "/"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	if strings.Contains(path, "?") {
		parsed, err := url.ParseRequestURI(path)
		if err != nil {
			return nil, E.Cause(err, "parse XHTTP path")
		}
		requestURL.Path, requestURL.RawQuery = parsed.Path, parsed.RawQuery
	} else {
		requestURL.Path = path
	}
	host := options.Host
	if host == "" {
		host = serverAddr.String()
	}
	header, err := http2client.NewHeader(options.Headers.Build())
	if err != nil {
		return nil, err
	}
	tlsDialer := tls.NewDialer(dialer, tlsConfig)
	client := http2client.NewClient(http2client.Config{
		SendPingTimeout: 30 * time.Second,
		PingTimeout: 15 * time.Second,
	}, func(ctx context.Context) (net.Conn, bool, error) {
		conn, err := tlsDialer.DialContext(ctx, N.NetworkTCP, serverAddr)
		return conn, true, err
	})
	return &Client{client: client, host: host, path: requestURL.RequestURI()}, nil
}

func (c *Client) DialContext(ctx context.Context) (net.Conn, error) {
	stream, fallback, err := c.client.Open(ctx, http2client.Request{
		Method: http.MethodPost,
		Authority: c.host,
		Scheme: "https",
		Path: c.path,
		Header: mustEmptyHeader(),
		ResponseDeadline: deadlineOrDefault(ctx),
	})
	if err != nil {
		return nil, err
	}
	if fallback != nil {
		_ = fallback.Close()
		return nil, E.New("XHTTP requires negotiated HTTP/2")
	}
	return stream, nil
}

func (c *Client) Close() error { return c.client.Close() }

func contains(values []string, value string) bool {
	for _, item := range values { if item == value { return true } }
	return false
}

func mustEmptyHeader() http2client.Header {
	header, _ := http2client.NewHeader(make(http.Header))
	return header
}

func deadlineOrDefault(ctx context.Context) time.Time {
	if deadline, ok := ctx.Deadline(); ok { return deadline }
	return time.Now().Add(30 * time.Second)
}
