package v2rayxhttp

import (
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

type serverConn struct {
	reader io.ReadCloser
	writer http.ResponseWriter
	flusher *http.ResponseController
	request *http.Request
	closeOnce sync.Once
}

func (c *serverConn) Read(p []byte) (int, error) { return c.reader.Read(p) }
func (c *serverConn) Write(p []byte) (int, error) {
	n, err := c.writer.Write(p)
	if err == nil { err = c.flusher.Flush() }
	return n, err
}
func (c *serverConn) Close() error {
	var err error
	c.closeOnce.Do(func() { err = c.reader.Close() })
	return err
}
func (c *serverConn) LocalAddr() net.Addr {
	if addr, ok := c.request.Context().Value(http.LocalAddrContextKey).(net.Addr); ok { return addr }
	return M.Socksaddr{}
}
func (c *serverConn) RemoteAddr() net.Addr {
	host, port, err := net.SplitHostPort(c.request.RemoteAddr)
	if err != nil { return M.Socksaddr{} }
	addr, err := M.ParseSocksaddrHostPort(host, port)
	if err != nil { return M.Socksaddr{} }
	return addr
}
func (c *serverConn) SetDeadline(time.Time) error { return os.ErrInvalid }
func (c *serverConn) SetReadDeadline(time.Time) error { return os.ErrInvalid }
func (c *serverConn) SetWriteDeadline(time.Time) error { return os.ErrInvalid }
