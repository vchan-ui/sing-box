package v2rayxhttp

import (
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"time"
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
	return &net.TCPAddr{}
}
func (c *serverConn) RemoteAddr() net.Addr {
	host, port, err := net.SplitHostPort(c.request.RemoteAddr)
	if err != nil { return &net.TCPAddr{} }
	addr, err := net.ResolveTCPAddr("tcp", net.JoinHostPort(host, port))
	if err != nil { return &net.TCPAddr{} }
	return addr
}
func (c *serverConn) SetDeadline(time.Time) error { return os.ErrInvalid }
func (c *serverConn) SetReadDeadline(time.Time) error { return os.ErrInvalid }
func (c *serverConn) SetWriteDeadline(time.Time) error { return os.ErrInvalid }

type splitServerConn struct { session *splitSession }

func (c *splitServerConn) Read(p []byte) (int, error) {
	c.session.mu.Lock()
	reader := c.session.upstream
	c.session.mu.Unlock()
	if c.session.packets != nil { return c.session.packets.Read(p) }
	if reader == nil { return 0, io.ErrClosedPipe }
	return reader.Read(p)
}
func (c *splitServerConn) Write(p []byte) (int, error) {
	c.session.mu.Lock()
	writer, flusher := c.session.downstream, c.session.flusher
	c.session.mu.Unlock()
	if writer == nil { return 0, io.ErrClosedPipe }
	n, err := writer.Write(p)
	if err == nil { err = flusher.Flush() }
	return n, err
}
func (c *splitServerConn) Close() error { c.session.close(); return nil }
func (c *splitServerConn) LocalAddr() net.Addr { return c.session.localAddr }
func (c *splitServerConn) RemoteAddr() net.Addr { return c.session.remoteAddr }
func (c *splitServerConn) SetDeadline(time.Time) error { return nil }
func (c *splitServerConn) SetReadDeadline(time.Time) error { return nil }
func (c *splitServerConn) SetWriteDeadline(time.Time) error { return nil }
