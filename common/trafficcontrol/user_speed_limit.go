package trafficcontrol

import (
	"context"
	"io"
	"net"
	"sync/atomic"

	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"golang.org/x/time/rate"
)

const (
	maxSpeedLimitWaitChunk = 16 * 1024
	minSpeedLimitBurst     = 64 * 1024
	maxSpeedLimitBurst     = 1024 * 1024
)

// userSpeedLimiter shares one upload and one download token bucket across all
// connections belonging to a user. Xboard speed_limit is expressed in Mbps.
type userSpeedLimiter struct {
	limitMbps atomic.Int64
	upload    atomic.Pointer[rate.Limiter]
	download  atomic.Pointer[rate.Limiter]
}

func newUserSpeedLimiter(mbps int64) *userSpeedLimiter {
	limiter := new(userSpeedLimiter)
	limiter.setMbps(mbps)
	return limiter
}

func (l *userSpeedLimiter) setMbps(mbps int64) {
	if l == nil || l.limitMbps.Swap(mbps) == mbps {
		return
	}
	if mbps <= 0 {
		l.upload.Store(nil)
		l.download.Store(nil)
		return
	}
	bytesPerSecond := float64(mbps) * 1_000_000 / 8
	burst := maxSpeedLimitBurst
	burstCandidate := bytesPerSecond / 10
	if burstCandidate < float64(minSpeedLimitBurst) {
		burst = minSpeedLimitBurst
	} else if burstCandidate < float64(maxSpeedLimitBurst) {
		burst = int(burstCandidate)
	}
	upload := rate.NewLimiter(rate.Limit(bytesPerSecond), burst)
	download := rate.NewLimiter(rate.Limit(bytesPerSecond), burst)
	l.upload.Store(upload)
	l.download.Store(download)
}

func waitForRate(ctx context.Context, pointer *atomic.Pointer[rate.Limiter], size int) {
	if size <= 0 {
		return
	}
	limiter := pointer.Load()
	if limiter == nil {
		return
	}
	for remaining := size; remaining > 0; {
		chunk := remaining
		if chunk > maxSpeedLimitWaitChunk {
			chunk = maxSpeedLimitWaitChunk
		}
		if err := limiter.WaitN(ctx, chunk); err != nil {
			return
		}
		remaining -= chunk
	}
}

func (m *Manager) SetUserSpeedLimits(limits map[string]int64) {
	m.speedLimitAccess.Lock()
	defer m.speedLimitAccess.Unlock()
	for user, limiter := range m.speedLimiters {
		limit, exists := limits[user]
		if !exists {
			limiter.setMbps(0)
			delete(m.speedLimiters, user)
			continue
		}
		limiter.setMbps(limit)
	}
	for user, limit := range limits {
		if user == "" {
			continue
		}
		if _, exists := m.speedLimiters[user]; !exists {
			m.speedLimiters[user] = newUserSpeedLimiter(limit)
		}
	}
}

func (m *Manager) userSpeedLimiter(user string) *userSpeedLimiter {
	if user == "" {
		return nil
	}
	m.speedLimitAccess.RLock()
	limiter := m.speedLimiters[user]
	m.speedLimitAccess.RUnlock()
	return limiter
}

type speedLimitedConn struct {
	net.Conn
	limiter *userSpeedLimiter
	ctx     context.Context
	cancel  context.CancelFunc
}

func newSpeedLimitedConn(conn net.Conn, limiter *userSpeedLimiter) net.Conn {
	if limiter == nil {
		return conn
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &speedLimitedConn{Conn: conn, limiter: limiter, ctx: ctx, cancel: cancel}
}

func (c *speedLimitedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		waitForRate(c.ctx, &c.limiter.upload, n)
	}
	return n, err
}

func (c *speedLimitedConn) Write(p []byte) (int, error) {
	written := 0
	for written < len(p) {
		chunk := len(p) - written
		if chunk > maxSpeedLimitWaitChunk {
			chunk = maxSpeedLimitWaitChunk
		}
		waitForRate(c.ctx, &c.limiter.download, chunk)
		n, err := c.Conn.Write(p[written : written+chunk])
		written += n
		if err != nil {
			return written, err
		}
		if n == 0 {
			return written, io.ErrShortWrite
		}
	}
	return written, nil
}

func (c *speedLimitedConn) Close() error {
	c.cancel()
	return c.Conn.Close()
}

type speedLimitedPacketConn struct {
	N.PacketConn
	limiter *userSpeedLimiter
	ctx     context.Context
	cancel  context.CancelFunc
}

func newSpeedLimitedPacketConn(conn N.PacketConn, limiter *userSpeedLimiter) N.PacketConn {
	if limiter == nil {
		return conn
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &speedLimitedPacketConn{PacketConn: conn, limiter: limiter, ctx: ctx, cancel: cancel}
}

func (c *speedLimitedPacketConn) ReadPacket(buffer *buf.Buffer) (M.Socksaddr, error) {
	destination, err := c.PacketConn.ReadPacket(buffer)
	if buffer != nil && err == nil {
		waitForRate(c.ctx, &c.limiter.upload, buffer.Len())
	}
	return destination, err
}

func (c *speedLimitedPacketConn) WritePacket(buffer *buf.Buffer, destination M.Socksaddr) error {
	if buffer != nil {
		waitForRate(c.ctx, &c.limiter.download, buffer.Len())
	}
	return c.PacketConn.WritePacket(buffer, destination)
}

func (c *speedLimitedPacketConn) Close() error {
	c.cancel()
	return c.PacketConn.Close()
}

var _ N.PacketConn = (*speedLimitedPacketConn)(nil)

type speedLimitedFlowTracker struct {
	tun.FlowTracker
	limiter *userSpeedLimiter
	ctx     context.Context
	cancel  context.CancelFunc
}

func newSpeedLimitedFlowTracker(tracker tun.FlowTracker, limiter *userSpeedLimiter) tun.FlowTracker {
	if limiter == nil {
		return tracker
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &speedLimitedFlowTracker{FlowTracker: tracker, limiter: limiter, ctx: ctx, cancel: cancel}
}

func (t *speedLimitedFlowTracker) CountForward(n int) {
	waitForRate(t.ctx, &t.limiter.upload, n)
	t.FlowTracker.CountForward(n)
}

func (t *speedLimitedFlowTracker) CountReverse(n int) {
	waitForRate(t.ctx, &t.limiter.download, n)
	t.FlowTracker.CountReverse(n)
}

func (t *speedLimitedFlowTracker) CloseFlow(reason tun.FlowCloseReason) {
	t.cancel()
	t.FlowTracker.CloseFlow(reason)
}

var _ tun.FlowTracker = (*speedLimitedFlowTracker)(nil)

