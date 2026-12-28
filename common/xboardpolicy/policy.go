// Package xboardpolicy implements per-user connection and bandwidth policies
// used by the Xboard sing-box integration.
package xboardpolicy

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"
)

var (
	ErrInvalidUserID   = errors.New("xboard policy: empty user id")
	ErrInvalidSourceIP = errors.New("xboard policy: invalid source IP")
	ErrDeviceLimit     = errors.New("xboard policy: device limit reached")
)

// Policy bandwidth values are bytes per second. A zero value means unlimited.
// DeviceLimit counts distinct source IPs with at least one active connection.
type Policy struct {
	UploadBytesPerSecond   int64
	DownloadBytesPerSecond int64
	DeviceLimit            int
}

func (p Policy) validate() error {
	if p.UploadBytesPerSecond < 0 || p.DownloadBytesPerSecond < 0 || p.DeviceLimit < 0 {
		return errors.New("xboard policy: limits cannot be negative")
	}
	return nil
}

type userState struct {
	policy   Policy
	activeIP map[string]int
	upload   *bucket
	download *bucket
}

// Manager stores live policies and active source IPs per authenticated user.
type Manager struct {
	mu    sync.Mutex
	users map[string]*userState
}

func NewManager() *Manager {
	return &Manager{users: make(map[string]*userState)}
}

func (m *Manager) stateLocked(userID string) *userState {
	state := m.users[userID]
	if state == nil {
		state = &userState{
			activeIP: make(map[string]int),
			upload:   newBucket(0),
			download: newBucket(0),
		}
		m.users[userID] = state
	}
	return state
}

// SetPolicy updates a user's limits without dropping their active connections.
func (m *Manager) SetPolicy(userID string, policy Policy) error {
	if userID == "" {
		return ErrInvalidUserID
	}
	if err := policy.validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.stateLocked(userID)
	state.policy = policy
	state.upload.setRate(policy.UploadBytesPerSecond)
	state.download.setRate(policy.DownloadBytesPerSecond)
	return nil
}

// Acquire reserves one connection for userID and sourceIP. Multiple sessions
// from the same IP count as one device; each session must release its Lease.
func (m *Manager) Acquire(userID, sourceIP string) (*Lease, error) {
	if userID == "" {
		return nil, ErrInvalidUserID
	}
	ip, err := normalizeIP(sourceIP)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.stateLocked(userID)
	if _, exists := state.activeIP[ip]; !exists &&
		state.policy.DeviceLimit > 0 &&
		len(state.activeIP) >= state.policy.DeviceLimit {
		return nil, ErrDeviceLimit
	}
	state.activeIP[ip]++
	return &Lease{
		manager: m,
		userID:  userID,
		ip:      ip,
		state:   state,
		done:    make(chan struct{}),
	}, nil
}

func normalizeIP(value string) (string, error) {
	host := value
	if parsed, err := netip.ParseAddr(host); err == nil {
		return parsed.Unmap().String(), nil
	}
	if parsedHost, _, err := net.SplitHostPort(value); err == nil {
		host = parsedHost
	}
	parsed, err := netip.ParseAddr(host)
	if err != nil {
		return "", fmt.Errorf("%w: %q", ErrInvalidSourceIP, value)
	}
	return parsed.Unmap().String(), nil
}

// ActiveIPs returns a stable snapshot of a user's currently active device IPs.
func (m *Manager) ActiveIPs(userID string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	state := m.users[userID]
	if state == nil {
		return nil
	}
	result := make([]string, 0, len(state.activeIP))
	for ip := range state.activeIP {
		result = append(result, ip)
	}
	for i := 0; i < len(result); i++ {
		for j := i + 1; j < len(result); j++ {
			if result[j] < result[i] {
				result[i], result[j] = result[j], result[i]
			}
		}
	}
	return result
}

// Lease represents one authenticated connection's device reservation.
type Lease struct {
	manager *Manager
	userID  string
	ip      string
	state   *userState
	done    chan struct{}
	once    sync.Once
}

func (l *Lease) Close() error {
	if l == nil {
		return nil
	}
	l.once.Do(func() {
		close(l.done)
		l.manager.mu.Lock()
		defer l.manager.mu.Unlock()
		if count := l.state.activeIP[l.ip]; count <= 1 {
			delete(l.state.activeIP, l.ip)
		} else {
			l.state.activeIP[l.ip] = count - 1
		}
	})
	return nil
}

// WrapConn applies the user's shared upload/download buckets and releases the
// device reservation when the connection is closed.
func (l *Lease) WrapConn(conn net.Conn) net.Conn {
	return &limitedConn{Conn: conn, lease: l}
}

type limitedConn struct {
	net.Conn
	lease *Lease
}

// Inbound Read is client-to-server traffic (user upload).
func (c *limitedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		if waitErr := c.lease.state.upload.wait(n, c.lease.done); waitErr != nil {
			return n, waitErr
		}
	}
	return n, err
}

// Inbound Write is server-to-client traffic (user download).
func (c *limitedConn) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		chunk := len(p)
		if chunk > 32*1024 {
			chunk = 32 * 1024
		}
		if err := c.lease.state.download.wait(chunk, c.lease.done); err != nil {
			return total, err
		}
		n, err := c.Conn.Write(p[:chunk])
		total += n
		p = p[n:]
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrShortWrite
		}
	}
	return total, nil
}

func (c *limitedConn) Close() error {
	err := c.Conn.Close()
	_ = c.lease.Close()
	return err
}

type bucket struct {
	mu     sync.Mutex
	rate   float64
	tokens float64
	last   time.Time
}

func newBucket(rate int64) *bucket {
	b := &bucket{last: time.Now()}
	b.setRate(rate)
	return b
}

func (b *bucket) setRate(rate int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rate = float64(rate)
	if rate <= 0 {
		b.tokens = 0
		return
	}
	if b.tokens > b.rate {
		b.tokens = b.rate
	}
	if b.tokens == 0 {
		b.tokens = b.rate
	}
	b.last = time.Now()
}

func (b *bucket) wait(bytes int, done <-chan struct{}) error {
	if bytes <= 0 {
		return nil
	}
	for {
		b.mu.Lock()
		if b.rate <= 0 {
			b.mu.Unlock()
			return nil
		}
		now := time.Now()
		if elapsed := now.Sub(b.last); elapsed > 0 {
			b.tokens += elapsed.Seconds() * b.rate
			if b.tokens > b.rate {
				b.tokens = b.rate
			}
			b.last = now
		}
		needed := float64(bytes)
		if b.tokens >= needed {
			b.tokens -= needed
			b.mu.Unlock()
			return nil
		}
		deficit := needed - b.tokens
		b.tokens = 0
		start := now
		if b.last.After(start) {
			start = b.last
		}
		deadline := start.Add(time.Duration(deficit / b.rate * float64(time.Second)))
		// Reserve this future capacity so concurrent connections share one
		// per-user rate limit instead of waking at the same time.
		b.last = deadline
		b.mu.Unlock()

		timer := time.NewTimer(time.Until(deadline))
		select {
		case <-timer.C:
		case <-done:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return net.ErrClosed
		}
		return nil
	}
}
