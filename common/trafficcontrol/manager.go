package trafficcontrol

import (
	"context"
	"errors"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/common/compatible"
	"github.com/sagernet/sing/common/cleanup"
	"github.com/sagernet/sing/common/observable"
	"github.com/sagernet/sing/common/x/list"

	"github.com/gofrs/uuid/v5"
)

type ConnectionEventType int

const (
	ConnectionEventNew ConnectionEventType = iota
	ConnectionEventClosed
)

type ConnectionEvent struct {
	Type     ConnectionEventType
	ID       uuid.UUID
	Metadata *TrackerMetadata
	ClosedAt time.Time
}

const closedConnectionsLimit = 1000

var (
	_ adapter.ConnectionTracker = (*Manager)(nil)
	_ adapter.LifecycleService  = (*Manager)(nil)
)

type Manager struct {
	connections             compatible.Map[uuid.UUID, Tracker]
	closedConnectionsAccess sync.Mutex
	closedConnections       list.List[TrackerMetadata]
	closedUploadTotal       int64
	closedDownloadTotal     int64

	eventSubscriber *observable.Subscriber[ConnectionEvent]
	eventObserver   *observable.Observer[ConnectionEvent]

	deviceStateAccess sync.Mutex
	deviceIPs          map[string]map[netip.Addr]struct{}
	deviceLimits       map[string]int
	deviceSnapshotAt   time.Time
	deviceReservations map[string]map[netip.Addr]int

	speedLimitAccess sync.RWMutex
	speedLimiters    map[string]*userSpeedLimiter
}

func NewManager() *Manager {
	return &Manager{
		eventSubscriber:    observable.NewSubscriber[ConnectionEvent](256),
		deviceIPs:          make(map[string]map[netip.Addr]struct{}),
		deviceLimits:       make(map[string]int),
		deviceReservations: make(map[string]map[netip.Addr]int),
		speedLimiters:      make(map[string]*userSpeedLimiter),
	}
}

func (m *Manager) Name() string {
	return "traffic manager"
}

func (m *Manager) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage == adapter.StartStateInitialize {
		m.eventObserver = observable.NewObserver(m.eventSubscriber, 64)
		scope.Add(m.eventObserver.Close)
		cleaner := cleanup.Add(m.Clear)
		scope.Add(func() error {
			cleaner.Close()
			return nil
		})
	}
	return nil
}

func (m *Manager) SubscribeEvents() (observable.Subscription[ConnectionEvent], <-chan struct{}, error) {
	return m.eventObserver.Subscribe()
}

func (m *Manager) UnSubscribeEvents(subscription observable.Subscription[ConnectionEvent]) {
	m.eventObserver.UnSubscribe(subscription)
}

func (m *Manager) join(tracker Tracker) {
	metadata := tracker.Metadata()
	m.connections.Store(metadata.ID, tracker)
	m.eventSubscriber.Emit(ConnectionEvent{
		Type:     ConnectionEventNew,
		ID:       metadata.ID,
		Metadata: metadata,
	})
}

func (m *Manager) leave(tracker Tracker) {
	metadata := tracker.Metadata()
	closedAt := time.Now()
	m.closedConnectionsAccess.Lock()
	_, loaded := m.connections.LoadAndDelete(metadata.ID)
	if !loaded {
		m.closedConnectionsAccess.Unlock()
		return
	}
	metadata.ClosedAt = closedAt
	metadataCopy := *metadata
	if m.closedConnections.Len() >= closedConnectionsLimit {
		evicted := m.closedConnections.PopFront()
		m.closedUploadTotal += evicted.Upload.Load()
		m.closedDownloadTotal += evicted.Download.Load()
	}
	m.closedConnections.PushBack(metadataCopy)
	m.closedConnectionsAccess.Unlock()
	m.eventSubscriber.Emit(ConnectionEvent{
		Type:     ConnectionEventClosed,
		ID:       metadata.ID,
		Metadata: &metadataCopy,
		ClosedAt: closedAt,
	})
}

func (m *Manager) Total() (uplinkTotal int64, downlinkTotal int64) {
	m.closedConnectionsAccess.Lock()
	defer m.closedConnectionsAccess.Unlock()
	uplinkTotal = m.closedUploadTotal
	downlinkTotal = m.closedDownloadTotal
	for element := m.closedConnections.Front(); element != nil; element = element.Next() {
		uplinkTotal += element.Value.Upload.Load()
		downlinkTotal += element.Value.Download.Load()
	}
	m.connections.Range(func(_ uuid.UUID, tracker Tracker) bool {
		metadata := tracker.Metadata()
		uplinkTotal += metadata.Upload.Load()
		downlinkTotal += metadata.Download.Load()
		return true
	})
	return
}

// OnlineIPs returns the distinct remote IP addresses for each authenticated user
// that currently has at least one tracked connection. The returned map and slices
// are snapshots and can be safely retained by callers.
func (m *Manager) OnlineIPs() map[string][]string {
	byUser := make(map[string]map[string]struct{})
	m.connections.Range(func(_ uuid.UUID, tracker Tracker) bool {
		metadata := tracker.Metadata()
		if metadata == nil || metadata.Metadata.User == "" {
			return true
		}
		ip := metadata.Metadata.Source.Addr
		if !ip.IsValid() {
			return true
		}
		userIPs, loaded := byUser[metadata.Metadata.User]
		if !loaded {
			userIPs = make(map[string]struct{})
			byUser[metadata.Metadata.User] = userIPs
		}
		userIPs[ip.Unmap().String()] = struct{}{}
		return true
	})
	result := make(map[string][]string, len(byUser))
	for user, ipSet := range byUser {
		ips := make([]string, 0, len(ipSet))
		for ip := range ipSet {
			ips = append(ips, ip)
		}
		slices.Sort(ips)
		result[user] = ips
	}
	return result
}

func (m *Manager) ConnectionsLen() int {
	return m.connections.Len()
}

func (m *Manager) Connections() []*TrackerMetadata {
	var connections []*TrackerMetadata
	m.connections.Range(func(_ uuid.UUID, tracker Tracker) bool {
		connections = append(connections, tracker.Metadata())
		return true
	})
	return connections
}

func (m *Manager) ClosedConnections() []*TrackerMetadata {
	m.closedConnectionsAccess.Lock()
	values := m.closedConnections.Array()
	m.closedConnectionsAccess.Unlock()
	if len(values) == 0 {
		return nil
	}
	connections := make([]*TrackerMetadata, len(values))
	for i := range values {
		connections[i] = &values[i]
	}
	return connections
}

func (m *Manager) Connection(id uuid.UUID) Tracker {
	connection, loaded := m.connections.Load(id)
	if !loaded {
		return nil
	}
	return connection
}

func (m *Manager) CloseAllConnections() {
	m.connections.Range(func(_ uuid.UUID, tracker Tracker) bool {
		tracker.Close()
		return true
	})
}

func (m *Manager) Clear() {
	m.closedConnectionsAccess.Lock()
	for element := m.closedConnections.Front(); element != nil; element = element.Next() {
		m.closedUploadTotal += element.Value.Upload.Load()
		m.closedDownloadTotal += element.Value.Download.Load()
	}
	m.closedConnections.Init()
	m.closedConnectionsAccess.Unlock()

	// Drop dynamic Xboard policy state when the traffic manager is stopped.
	// Existing connection wrappers retain limiter handles, so disable those
	// handles before removing them from the registry.
	m.speedLimitAccess.Lock()
	for user, limiter := range m.speedLimiters {
		limiter.setMbps(0)
		delete(m.speedLimiters, user)
	}
	m.speedLimitAccess.Unlock()

	m.deviceStateAccess.Lock()
	m.deviceIPs = make(map[string]map[netip.Addr]struct{})
	m.deviceLimits = make(map[string]int)
	m.deviceReservations = make(map[string]map[netip.Addr]int)
	m.deviceSnapshotAt = time.Time{}
	m.deviceStateAccess.Unlock()
}

const deviceSnapshotMaxAge = 90 * time.Second

// SetDeviceState replaces the authoritative cross-node IP snapshot and per-user
// limits supplied by the Xboard adapter. Empty IP sets are retained for users
// with no active devices.
// InvalidateDeviceState marks the last panel snapshot unusable without
// discarding it. Admission fails open until a fresh WebSocket snapshot arrives.
func (m *Manager) InvalidateDeviceState() {
	m.deviceStateAccess.Lock()
	m.deviceSnapshotAt = time.Time{}
	m.deviceStateAccess.Unlock()
}

// SetDeviceLimits updates per-user device limits without refreshing the global IP snapshot.
// This keeps snapshot freshness tied to the WebSocket feed while allowing user metadata
// changes (plan limits, disablement, deletion) to take effect on the next adapter poll.
func (m *Manager) SetDeviceLimits(limits map[string]int) {
	nextLimits := make(map[string]int, len(limits))
	for user, limit := range limits {
		if user != "" {
			nextLimits[user] = limit
		}
	}
	m.deviceStateAccess.Lock()
	defer m.deviceStateAccess.Unlock()
	for user := range m.deviceIPs {
		if _, exists := nextLimits[user]; !exists {
			delete(m.deviceIPs, user)
		}
	}
	for user := range m.deviceReservations {
		if limit, exists := nextLimits[user]; !exists || limit <= 0 {
			delete(m.deviceReservations, user)
		}
	}
	m.deviceLimits = nextLimits
}

func (m *Manager) SetDeviceState(devices map[string][]string, limits map[string]int) {
	next := make(map[string]map[netip.Addr]struct{}, len(devices))
	for user, rawIPs := range devices {
		set := make(map[netip.Addr]struct{}, len(rawIPs))
		for _, rawIP := range rawIPs {
			ip, err := netip.ParseAddr(rawIP)
			if err == nil {
				set[ip.Unmap()] = struct{}{}
			}
		}
		next[user] = set
	}
	nextLimits := make(map[string]int, len(limits))
	for user, limit := range limits {
		nextLimits[user] = limit
	}
	m.deviceStateAccess.Lock()
	m.deviceIPs = next
	m.deviceLimits = nextLimits
	m.deviceSnapshotAt = time.Now()
	m.deviceStateAccess.Unlock()
}

// AdmitDevice reserves a new source IP locally after checking the latest
// cross-node snapshot. Stale snapshots fail open; strict atomic admission
// across different nodes requires a panel-side atomic reservation API.
func (m *Manager) AdmitDevice(ctx context.Context, metadata adapter.InboundContext) (func(), error) {
	user := metadata.User
	ip := metadata.Source.Addr
	if user == "" || !ip.IsValid() {
		return nil, nil
	}
	ip = ip.Unmap()

	m.deviceStateAccess.Lock()
	defer m.deviceStateAccess.Unlock()
	limit := m.deviceLimits[user]
	if limit <= 0 || m.deviceSnapshotAt.IsZero() || time.Since(m.deviceSnapshotAt) > deviceSnapshotMaxAge {
		return nil, nil
	}
	if _, exists := m.deviceIPs[user][ip]; exists {
		return nil, nil
	}
	reservations := m.deviceReservations[user]
	if reservations == nil {
		reservations = make(map[netip.Addr]int)
		m.deviceReservations[user] = reservations
	}
	if reservations[ip] == 0 {
		count := len(m.deviceIPs[user])
		for reservedIP := range reservations {
			if _, alreadyGlobal := m.deviceIPs[user][reservedIP]; !alreadyGlobal {
				count++
			}
		}
		if count >= limit {
			return nil, errors.New("Xboard device limit reached")
		}
	}
	reservations[ip]++
	var once sync.Once
	release := func() {
		once.Do(func() {
			m.deviceStateAccess.Lock()
			defer m.deviceStateAccess.Unlock()
			if current := m.deviceReservations[user]; current != nil {
				current[ip]--
				if current[ip] <= 0 {
					delete(current, ip)
				}
				if len(current) == 0 {
					delete(m.deviceReservations, user)
				}
			}
		})
	}
	return release, nil
}
