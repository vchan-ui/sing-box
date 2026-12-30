package v2rayapi

import (
	"context"
	"net"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-tun"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	"google.golang.org/grpc"
	N "github.com/sagernet/sing/common/network"
)

func init() {
	StatsService_ServiceDesc.ServiceName = "v2ray.core.app.stats.command.StatsService"
	StatsService_ServiceDesc.Methods = append(StatsService_ServiceDesc.Methods, grpc.MethodDesc{
		MethodName: "QueryOnlineIPs",
		Handler:    _StatsService_QueryOnlineIPs_Handler,
	}, grpc.MethodDesc{
		MethodName: "SyncDeviceState",
		Handler:    _StatsService_SyncDeviceState_Handler,
	}, grpc.MethodDesc{
		MethodName: "SyncDeviceLimits",
		Handler:    _StatsService_SyncDeviceLimits_Handler,
	}, grpc.MethodDesc{
		MethodName: "SyncUserSpeedLimits",
		Handler:    _StatsService_SyncUserSpeedLimits_Handler,
	}, grpc.MethodDesc{
		MethodName: "InvalidateDeviceState",
		Handler:    _StatsService_InvalidateDeviceState_Handler,
	})
}

var (
	_ adapter.ConnectionTracker = (*StatsService)(nil)
	_ StatsServiceServer        = (*StatsService)(nil)
)

type StatsService struct {
	createdAt time.Time
	inbounds  map[string]bool
	outbounds map[string]bool
	users     map[string]bool
	access    sync.Mutex
	counters  map[string]*atomic.Int64
	onlineIPProvider func() map[string][]string
	deviceStateUpdater func(map[string][]string, map[string]int)
	deviceLimitsUpdater func(map[string]int)
	deviceStateInvalidator func()
	userSpeedLimitUpdater func(map[string]int64)
}

func NewStatsService(options option.V2RayStatsServiceOptions) *StatsService {
	if !options.Enabled {
		return nil
	}
	inbounds := make(map[string]bool)
	outbounds := make(map[string]bool)
	users := make(map[string]bool)
	for _, inbound := range options.Inbounds {
		inbounds[inbound] = true
	}
	for _, outbound := range options.Outbounds {
		outbounds[outbound] = true
	}
	for _, user := range options.Users {
		users[user] = true
	}
	return &StatsService{
		createdAt: time.Now(),
		inbounds:  inbounds,
		outbounds: outbounds,
		users:     users,
		counters:  make(map[string]*atomic.Int64),
	}
}

func (s *StatsService) RoutedConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, matchedRule adapter.Rule, matchOutbound adapter.Outbound) net.Conn {
	inbound := metadata.Inbound
	user := metadata.User
	outbound := matchOutbound.Tag()
	var readCounter []*atomic.Int64
	var writeCounter []*atomic.Int64
	countInbound := inbound != "" && s.inbounds[inbound]
	countOutbound := outbound != "" && s.outbounds[outbound]
	countUser := user != "" && s.users[user]
	if !countInbound && !countOutbound && !countUser {
		return conn
	}
	s.access.Lock()
	if countInbound {
		readCounter = append(readCounter, s.loadOrCreateCounter("inbound>>>"+inbound+">>>traffic>>>uplink"))
		writeCounter = append(writeCounter, s.loadOrCreateCounter("inbound>>>"+inbound+">>>traffic>>>downlink"))
	}
	if countOutbound {
		readCounter = append(readCounter, s.loadOrCreateCounter("outbound>>>"+outbound+">>>traffic>>>uplink"))
		writeCounter = append(writeCounter, s.loadOrCreateCounter("outbound>>>"+outbound+">>>traffic>>>downlink"))
	}
	if countUser {
		readCounter = append(readCounter, s.loadOrCreateCounter("user>>>"+user+">>>traffic>>>uplink"))
		writeCounter = append(writeCounter, s.loadOrCreateCounter("user>>>"+user+">>>traffic>>>downlink"))
	}
	s.access.Unlock()
	return bufio.NewInt64CounterConn(conn, readCounter, writeCounter)
}

func (s *StatsService) RoutedPacketConnection(ctx context.Context, conn N.PacketConn, metadata adapter.InboundContext, matchedRule adapter.Rule, matchOutbound adapter.Outbound) N.PacketConn {
	inbound := metadata.Inbound
	user := metadata.User
	outbound := matchOutbound.Tag()
	var readCounter []*atomic.Int64
	var writeCounter []*atomic.Int64
	countInbound := inbound != "" && s.inbounds[inbound]
	countOutbound := outbound != "" && s.outbounds[outbound]
	countUser := user != "" && s.users[user]
	if !countInbound && !countOutbound && !countUser {
		return conn
	}
	s.access.Lock()
	if countInbound {
		readCounter = append(readCounter, s.loadOrCreateCounter("inbound>>>"+inbound+">>>traffic>>>uplink"))
		writeCounter = append(writeCounter, s.loadOrCreateCounter("inbound>>>"+inbound+">>>traffic>>>downlink"))
	}
	if countOutbound {
		readCounter = append(readCounter, s.loadOrCreateCounter("outbound>>>"+outbound+">>>traffic>>>uplink"))
		writeCounter = append(writeCounter, s.loadOrCreateCounter("outbound>>>"+outbound+">>>traffic>>>downlink"))
	}
	if countUser {
		readCounter = append(readCounter, s.loadOrCreateCounter("user>>>"+user+">>>traffic>>>uplink"))
		writeCounter = append(writeCounter, s.loadOrCreateCounter("user>>>"+user+">>>traffic>>>downlink"))
	}
	s.access.Unlock()
	return bufio.NewInt64CounterPacketConn(conn, readCounter, nil, writeCounter, nil)
}

func (s *StatsService) RoutedFlow(ctx context.Context, metadata adapter.InboundContext, matchedRule adapter.Rule, matchOutbound adapter.Outbound) tun.FlowTracker {
	inbound := metadata.Inbound
	user := metadata.User
	outbound := matchOutbound.Tag()
	var uplinkCounter []*atomic.Int64
	var downlinkCounter []*atomic.Int64
	countInbound := inbound != "" && s.inbounds[inbound]
	countOutbound := outbound != "" && s.outbounds[outbound]
	countUser := user != "" && s.users[user]
	if !countInbound && !countOutbound && !countUser {
		return nil
	}
	s.access.Lock()
	if countInbound {
		uplinkCounter = append(uplinkCounter, s.loadOrCreateCounter("inbound>>>"+inbound+">>>traffic>>>uplink"))
		downlinkCounter = append(downlinkCounter, s.loadOrCreateCounter("inbound>>>"+inbound+">>>traffic>>>downlink"))
	}
	if countOutbound {
		uplinkCounter = append(uplinkCounter, s.loadOrCreateCounter("outbound>>>"+outbound+">>>traffic>>>uplink"))
		downlinkCounter = append(downlinkCounter, s.loadOrCreateCounter("outbound>>>"+outbound+">>>traffic>>>downlink"))
	}
	if countUser {
		uplinkCounter = append(uplinkCounter, s.loadOrCreateCounter("user>>>"+user+">>>traffic>>>uplink"))
		downlinkCounter = append(downlinkCounter, s.loadOrCreateCounter("user>>>"+user+">>>traffic>>>downlink"))
	}
	s.access.Unlock()
	return &statsFlowTracker{uplinkCounter: uplinkCounter, downlinkCounter: downlinkCounter}
}

var _ tun.FlowTracker = (*statsFlowTracker)(nil)

type statsFlowTracker struct {
	uplinkCounter   []*atomic.Int64
	downlinkCounter []*atomic.Int64
}

func (t *statsFlowTracker) AttachFlow(handle tun.FlowHandle) {
}

func (t *statsFlowTracker) CountForward(n int) {
	for _, counter := range t.uplinkCounter {
		counter.Add(int64(n))
	}
}

func (t *statsFlowTracker) CountReverse(n int) {
	for _, counter := range t.downlinkCounter {
		counter.Add(int64(n))
	}
}

func (t *statsFlowTracker) FlowEstablished() {
}

func (t *statsFlowTracker) CloseFlow(reason tun.FlowCloseReason) {
}

func (s *StatsService) GetStats(ctx context.Context, request *GetStatsRequest) (*GetStatsResponse, error) {
	s.access.Lock()
	counter, loaded := s.counters[request.Name]
	s.access.Unlock()
	if !loaded {
		return nil, E.New(request.Name, " not found.")
	}
	var value int64
	if request.Reset_ {
		value = counter.Swap(0)
	} else {
		value = counter.Load()
	}
	return &GetStatsResponse{Stat: &Stat{Name: request.Name, Value: value}}, nil
}

func (s *StatsService) QueryStats(ctx context.Context, request *QueryStatsRequest) (*QueryStatsResponse, error) {
	var response QueryStatsResponse
	s.access.Lock()
	defer s.access.Unlock()
	if len(request.Patterns) == 0 {
		for name, counter := range s.counters {
			var value int64
			if request.Reset_ {
				value = counter.Swap(0)
			} else {
				value = counter.Load()
			}
			response.Stat = append(response.Stat, &Stat{Name: name, Value: value})
		}
	} else if request.Regexp {
		matchers := make([]*regexp.Regexp, 0, len(request.Patterns))
		for _, pattern := range request.Patterns {
			matcher, err := regexp.Compile(pattern)
			if err != nil {
				return nil, err
			}
			matchers = append(matchers, matcher)
		}
		for name, counter := range s.counters {
			for _, matcher := range matchers {
				if matcher.MatchString(name) {
					var value int64
					if request.Reset_ {
						value = counter.Swap(0)
					} else {
						value = counter.Load()
					}
					response.Stat = append(response.Stat, &Stat{Name: name, Value: value})
				}
			}
		}
	} else {
		for name, counter := range s.counters {
			for _, matcher := range request.Patterns {
				if strings.Contains(name, matcher) {
					var value int64
					if request.Reset_ {
						value = counter.Swap(0)
					} else {
						value = counter.Load()
					}
					response.Stat = append(response.Stat, &Stat{Name: name, Value: value})
				}
			}
		}
	}
	return &response, nil
}

func (s *StatsService) GetSysStats(ctx context.Context, request *SysStatsRequest) (*SysStatsResponse, error) {
	var rtm runtime.MemStats
	runtime.ReadMemStats(&rtm)
	response := &SysStatsResponse{
		Uptime:       uint32(time.Since(s.createdAt).Seconds()),
		NumGoroutine: uint32(runtime.NumGoroutine()),
		Alloc:        rtm.Alloc,
		TotalAlloc:   rtm.TotalAlloc,
		Sys:          rtm.Sys,
		Mallocs:      rtm.Mallocs,
		Frees:        rtm.Frees,
		LiveObjects:  rtm.Mallocs - rtm.Frees,
		NumGC:        rtm.NumGC,
		PauseTotalNs: rtm.PauseTotalNs,
	}

	return response, nil
}


// SetOnlineIPProvider installs the live connection snapshot source.
func (s *StatsService) SetOnlineIPProvider(provider func() map[string][]string) {
	s.access.Lock()
	s.onlineIPProvider = provider
	s.access.Unlock()
}

// QueryOnlineIPs returns active users and remote IPs. Stat names use
// online>>>{user}>>>ip>>>{address}, reusing the existing V2Ray Stats protobuf.
func (s *StatsService) QueryOnlineIPs(ctx context.Context, request *QueryStatsRequest) (*QueryStatsResponse, error) {
	s.access.Lock()
	provider := s.onlineIPProvider
	s.access.Unlock()
	if provider == nil {
		return nil, E.New("online IP provider is not configured")
	}
	snapshot := provider()
	response := new(QueryStatsResponse)
	for user, ips := range snapshot {
		for _, address := range ips {
			if user == "" || address == "" {
				continue
			}
			response.Stat = append(response.Stat, &Stat{Name: "online>>>" + user + ">>>ip>>>" + address, Value: 1})
		}
	}
	return response, nil
}

func _StatsService_QueryOnlineIPs_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(QueryStatsRequest)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(*StatsService).QueryOnlineIPs(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/v2ray.core.app.stats.command.StatsService/QueryOnlineIPs"}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(*StatsService).QueryOnlineIPs(ctx, req.(*QueryStatsRequest))
	}
	return interceptor(ctx, in, info, handler)
}

// SetDeviceStateUpdater installs the callback that applies Xboard's global
// device snapshot and per-user device limits to the traffic manager.
func (s *StatsService) SetDeviceStateUpdater(updater func(map[string][]string, map[string]int)) {
	s.access.Lock()
	s.deviceStateUpdater = updater
	s.access.Unlock()
}

// SyncDeviceState replaces the Core's device snapshot. Names are encoded as
// device>>>{uuid}>>>{ip} and limit>>>{uuid}; an empty device IP is permitted
// to retain a user whose current global device set is empty.
func (s *StatsService) SyncDeviceState(ctx context.Context, request *QueryStatsResponse) (*QueryStatsResponse, error) {
	devices := make(map[string][]string)
	limits := make(map[string]int)
	for _, stat := range request.Stat {
		if stat == nil {
			continue
		}
		switch {
		case strings.HasPrefix(stat.Name, "device>>>"):
			parts := strings.SplitN(stat.Name, ">>>", 3)
			if len(parts) != 3 || parts[1] == "" {
				continue
			}
			if _, exists := devices[parts[1]]; !exists {
				devices[parts[1]] = []string{}
			}
			if parts[2] != "" {
				devices[parts[1]] = append(devices[parts[1]], parts[2])
			}
		case strings.HasPrefix(stat.Name, "limit>>>"):
			user := strings.TrimPrefix(stat.Name, "limit>>>")
			if user == "" {
				continue
			}
			limits[user] = int(stat.Value)
		}
	}
	s.access.Lock()
	updater := s.deviceStateUpdater
	s.access.Unlock()
	if updater == nil {
		return nil, E.New("device state updater is not configured")
	}
	updater(devices, limits)
	return &QueryStatsResponse{}, nil
}

func _StatsService_SyncDeviceState_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(QueryStatsResponse)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(*StatsService).SyncDeviceState(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/v2ray.core.app.stats.command.StatsService/SyncDeviceState"}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(*StatsService).SyncDeviceState(ctx, req.(*QueryStatsResponse))
	}
	return interceptor(ctx, in, info, handler)
}

 
// SetDeviceLimitsUpdater installs the callback for metadata-only device limit updates.
func (s *StatsService) SetDeviceLimitsUpdater(updater func(map[string]int)) {
	s.access.Lock()
	s.deviceLimitsUpdater = updater
	s.access.Unlock()
}

// SyncDeviceLimits updates only per-user limits. It deliberately does not refresh
// the global snapshot timestamp, which remains controlled by SyncDeviceState.
func (s *StatsService) SyncDeviceLimits(ctx context.Context, request *QueryStatsResponse) (*QueryStatsResponse, error) {
	limits := make(map[string]int)
	for _, stat := range request.Stat {
		if stat == nil || !strings.HasPrefix(stat.Name, "limit>>>") {
			continue
		}
		user := strings.TrimPrefix(stat.Name, "limit>>>")
		if user == "" || stat.Value < 0 {
			continue
		}
		limits[user] = int(stat.Value)
	}
	s.access.Lock()
	updater := s.deviceLimitsUpdater
	s.access.Unlock()
	if updater == nil {
		return nil, E.New("device limits updater is not configured")
	}
	updater(limits)
	return &QueryStatsResponse{}, nil
}

func _StatsService_SyncDeviceLimits_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(QueryStatsResponse)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(*StatsService).SyncDeviceLimits(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/v2ray.core.app.stats.command.StatsService/SyncDeviceLimits"}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(*StatsService).SyncDeviceLimits(ctx, req.(*QueryStatsResponse))
	}
	return interceptor(ctx, in, info, handler)
}

// SetDeviceStateInvalidator installs the callback used when the adapter loses
// its authoritative WebSocket snapshot. Admission then fails open until resync.
func (s *StatsService) SetDeviceStateInvalidator(invalidator func()) {
	s.access.Lock()
	s.deviceStateInvalidator = invalidator
	s.access.Unlock()
}

// InvalidateDeviceState marks the current global device snapshot stale.
func (s *StatsService) InvalidateDeviceState(ctx context.Context, request *QueryStatsResponse) (*QueryStatsResponse, error) {
	s.access.Lock()
	invalidator := s.deviceStateInvalidator
	s.access.Unlock()
	if invalidator == nil {
		return nil, E.New("device state invalidator is not configured")
	}
	invalidator()
	return &QueryStatsResponse{}, nil
}

func _StatsService_InvalidateDeviceState_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(QueryStatsResponse)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(*StatsService).InvalidateDeviceState(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/v2ray.core.app.stats.command.StatsService/InvalidateDeviceState"}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(*StatsService).InvalidateDeviceState(ctx, req.(*QueryStatsResponse))
	}
	return interceptor(ctx, in, info, handler)
}

// SetUserSpeedLimitUpdater installs the callback for Xboard per-user Mbps limits.
func (s *StatsService) SetUserSpeedLimitUpdater(updater func(map[string]int64)) {
	s.access.Lock()
	s.userSpeedLimitUpdater = updater
	s.access.Unlock()
}

// SyncUserSpeedLimits replaces the current per-user upload/download limits.
// Stat names are encoded as speed>>>{uuid}; values are Mbps and zero is unlimited.
func (s *StatsService) SyncUserSpeedLimits(ctx context.Context, request *QueryStatsResponse) (*QueryStatsResponse, error) {
	limits := make(map[string]int64)
	for _, stat := range request.Stat {
		if stat == nil || !strings.HasPrefix(stat.Name, "speed>>>") {
			continue
		}
		user := strings.TrimPrefix(stat.Name, "speed>>>")
		if user == "" {
			continue
		}
		limits[user] = stat.Value
	}
	s.access.Lock()
	updater := s.userSpeedLimitUpdater
	s.access.Unlock()
	if updater == nil {
		return nil, E.New("user speed limit updater is not configured")
	}
	updater(limits)
	return &QueryStatsResponse{}, nil
}

func _StatsService_SyncUserSpeedLimits_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(QueryStatsResponse)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(*StatsService).SyncUserSpeedLimits(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: "/v2ray.core.app.stats.command.StatsService/SyncUserSpeedLimits"}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(*StatsService).SyncUserSpeedLimits(ctx, req.(*QueryStatsResponse))
	}
	return interceptor(ctx, in, info, handler)
}

func (s *StatsService) mustEmbedUnimplementedStatsServiceServer() {
}

//nolint:staticcheck
func (s *StatsService) loadOrCreateCounter(name string) *atomic.Int64 {
	counter, loaded := s.counters[name]
	if loaded {
		return counter
	}
	counter = &atomic.Int64{}
	s.counters[name] = counter
	return counter
}
