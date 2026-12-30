package trafficcontrol

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

func deviceMetadata(user, ip string) adapter.InboundContext {
	return adapter.InboundContext{
		User: user,
		Source: M.Socksaddr{Addr: netip.MustParseAddr(ip)},
	}
}

func TestAdmitDeviceCountsUniqueGlobalAndLocalIPs(t *testing.T) {
	manager := NewManager()
	manager.SetDeviceState(map[string][]string{"user-a": {"192.0.2.1"}}, map[string]int{"user-a": 2})

	if release, err := manager.AdmitDevice(context.Background(), deviceMetadata("user-a", "192.0.2.1")); err != nil || release != nil {
		t.Fatalf("existing global IP should be admitted without reservation: release=%v err=%v", release != nil, err)
	}
	releaseA, err := manager.AdmitDevice(context.Background(), deviceMetadata("user-a", "192.0.2.2"))
	if err != nil || releaseA == nil {
		t.Fatalf("second unique IP should be admitted: release=%v err=%v", releaseA != nil, err)
	}
	releaseSameIP, err := manager.AdmitDevice(context.Background(), deviceMetadata("user-a", "192.0.2.2"))
	if err != nil || releaseSameIP == nil {
		t.Fatalf("parallel connection from same new IP should be admitted: release=%v err=%v", releaseSameIP != nil, err)
	}
	if release, err := manager.AdmitDevice(context.Background(), deviceMetadata("user-a", "192.0.2.3")); err == nil || release != nil {
		t.Fatalf("third unique IP should be rejected at limit: release=%v err=%v", release != nil, err)
	}
	releaseA()
	releaseSameIP()
	if release, err := manager.AdmitDevice(context.Background(), deviceMetadata("user-a", "192.0.2.3")); err != nil || release == nil {
		t.Fatalf("new IP should be admitted after reservations are released: release=%v err=%v", release != nil, err)
	} else {
		release()
	}
}

func TestAdmitDeviceFailsOpenWhenSnapshotIsStale(t *testing.T) {
	manager := NewManager()
	manager.SetDeviceState(map[string][]string{"user-a": {"192.0.2.1"}}, map[string]int{"user-a": 1})
	manager.deviceStateAccess.Lock()
	manager.deviceSnapshotAt = time.Now().Add(-2 * time.Minute)
	manager.deviceStateAccess.Unlock()

	if release, err := manager.AdmitDevice(context.Background(), deviceMetadata("user-a", "192.0.2.2")); err != nil || release != nil {
		t.Fatalf("stale snapshot should fail open: release=%v err=%v", release != nil, err)
	}
}


func TestInvalidateDeviceStateFailsOpenUntilFreshSnapshot(t *testing.T) {
	manager := NewManager()
	manager.SetDeviceState(
		map[string][]string{"user-a": {"192.0.2.1"}},
		map[string]int{"user-a": 1},
	)
	manager.InvalidateDeviceState()

	if release, err := manager.AdmitDevice(context.Background(), deviceMetadata("user-a", "192.0.2.2")); err != nil || release != nil {
		t.Fatalf("invalidated snapshot must fail open: release=%v err=%v", release != nil, err)
	}

	manager.SetDeviceState(
		map[string][]string{"user-a": {"192.0.2.1"}},
		map[string]int{"user-a": 1},
	)
	if release, err := manager.AdmitDevice(context.Background(), deviceMetadata("user-a", "192.0.2.2")); err == nil || release != nil {
		t.Fatalf("fresh snapshot must restore device limit enforcement: release=%v err=%v", release != nil, err)
	}
}
