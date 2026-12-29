package trafficcontrol

import (
	"net/netip"
	"testing"
	"time"

	"github.com/gofrs/uuid/v5"
	"github.com/sagernet/sing-box/adapter"
	M "github.com/sagernet/sing/common/metadata"
)

type testTracker struct {
	metadata TrackerMetadata
}

func (t *testTracker) Metadata() *TrackerMetadata {
	return &t.metadata
}

func (t *testTracker) Close() error {
	return nil
}

func newTestTracker(t *testing.T, user string, ip string) *testTracker {
	t.Helper()
	id, err := uuid.NewV4()
	if err != nil {
		t.Fatal(err)
	}
	return &testTracker{
		metadata: TrackerMetadata{
			ID:        id,
			Metadata:  adapter.InboundContext{User: user, Source: M.Socksaddr{Addr: parseTestAddr(ip)}},
			CreatedAt: time.Now(),
		},
	}
}

func TestOnlineIPsGroupsAndDeduplicatesByUser(t *testing.T) {
	manager := NewManager()
	manager.join(newTestTracker(t, "alice", "192.0.2.10"))
	manager.join(newTestTracker(t, "alice", "192.0.2.10"))
	manager.join(newTestTracker(t, "alice", "192.0.2.11"))
	manager.join(newTestTracker(t, "bob", "2001:db8::1"))
	manager.join(newTestTracker(t, "", "198.51.100.1"))
	manager.join(newTestTracker(t, "unknown-ip", ""))

	got := manager.OnlineIPs()
	if len(got) != 2 {
		t.Fatalf("expected 2 users, got %#v", got)
	}
	if want := []string{"192.0.2.10", "192.0.2.11"}; !equalStrings(got["alice"], want) {
		t.Fatalf("alice IPs = %#v, want %#v", got["alice"], want)
	}
	if want := []string{"2001:db8::1"}; !equalStrings(got["bob"], want) {
		t.Fatalf("bob IPs = %#v, want %#v", got["bob"], want)
	}
}

func TestOnlineIPsReturnsIndependentSnapshot(t *testing.T) {
	manager := NewManager()
	manager.join(newTestTracker(t, "alice", "192.0.2.10"))

	first := manager.OnlineIPs()
	first["alice"][0] = "203.0.113.1"
	first["mallory"] = []string{"203.0.113.2"}

	second := manager.OnlineIPs()
	if want := []string{"192.0.2.10"}; !equalStrings(second["alice"], want) {
		t.Fatalf("snapshot mutation affected manager: got %#v, want %#v", second["alice"], want)
	}
	if _, exists := second["mallory"]; exists {
		t.Fatal("snapshot map mutation affected manager")
	}
}

func parseTestAddr(value string) netip.Addr {\n\taddr, _ := netip.ParseAddr(value)\n\treturn addr\n}\n\nfunc equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}
