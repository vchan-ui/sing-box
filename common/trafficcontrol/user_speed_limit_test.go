package trafficcontrol

import (
	"context"
	"testing"
	"time"

	"github.com/sagernet/sing-tun"
	"golang.org/x/time/rate"
)

func TestSetUserSpeedLimitsUsesMbpsAndClears(t *testing.T) {
	manager := NewManager()
	manager.SetUserSpeedLimits(map[string]int64{"user-a": 8})

	limiter := manager.userSpeedLimiter("user-a")
	if limiter == nil {
		t.Fatal("expected a limiter for user-a")
	}
	upload := limiter.upload.Load()
	download := limiter.download.Load()
	if upload == nil || download == nil {
		t.Fatal("expected upload and download limiters")
	}
	if got, want := upload.Limit(), rate.Limit(1_000_000); got != want {
		t.Fatalf("upload rate = %v bytes/s, want %v", got, want)
	}
	if got, want := download.Limit(), rate.Limit(1_000_000); got != want {
		t.Fatalf("download rate = %v bytes/s, want %v", got, want)
	}

	manager.SetUserSpeedLimits(map[string]int64{"user-a": 0})
	if limiter.upload.Load() != nil || limiter.download.Load() != nil {
		t.Fatal("zero Mbps must remove both directional limits")
	}
	manager.SetUserSpeedLimits(nil)
	if manager.userSpeedLimiter("user-a") != nil {
		t.Fatal("missing user must be removed from the limiter registry")
	}
}

func TestSetUserSpeedLimitsUpdatesExistingConnections(t *testing.T) {
	manager := NewManager()
	manager.SetUserSpeedLimits(map[string]int64{"user-a": 0})
	shared := manager.userSpeedLimiter("user-a")
	if shared == nil {
		t.Fatal("unlimited users must still receive a stable limiter handle")
	}
	manager.SetUserSpeedLimits(map[string]int64{"user-a": 8})

	beforeUpdate := shared.upload.Load()
	manager.SetUserSpeedLimits(map[string]int64{"user-a": 16})
	if manager.userSpeedLimiter("user-a") != shared {
		t.Fatal("existing connections must retain the shared mutable limiter")
	}
	updatedBucket := shared.upload.Load()
	if updatedBucket == beforeUpdate {
		t.Fatal("changed Mbps must replace the token bucket")
	}
	manager.SetUserSpeedLimits(map[string]int64{"user-a": 16})
	if shared.upload.Load() != updatedBucket {
		t.Fatal("unchanged Mbps must not reset token bucket burst")
	}
	if got, want := shared.upload.Load().Limit(), rate.Limit(2_000_000); got != want {
		t.Fatalf("updated upload rate = %v bytes/s, want %v", got, want)
	}
	if got, want := shared.download.Load().Limit(), rate.Limit(2_000_000); got != want {
		t.Fatalf("updated download rate = %v bytes/s, want %v", got, want)
	}

	manager.SetUserSpeedLimits(map[string]int64{"user-b": 4})
	if shared.upload.Load() != nil || shared.download.Load() != nil {
		t.Fatal("removed user must be unlimited for already-open connections")
	}
	if manager.userSpeedLimiter("user-a") != nil {
		t.Fatal("removed user must leave the registry")
	}
	if manager.userSpeedLimiter("user-b") == nil {
		t.Fatal("new user must receive a limiter")
	}
}

func TestWaitForRateEnforcesSharedDirectionalBudget(t *testing.T) {
	limiter := newUserSpeedLimiter(1)
	upload := limiter.upload.Load()
	download := limiter.download.Load()
	if !upload.AllowN(time.Now(), upload.Burst()) {
		t.Fatal("failed to consume initial upload burst")
	}
	started := time.Now()
	waitForRate(context.Background(), &limiter.upload, 16*1024)
	if elapsed := time.Since(started); elapsed < 60*time.Millisecond {
		t.Fatalf("upload wait was too short: %v", elapsed)
	}
	if !download.AllowN(time.Now(), 16*1024) {
		t.Fatal("upload traffic must not consume the independent download budget")
	}
}

type testFlowTracker struct {
	forward int
	reverse int
	closed  bool
}

func (t *testFlowTracker) AttachFlow(tun.FlowHandle) {}
func (t *testFlowTracker) CountForward(n int) { t.forward += n }
func (t *testFlowTracker) CountReverse(n int) { t.reverse += n }
func (t *testFlowTracker) FlowEstablished() {}
func (t *testFlowTracker) CloseFlow(tun.FlowCloseReason) { t.closed = true }

func TestSpeedLimitedFlowTrackerShapesBeforeCounting(t *testing.T) {
	limiter := newUserSpeedLimiter(1)
	bucket := limiter.upload.Load()
	if !bucket.AllowN(time.Now(), bucket.Burst()) {
		t.Fatal("failed to consume initial upload burst")
	}
	base := new(testFlowTracker)
	tracker := newSpeedLimitedFlowTracker(base, limiter)
	started := time.Now()
	tracker.CountForward(16 * 1024)
	if elapsed := time.Since(started); elapsed < 60*time.Millisecond {
		t.Fatalf("TUN flow was not rate limited before forwarding: %v", elapsed)
	}
	if base.forward != 16*1024 {
		t.Fatalf("forwarded byte count = %d, want %d", base.forward, 16*1024)
	}
	tracker.CloseFlow(tun.FlowCloseFinished)
	if !base.closed {
		t.Fatal("flow close must propagate to the underlying tracker")
	}
}


func TestManagerClearDisablesAndRemovesXboardPolicies(t *testing.T) {
	manager := NewManager()
	manager.SetUserSpeedLimits(map[string]int64{"user-a": 12})
	limiter := manager.userSpeedLimiter("user-a")
	if limiter == nil || limiter.upload.Load() == nil {
		t.Fatal("expected active user speed limiter before clear")
	}

	manager.Clear()

	if manager.userSpeedLimiter("user-a") != nil {
		t.Fatal("manager clear must remove user speed policy")
	}
	if limiter.upload.Load() != nil || limiter.download.Load() != nil {
		t.Fatal("manager clear must disable limiter handles retained by existing connections")
	}
	if !manager.deviceSnapshotAt.IsZero() || len(manager.deviceIPs) != 0 || len(manager.deviceLimits) != 0 || len(manager.deviceReservations) != 0 {
		t.Fatal("manager clear must remove device policy snapshot and reservations")
	}
}
