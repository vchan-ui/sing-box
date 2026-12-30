package v2rayapi

import (
	"context"
	"reflect"
	"testing"

	"github.com/sagernet/sing-box/option"
)

func TestSyncUserSpeedLimits(t *testing.T) {
	service := NewStatsService(option.V2RayStatsServiceOptions{Enabled: true})
	var got map[string]int64
	service.SetUserSpeedLimitUpdater(func(limits map[string]int64) {
		got = limits
	})
	_, err := service.SyncUserSpeedLimits(context.Background(), &QueryStatsResponse{Stat: []*Stat{
		{Name: "speed>>>user-a", Value: 25},
		{Name: "speed>>>user-b", Value: 0},
		{Name: "malformed", Value: 100},
		{Name: "speed>>>", Value: 50},
	}})
	if err != nil {
		t.Fatalf("SyncUserSpeedLimits() error = %v", err)
	}
	want := map[string]int64{"user-a": 25, "user-b": 0}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("speed limits = %#v, want %#v", got, want)
	}
}

func TestSyncUserSpeedLimitsRequiresUpdater(t *testing.T) {
	service := NewStatsService(option.V2RayStatsServiceOptions{Enabled: true})
	_, err := service.SyncUserSpeedLimits(context.Background(), &QueryStatsResponse{})
	if err == nil {
		t.Fatal("expected an error when the speed limit updater is not configured")
	}
}
