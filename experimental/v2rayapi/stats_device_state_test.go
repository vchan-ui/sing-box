package v2rayapi

import (
	"context"
	"reflect"
	"testing"
)

func TestSyncDeviceStateDecodesSnapshotAndLimits(t *testing.T) {
	var gotDevices map[string][]string
	var gotLimits map[string]int
	service := &StatsService{
		deviceStateUpdater: func(devices map[string][]string, limits map[string]int) {
			gotDevices = devices
			gotLimits = limits
		},
	}
	_, err := service.SyncDeviceState(context.Background(), &QueryStatsResponse{Stat: []*Stat{
		{Name: "device>>>uuid-a>>>203.0.113.1", Value: 1},
		{Name: "device>>>uuid-a>>>2001:db8::1", Value: 1},
		{Name: "device>>>uuid-b>>>", Value: 1},
		{Name: "limit>>>uuid-a", Value: 2},
		{Name: "limit>>>uuid-b", Value: 1},
	}})
	if err != nil {
		t.Fatal(err)
	}
	wantDevices := map[string][]string{"uuid-a": {"203.0.113.1", "2001:db8::1"}, "uuid-b": {}}
	wantLimits := map[string]int{"uuid-a": 2, "uuid-b": 1}
	if !reflect.DeepEqual(gotDevices, wantDevices) {
		t.Fatalf("devices = %#v, want %#v", gotDevices, wantDevices)
	}
	if !reflect.DeepEqual(gotLimits, wantLimits) {
		t.Fatalf("limits = %#v, want %#v", gotLimits, wantLimits)
	}
}
