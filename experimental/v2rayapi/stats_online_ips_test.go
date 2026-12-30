package v2rayapi

import (
	"context"
	"testing"
)

func TestQueryOnlineIPsUsesProviderSnapshot(t *testing.T) {
	service := &StatsService{}
	service.SetOnlineIPProvider(func() map[string][]string {
		return map[string][]string{
			"user-a": {"192.0.2.1", "2001:db8::1"},
			"":       {"192.0.2.2"},
			"user-b": {""},
		}
	})
	response, err := service.QueryOnlineIPs(context.Background(), &QueryStatsRequest{})
	if err != nil {
		t.Fatalf("QueryOnlineIPs() error = %v", err)
	}
	got := make(map[string]int64, len(response.Stat))
	for _, stat := range response.Stat {
		got[stat.Name] = stat.Value
	}
	want := map[string]int64{
		"online>>>user-a>>>ip>>>192.0.2.1": 1,
		"online>>>user-a>>>ip>>>2001:db8::1": 1,
	}
	if len(got) != len(want) {
		t.Fatalf("QueryOnlineIPs() returned %#v, want %#v", got, want)
	}
	for name, value := range want {
		if got[name] != value {
			t.Errorf("QueryOnlineIPs()[%q] = %d, want %d", name, got[name], value)
		}
	}
}

func TestQueryOnlineIPsRequiresProvider(t *testing.T) {
	service := &StatsService{}
	if _, err := service.QueryOnlineIPs(context.Background(), &QueryStatsRequest{}); err == nil {
		t.Fatal("expected an error when online IP provider is not configured")
	}
}

func TestStatsServiceRegistersOnlineIPMethod(t *testing.T) {
	for _, method := range StatsService_ServiceDesc.Methods {
		if method.MethodName == "QueryOnlineIPs" {
			return
		}
	}
	t.Fatal("QueryOnlineIPs is not registered in the StatsService descriptor")
}
