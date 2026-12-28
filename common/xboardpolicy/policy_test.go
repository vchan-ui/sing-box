package xboardpolicy

import (
	"errors"
	"testing"
)

func TestDeviceLimitCountsDistinctIPs(t *testing.T) {
	manager := NewManager()
	if err := manager.SetPolicy("user-1", Policy{DeviceLimit: 2}); err != nil {
		t.Fatal(err)
	}
	first, err := manager.Acquire("user-1", "192.0.2.10")
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	sameIP, err := manager.Acquire("user-1", "192.0.2.10:443")
	if err != nil {
		t.Fatalf("second session from same IP should be allowed: %v", err)
	}
	defer sameIP.Close()
	secondIP, err := manager.Acquire("user-1", "2001:db8::10")
	if err != nil {
		t.Fatal(err)
	}
	defer secondIP.Close()
	if _, err := manager.Acquire("user-1", "192.0.2.11"); !errors.Is(err, ErrDeviceLimit) {
		t.Fatalf("expected ErrDeviceLimit, got %v", err)
	}
	if got := len(manager.ActiveIPs("user-1")); got != 2 {
		t.Fatalf("expected 2 active IPs, got %d", got)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Acquire("user-1", "192.0.2.11"); !errors.Is(err, ErrDeviceLimit) {
		t.Fatalf("same IP still has a live session; expected limit, got %v", err)
	}
	if err := sameIP.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Acquire("user-1", "192.0.2.11"); err != nil {
		t.Fatalf("device slot should be released after last session closes: %v", err)
	}
}

func TestPolicyValidation(t *testing.T) {
	manager := NewManager()
	if err := manager.SetPolicy("user-1", Policy{UploadBytesPerSecond: -1}); err == nil {
		t.Fatal("expected negative bandwidth limit to be rejected")
	}
	if _, err := manager.Acquire("", "192.0.2.1"); !errors.Is(err, ErrInvalidUserID) {
		t.Fatalf("expected ErrInvalidUserID, got %v", err)
	}
	if _, err := manager.Acquire("user-1", "not-an-ip"); !errors.Is(err, ErrInvalidSourceIP) {
		t.Fatalf("expected ErrInvalidSourceIP, got %v", err)
	}
}
