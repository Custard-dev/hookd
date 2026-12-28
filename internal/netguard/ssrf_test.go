package netguard

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"
)

func TestIsBlockedIP(t *testing.T) {
	tests := []struct {
		ip      string
		blocked bool
	}{
		{"127.0.0.1", true},
		{"10.0.0.1", true},
		{"172.16.0.1", true},
		{"192.168.1.10", true},
		{"169.254.169.254", true},
		{"0.0.0.0", true},
		{"224.0.0.1", true},
		{"::1", true},
		{"fc00::1", true},
		{"fe80::1", true},
		{"::ffff:127.0.0.1", true},
		{"::ffff:169.254.169.254", true},
		{"93.184.216.34", false},
		{"2606:2800:220:1:248:1893:25c8:1946", false},
	}
	for _, tc := range tests {
		addr := netip.MustParseAddr(tc.ip)
		if got := IsBlockedIP(addr); got != tc.blocked {
			t.Errorf("IsBlockedIP(%s) = %v, want %v", tc.ip, got, tc.blocked)
		}
	}
	if !IsBlockedIP(netip.Addr{}) {
		t.Error("invalid Addr should be blocked")
	}
}

func TestCheckURLBlocksLiterals(t *testing.T) {
	ctx := context.Background()
	for _, raw := range []string{
		"http://127.0.0.1:8080/hook",
		"http://169.254.169.254/latest/meta-data/",
		"http://[::1]:8080/hook",
		"http://[::ffff:127.0.0.1]/hook",
		"https://10.0.0.5/hook",
	} {
		err := CheckURL(ctx, raw, nil)
		if !errors.Is(err, ErrBlockedTarget) {
			t.Errorf("CheckURL(%s) err = %v, want ErrBlockedTarget", raw, err)
		}
	}
	if err := CheckURL(ctx, "https://93.184.216.34/hook", nil); err != nil {
		t.Errorf("CheckURL(public IP) unexpected err = %v", err)
	}
}

func TestSafeHTTPClientBlocksLoopback(t *testing.T) {
	client := NewSafeHTTPClient(2 * time.Second)
	_, err := client.Get("http://127.0.0.1:1/")
	if !errors.Is(err, ErrBlockedTarget) {
		t.Fatalf("client.Get(127.0.0.1) err = %v, want ErrBlockedTarget", err)
	}
}
