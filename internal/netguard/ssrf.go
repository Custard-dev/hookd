package netguard

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"time"
)

var ErrBlockedTarget = errors.New("target_url resolves to a disallowed IP address")

// IsBlockedIP reports whether ip belongs to a loopback, private, link-local,
// multicast, unspecified, or invalid range. IPv4-mapped IPv6 addresses are
// unmapped before checking so ::ffff:127.0.0.1 is rejected too.
func IsBlockedIP(ip netip.Addr) bool {
	if !ip.IsValid() {
		return true
	}
	ip = ip.Unmap()
	return ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified()
}

func resolveAllowed(ctx context.Context, host string, resolver *net.Resolver) ([]netip.Addr, error) {
	if addr, err := netip.ParseAddr(host); err == nil {
		if IsBlockedIP(addr) {
			return nil, fmt.Errorf("%w: %s", ErrBlockedTarget, addr)
		}
		return []netip.Addr{addr}, nil
	}
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	addrs, err := resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		return nil, fmt.Errorf("resolve target host: %w", err)
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("resolve target host: no addresses found")
	}
	for _, addr := range addrs {
		if IsBlockedIP(addr) {
			return nil, fmt.Errorf("%w: %s", ErrBlockedTarget, addr)
		}
	}
	return addrs, nil
}

// CheckURL verifies that raw is an http/https URL whose hostname does not
// resolve to a blocked IP address.
func CheckURL(ctx context.Context, raw string, resolver *net.Resolver) error {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return errors.New("target_url must be an absolute http or https URL")
	}
	host := u.Hostname()
	if host == "" {
		return errors.New("target_url must include a host")
	}
	_, err = resolveAllowed(ctx, host, resolver)
	return err
}

// NewSafeHTTPClient returns an HTTP client that re-checks resolved IP addresses
// at dial time (blocking DNS rebinding) and checks redirect targets.
func NewSafeHTTPClient(timeout time.Duration) *http.Client {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(address)
			if err != nil {
				return nil, err
			}
			addrs, err := resolveAllowed(ctx, host, nil)
			if err != nil {
				return nil, err
			}
			var lastErr error
			for _, addr := range addrs {
				conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(addr.String(), port))
				if err == nil {
					return conn, nil
				}
				lastErr = err
			}
			return nil, lastErr
		},
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return errors.New("stopped after 10 redirects")
			}
			return CheckURL(req.Context(), req.URL.String(), nil)
		},
	}
}
