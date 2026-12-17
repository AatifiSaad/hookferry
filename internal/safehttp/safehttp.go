// Package safehttp builds the HTTP client that calls customer URLs.
//
// Customers choose those URLs, so a careless client would let them reach our
// own network (for example the cloud metadata service at 169.254.169.254).
// That attack is called server-side request forgery, or SSRF.
package safehttp

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"
)

// ErrBlockedAddress means the URL resolved to an address we refuse to call.
var ErrBlockedAddress = errors.New("address is not allowed")

// Ranges that netip has no helper method for.
var blocked = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),      // "this" network
	netip.MustParsePrefix("100.64.0.0/10"),  // carrier-grade NAT
	netip.MustParsePrefix("192.0.0.0/24"),   // IETF protocol assignments
	netip.MustParsePrefix("198.18.0.0/15"),  // benchmarking
	netip.MustParsePrefix("240.0.0.0/4"),    // reserved and broadcast
	netip.MustParsePrefix("64:ff9b::/96"),   // NAT64, can wrap a private IPv4
	netip.MustParsePrefix("64:ff9b:1::/48"), // local-use NAT64
	netip.MustParsePrefix("2002::/16"),      // 6to4, can wrap a private IPv4
}

// Allowed reports whether ip is a normal public address.
func Allowed(ip netip.Addr) bool {
	ip = ip.Unmap() // treat ::ffff:127.0.0.1 as 127.0.0.1
	if !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return false
	}
	for _, p := range blocked {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

// NewClient returns a client for customer URLs. allowPrivate turns the address
// check off and is meant only for local development.
func NewClient(timeout time.Duration, allowPrivate bool) *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	if !allowPrivate {
		// Control runs after DNS lookup, on the exact address being dialed.
		// Checking the hostname earlier would not be enough, because DNS could
		// return a different address the second time (DNS rebinding).
		dialer.Control = func(_, address string, _ syscall.RawConn) error {
			ap, err := netip.ParseAddrPort(address)
			if err != nil {
				return fmt.Errorf("parse address: %w", err)
			}
			if !Allowed(ap.Addr()) {
				return fmt.Errorf("%w: %s", ErrBlockedAddress, ap.Addr())
			}
			return nil
		}
	}
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			// Proxy is left nil on purpose: a proxy would do the dialing for
			// us and skip the check above.
			DialContext:         dialer.DialContext,
			TLSHandshakeTimeout: 5 * time.Second,
			MaxIdleConns:        500,
			MaxIdleConnsPerHost: 20,
			IdleConnTimeout:     60 * time.Second,
			ForceAttemptHTTP2:   true,
		},
		// A redirect counts as a failed delivery. Customers should register
		// the final URL.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
