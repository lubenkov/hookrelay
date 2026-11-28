package security

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"syscall"
	"time"
)

var (
	cgnatPrefix         = netip.MustParsePrefix("100.64.0.0/10")
	ipv4ReservedPrefix  = netip.MustParsePrefix("0.0.0.0/8")
	ipv4BenchmarkPrefix = netip.MustParsePrefix("198.18.0.0/15")
	ipv4ProtocolPrefix  = netip.MustParsePrefix("192.0.0.0/24")
	ipv4Documentation1  = netip.MustParsePrefix("192.0.2.0/24")
	ipv4Documentation2  = netip.MustParsePrefix("198.51.100.0/24")
	ipv4Documentation3  = netip.MustParsePrefix("203.0.113.0/24")
	ipv6Documentation   = netip.MustParsePrefix("2001:db8::/32")
	ipv6Nat64Prefix     = netip.MustParsePrefix("64:ff9b::/96")
	ipv6BenchmarkPrefix = netip.MustParsePrefix("2001:2::/48")
	ipv6Unspecified     = netip.MustParseAddr("::")
)

type Policy struct {
	AllowLoopback bool
	AllowPrivate  bool
}

type Dialer struct {
	inner     net.Dialer
	policy    Policy
	onBlocked func(reason string)
}

func NewDialer(policy Policy, timeout time.Duration, onBlocked func(reason string)) *Dialer {
	d := &Dialer{policy: policy, onBlocked: onBlocked}
	d.inner = net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
		Control:   d.control,
	}
	return d
}

func (d *Dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return d.inner.DialContext(ctx, network, address)
}

func (d *Dialer) control(network, address string, _ syscall.RawConn) error {
	if network != "tcp" && network != "tcp4" && network != "tcp6" {
		return fmt.Errorf("blocked network %q", network)
	}
	if err := d.checkAddress(address); err != nil {
		return err
	}
	return nil
}

func (d *Dialer) checkAddress(address string) error {
	addrPort, err := netip.ParseAddrPort(address)
	if err != nil {
		d.blocked("invalid")
		return fmt.Errorf("blocked invalid address %q", address)
	}
	addr := addrPort.Addr().WithZone("").Unmap()
	if reason := d.blockReason(addr); reason != "" {
		d.blocked(reason)
		return fmt.Errorf("blocked %s address %s", reason, addr)
	}
	return nil
}

func (d *Dialer) blockReason(addr netip.Addr) string {
	if !addr.IsValid() {
		return "invalid"
	}
	if addr == ipv6Unspecified || addr.IsUnspecified() {
		return "unspecified"
	}
	if addr.IsLoopback() {
		if d.policy.AllowLoopback {
			return ""
		}
		return "loopback"
	}
	if addr.IsPrivate() {
		if d.policy.AllowPrivate {
			return ""
		}
		return "private"
	}
	if addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() {
		return "link-local"
	}
	if addr.IsMulticast() || addr.IsInterfaceLocalMulticast() {
		return "multicast"
	}
	if cgnatPrefix.Contains(addr) {
		return "cgnat"
	}
	if addr.Is4() {
		if ipv4ReservedPrefix.Contains(addr) || ipv4BenchmarkPrefix.Contains(addr) ||
			ipv4ProtocolPrefix.Contains(addr) || ipv4Documentation1.Contains(addr) ||
			ipv4Documentation2.Contains(addr) || ipv4Documentation3.Contains(addr) {
			return "reserved"
		}
		return ""
	}
	if ipv6Documentation.Contains(addr) || ipv6Nat64Prefix.Contains(addr) || ipv6BenchmarkPrefix.Contains(addr) {
		return "reserved"
	}
	return ""
}

func (d *Dialer) blocked(reason string) {
	if d.onBlocked != nil {
		d.onBlocked(reason)
	}
}

func NewHTTPClient(dialer *Dialer, timeout time.Duration) *http.Client {
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
