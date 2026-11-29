package security

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSSRFAddressPolicy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		address string
		blocked bool
	}{
		{name: "public ipv4", address: "8.8.8.8:443", blocked: false},
		{name: "public ipv6", address: "[2606:4700:4700::1111]:443", blocked: false},
		{name: "mapped public ipv4", address: "[::ffff:8.8.8.8]:443", blocked: false},
		{name: "loopback ipv4", address: "127.0.0.1:80", blocked: true},
		{name: "loopback ipv6", address: "[::1]:80", blocked: true},
		{name: "mapped loopback", address: "[::ffff:127.0.0.1]:80", blocked: true},
		{name: "rfc1918 10", address: "10.0.0.1:80", blocked: true},
		{name: "rfc1918 172", address: "172.16.0.1:80", blocked: true},
		{name: "rfc1918 192", address: "192.168.1.10:80", blocked: true},
		{name: "rfc4193", address: "[fc00::1]:80", blocked: true},
		{name: "link local", address: "[fe80::1]:80", blocked: true},
		{name: "metadata", address: "169.254.169.254:80", blocked: true},
		{name: "mapped metadata", address: "[::ffff:169.254.169.254]:80", blocked: true},
		{name: "cgnat", address: "100.64.0.1:80", blocked: true},
		{name: "mapped cgnat", address: "[::ffff:100.64.0.1]:80", blocked: true},
		{name: "multicast", address: "224.0.0.1:80", blocked: true},
		{name: "ipv6 multicast", address: "[ff02::1]:80", blocked: true},
		{name: "unspecified ipv4", address: "0.0.0.0:80", blocked: true},
		{name: "unspecified ipv6", address: "[::]:80", blocked: true},
		{name: "ipv4 mapped unspecified", address: "[::ffff:0.0.0.0]:80", blocked: true},
		{name: "invalid missing port", address: "127.0.0.1", blocked: true},
		{name: "invalid text", address: "not-an-address", blocked: true},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			dialer := NewDialer(Policy{}, time.Second, nil)
			err := dialer.checkAddress(test.address)
			if test.blocked && err == nil {
				t.Fatalf("expected %s to be blocked", test.address)
			}
			if !test.blocked && err != nil {
				t.Fatalf("expected %s to be allowed: %v", test.address, err)
			}
		})
	}
}

func TestSSRFBlockedCallbackAndLoopbackOverride(t *testing.T) {
	t.Parallel()
	reasons := make([]string, 0, 2)
	dialer := NewDialer(Policy{}, time.Second, func(reason string) {
		reasons = append(reasons, reason)
	})
	if err := dialer.checkAddress("127.0.0.1:80"); err == nil {
		t.Fatal("expected loopback to be blocked")
	}
	if len(reasons) != 1 || reasons[0] != "loopback" {
		t.Fatalf("unexpected callback reasons: %v", reasons)
	}
	override := NewDialer(Policy{AllowLoopback: true}, time.Second, nil)
	if err := override.checkAddress("127.0.0.1:80"); err != nil {
		t.Fatalf("loopback override failed: %v", err)
	}
	if err := override.checkAddress("10.0.0.1:80"); err == nil {
		t.Fatal("private range must remain blocked with loopback override")
	}
}

func TestHTTPClientRejectsRedirects(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/start" {
			http.Redirect(w, r, "/final", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	dialer := NewDialer(Policy{AllowLoopback: true}, 5*time.Second, nil)
	client := NewHTTPClient(dialer, 5*time.Second)
	response, err := client.Get(server.URL + "/start")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusFound {
		t.Fatalf("expected 302 response, got %d", response.StatusCode)
	}
}

func TestSSRFDialerBlocksLoopbackAtConnect(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	dialer := NewDialer(Policy{}, 2*time.Second, nil)
	client := NewHTTPClient(dialer, 2*time.Second)
	response, err := client.Get(server.URL)
	if err == nil {
		_ = response.Body.Close()
		t.Fatal("expected loopback connection to be blocked")
	}
	if !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("expected loopback error, got %v", err)
	}
}

func TestValidateTarget(t *testing.T) {
	t.Parallel()
	if err := ValidateTarget("https://example.com/hooks/orders?tenant=1"); err != nil {
		t.Fatalf("valid target rejected: %v", err)
	}
	for _, target := range []string{
		"ftp://example.com/hook",
		"http://",
		"https://user:password@example.com/hook",
		"not a url",
	} {
		if err := ValidateTarget(target); err == nil {
			t.Fatalf("expected %q to be rejected", target)
		}
	}
}

func TestHTTPClientDrainsResponse(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, strings.Repeat("x", 10000))
	}))
	defer server.Close()
	dialer := NewDialer(Policy{AllowLoopback: true}, 5*time.Second, nil)
	client := NewHTTPClient(dialer, 5*time.Second)
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	_ = response.Body.Close()
}
