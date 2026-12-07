// Package netdial opens outbound connections with an IPv4 fallback.
//
// A host may resolve a name to both families while having no usable IPv6
// route. Go's dialer gives up when every address it was handed fails, so the
// first attempt can end in "network is unreachable" even though the name has
// a reachable IPv4 address. Dialer retries such a failure with tcp4, which
// makes the resolver ask for A records only.
package netdial

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// Family selects which addresses an outbound dial may use.
type Family string

const (
	// Auto uses the system's address order and retries over IPv4 when an
	// attempt fails because no IPv6 route exists.
	Auto Family = "auto"
	// IPv4 dials IPv4 addresses only.
	IPv4 Family = "ipv4"
	// IPv6 dials IPv6 addresses only.
	IPv6 Family = "ipv6"
)

// ParseFamily validates a configured family name. Empty means Auto.
func ParseFamily(s string) (Family, error) {
	switch Family(strings.ToLower(strings.TrimSpace(s))) {
	case "", Auto:
		return Auto, nil
	case IPv4:
		return IPv4, nil
	case IPv6:
		return IPv6, nil
	default:
		return "", errors.New("network.family must be auto, ipv4 or ipv6")
	}
}

// Dialer dials TCP connections with an address-family policy.
type Dialer struct {
	Family    Family
	Timeout   time.Duration
	KeepAlive time.Duration

	// attempt performs one dial. It is replaced in tests.
	attempt func(ctx context.Context, network, address string) (net.Conn, error)
}

// DialContext implements the net.Dialer signature so a Dialer can be used as
// a transport's DialContext.
func (d *Dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	switch d.Family {
	case IPv4:
		return d.dial(ctx, tcpNetwork(network, "4"), address)
	case IPv6:
		return d.dial(ctx, tcpNetwork(network, "6"), address)
	}
	conn, err := d.dial(ctx, network, address)
	if err == nil || network != "tcp" || !noIPv6Route(err) {
		return conn, err
	}
	// The first attempt may have been limited to IPv6 addresses. Ask for A
	// records explicitly before giving up, so a host without IPv6 still
	// reaches a dual-stack name.
	v4, v4err := d.dial(ctx, "tcp4", address)
	if v4err != nil {
		return nil, err
	}
	return v4, nil
}

func (d *Dialer) dial(ctx context.Context, network, address string) (net.Conn, error) {
	if d.attempt != nil {
		return d.attempt(ctx, network, address)
	}
	nd := &net.Dialer{Timeout: d.Timeout, KeepAlive: d.KeepAlive}
	return nd.DialContext(ctx, network, address)
}

// tcpNetwork narrows a tcp network to one family. Other networks are left
// alone; this package is only used for TCP.
func tcpNetwork(network, family string) string {
	if network == "tcp" {
		return "tcp" + family
	}
	return network
}

// noIPv6Route reports a dial failure that IPv4 may still avoid.
func noIPv6Route(err error) bool {
	if errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.EAFNOSUPPORT) ||
		errors.Is(err, syscall.EADDRNOTAVAIL) {
		return true
	}
	// Windows and some resolvers wrap the cause in an error with only text.
	msg := err.Error()
	return strings.Contains(msg, "network is unreachable") ||
		strings.Contains(msg, "no route to host") ||
		strings.Contains(msg, "address family not supported") ||
		strings.Contains(msg, "unreachable network")
}

// The default dialer is configured once at startup from the node's config.
var defaultDialer atomic.Value // *Dialer

// Configure sets the policy used by the package-level helpers.
func Configure(f Family) {
	defaultDialer.Store(&Dialer{Family: f, Timeout: 30 * time.Second, KeepAlive: 30 * time.Second})
}

func current() *Dialer {
	if v := defaultDialer.Load(); v != nil {
		return v.(*Dialer)
	}
	return &Dialer{Family: Auto, Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
}

// DialContext dials with the configured policy.
func DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return current().DialContext(ctx, network, address)
}

// Transport returns an HTTP transport that dials with the configured policy.
// The zero-value proxy keeps the standard library's environment behaviour.
func Transport(proxy func(*http.Request) (*url.URL, error)) *http.Transport {
	return &http.Transport{
		Proxy:               proxy,
		DialContext:         DialContext,
		ForceAttemptHTTP2:   true,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
	}
}
