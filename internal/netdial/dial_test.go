package netdial

import (
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
)

type attempt struct {
	network string
	err     error
}

func fakeDialer(t *testing.T, calls *[]attempt, result func(network string) error) *Dialer {
	t.Helper()
	return &Dialer{Family: Auto, attempt: func(_ context.Context, network, _ string) (net.Conn, error) {
		*calls = append(*calls, attempt{network: network})
		err := result(network)
		if err != nil {
			return nil, err
		}
		c1, _ := net.Pipe()
		t.Cleanup(func() { _ = c1.Close() })
		return c1, nil
	}}
}

func TestAutoRetriesIPv4WhenIPv6HasNoRoute(t *testing.T) {
	var calls []attempt
	d := fakeDialer(t, &calls, func(network string) error {
		if network == "tcp4" {
			return nil
		}
		return syscall.ENETUNREACH
	})
	if _, err := d.DialContext(context.Background(), "tcp", "upstream.example:443"); err != nil {
		t.Fatalf("dial: %v", err)
	}
	if len(calls) != 2 || calls[0].network != "tcp" || calls[1].network != "tcp4" {
		t.Fatalf("attempts = %+v; want tcp then tcp4", calls)
	}
}

func TestAutoKeepsOtherErrors(t *testing.T) {
	var calls []attempt
	d := fakeDialer(t, &calls, func(string) error { return syscall.ECONNREFUSED })
	if _, err := d.DialContext(context.Background(), "tcp", "upstream.example:443"); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("err = %v; want connection refused", err)
	}
	if len(calls) != 1 {
		t.Fatalf("attempts = %+v; want one", calls)
	}
}

func TestFamilyForcesNetwork(t *testing.T) {
	for _, tc := range []struct {
		family  Family
		network string
	}{
		{IPv4, "tcp4"},
		{IPv6, "tcp6"},
	} {
		var calls []attempt
		d := fakeDialer(t, &calls, func(string) error { return nil })
		d.Family = tc.family
		if _, err := d.DialContext(context.Background(), "tcp", "upstream.example:443"); err != nil {
			t.Fatalf("%s dial: %v", tc.family, err)
		}
		if len(calls) != 1 || calls[0].network != tc.network {
			t.Fatalf("%s attempts = %+v; want %s", tc.family, calls, tc.network)
		}
	}
}

func TestNoIPv6RouteMatchesWrappedText(t *testing.T) {
	err := errors.New("dial tcp [2606:4700::1]:443: connect: network is unreachable")
	if !noIPv6Route(err) {
		t.Fatal("wrapped network-unreachable error was not recognised")
	}
	if noIPv6Route(errors.New("dial tcp 1.2.3.4:443: connect: connection refused")) {
		t.Fatal("connection refused was treated as a missing IPv6 route")
	}
}

func TestParseFamily(t *testing.T) {
	for in, want := range map[string]Family{
		"":      Auto,
		"auto":  Auto,
		"ipv4":  IPv4,
		"IPv6":  IPv6,
		" ipv4": IPv4,
	} {
		got, err := ParseFamily(in)
		if err != nil || got != want {
			t.Fatalf("ParseFamily(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ParseFamily("ipx"); err == nil {
		t.Fatal("ParseFamily accepted an unknown family")
	}
}
