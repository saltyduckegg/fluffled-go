package usage

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestFetchParsesUsage(t *testing.T) {
	const body = `{"usage":{
		"rolling":{"status":"ok","percent":30,"resetsAt":"2026-12-04T07:00:00.000Z"},
		"weekly":{"status":"rate-limited","percent":100,"resetsAt":"2026-12-07T00:00:00.000Z"},
		"monthly":{"status":"ok","percent":50,"resetsAt":"2027-01-01T00:00:00.000Z"}}}`

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/usage" {
			t.Errorf("path = %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("auth = %q", r.Header.Get("Authorization"))
		}
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	c := New(srv.URL+"/v1/usage", "Authorization", "Bearer test-key", nil)
	snap, err := c.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if snap.Rolling.Percent != 30 || snap.Weekly.Percent != 100 || snap.Monthly.Percent != 50 {
		t.Fatalf("percentages = %d/%d/%d", snap.Rolling.Percent, snap.Weekly.Percent, snap.Monthly.Percent)
	}
	if snap.Binding() != "weekly" {
		t.Fatalf("binding = %q", snap.Binding())
	}
	if snap.Headroom() != 0 {
		t.Fatalf("headroom = %v", snap.Headroom())
	}
}

func TestFetchReportsStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"Invalid credential"}`))
	}))
	defer srv.Close()

	if _, err := New(srv.URL+"/v1/usage", "Authorization", "Bearer bad", nil).Fetch(context.Background()); err == nil {
		t.Fatal("expected an error")
	}
}

func TestFetchUsesConfiguredAuthAndExtras(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("X-API-Key"); got != "raw-key" {
			t.Errorf("auth = %q", got)
		}
		if got := r.Header.Get("X-Extra"); got != "tenant" {
			t.Errorf("extra header = %q", got)
		}
		if got := r.Header.Get("Authorization"); got != "" {
			t.Errorf("unexpected authorization header %q", got)
		}
		_, _ = w.Write([]byte(`{"usage":{}}`))
	}))
	defer srv.Close()

	c := New(srv.URL+"/v1/usage", "X-API-Key", "raw-key", map[string]string{"X-Extra": "tenant"})
	if _, err := c.Fetch(context.Background()); err != nil {
		t.Fatal(err)
	}
}
