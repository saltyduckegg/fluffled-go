package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/relay"
)

func TestDrainHandler(t *testing.T) {
	hub := new(relay.Hub)
	handler := drainHandler(hub, "drain-token")
	call := func(method, query, remote, token string, want int) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, "/admin/drain"+query, nil)
		req.RemoteAddr = remote
		req.Header.Set("X-Admin-Token", token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s from %s: got %d (%s), want %d", method, query, remote, rec.Code, rec.Body, want)
		}
		return rec
	}
	status := func(rec *httptest.ResponseRecorder) relay.DrainStatus {
		t.Helper()
		var got relay.DrainStatus
		if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
			t.Fatal(err)
		}
		return got
	}

	call(http.MethodGet, "", "127.0.0.1:9000", "", http.StatusForbidden)
	call(http.MethodPost, "?quiesce=1", "192.0.2.5:9000", "drain-token", http.StatusForbidden)
	call(http.MethodDelete, "", "127.0.0.1:9000", "drain-token", http.StatusMethodNotAllowed)
	for _, timeout := range []string{"0", "601", "invalid"} {
		call(http.MethodPost, "?quiesce=1&timeout_seconds="+timeout, "127.0.0.1:9000", "drain-token", http.StatusBadRequest)
	}
	got := status(call(http.MethodGet, "", "[::1]:9000", "drain-token", http.StatusOK))
	if got.State != "accepting" || got.Deadline != nil {
		t.Fatalf("rejected commands changed state: %+v", got)
	}
	call(http.MethodPost, "", "127.0.0.1:9000", "drain-token", http.StatusNoContent)
	if got := status(call(http.MethodGet, "", "127.0.0.1:9000", "drain-token", http.StatusOK)); got.State != "draining" {
		t.Fatalf("legacy drain state = %q", got.State)
	}

	start := time.Now()
	got = status(call(http.MethodPost, "?quiesce=1&timeout_seconds=15", "127.0.0.1:9000", "drain-token", http.StatusOK))
	if got.State != "ready" || got.InFlight != 0 || got.Deadline == nil ||
		got.Deadline.Before(start.Add(15*time.Second)) || got.Deadline.After(time.Now().Add(15*time.Second)) {
		t.Fatalf("quiesce without active requests = %+v", got)
	}
	call(http.MethodPost, "", "127.0.0.1:9000", "drain-token", http.StatusNoContent)
	repeat := status(call(http.MethodPost, "?quiesce=1", "127.0.0.1:9000", "drain-token", http.StatusOK))
	if repeat.State != "ready" || repeat.Deadline == nil || !repeat.Deadline.Equal(*got.Deadline) {
		t.Fatalf("repeat quiesce = %+v, want same state and original deadline %+v", repeat, got)
	}
	call(http.MethodPost, "?off=1", "127.0.0.1:9000", "drain-token", http.StatusNoContent)
	if got := status(call(http.MethodGet, "", "127.0.0.1:9000", "drain-token", http.StatusOK)); got.State != "accepting" || got.Deadline != nil {
		t.Fatalf("off did not reset drain: %+v", got)
	}
}
