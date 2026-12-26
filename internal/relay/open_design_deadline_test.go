package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

func hubWithOpenDesignEdge(t *testing.T, upstreamURL string, now time.Time) (*Hub, *edge.Edge) {
	t.Helper()
	keyFile := writeProviderKey(t, t.TempDir(), "od.key", "sk-test-od-key")
	e := testProviderEdge(t, "hub-a", []config.Provider{{
		Name: "open-design", BaseURL: upstreamURL, SessionHeader: "X-Session-Id",
		RequestEncoding: "none", AuthHeader: "Authorization", AuthScheme: "Bearer",
		KeyFile: keyFile, Model: "od-model",
	}})
	e.SetNow(func() time.Time { return now })
	h := NewHub(e, nil, 0.15, func(context.Context) (health.Status, bool) {
		return health.Status{MonthlyPct: 0.1, Headroom: 0.8, At: now}, true
	}, 0.90, nil)
	h.ID = "hub-a"
	h.KeyID = "hub-a"
	h.Now = func() time.Time { return now }
	return h, e
}

func serveOpenDesignLimit(t *testing.T, e *edge.Edge) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Session-Id", "sess-hub-deadline")
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)
	return rec
}

// A window-exhaustion limit observed on a hub's own OpenDesign edge records
// the effective Retry-After-derived deadline in shared hub state.
func TestHubSharedOpenDesignBlockFollowsRetryAfterDeadline(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		status     int
		body       string
		retryAfter string
		want       time.Duration
	}{
		{"429 window retry-after", http.StatusTooManyRequests, `{"error":{"type":"model_window_limit"}}`, "7200", 2 * time.Hour},
		{"400 window retry-after", http.StatusBadRequest, `{"error":{"type":"model_limit_exceeded"}}`, "300", 5 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", tc.retryAfter)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(up.Close)
			hub, e := hubWithOpenDesignEdge(t, up.URL, base)
			rec := serveOpenDesignLimit(t, e)
			if rec.Code != tc.status {
				t.Fatalf("last provider response = %d %q; want %d", rec.Code, rec.Body.String(), tc.status)
			}
			wantUntil := base.Add(tc.want)
			st := hub.ProviderStateSnapshot()
			if len(st) != 1 || !st[0].Blocked || st[0].Account != "hub-a/open-design" ||
				!st[0].BlockedUntil.Equal(wantUntil) || !st[0].NextProbeAt.Equal(wantUntil) {
				t.Fatalf("hub shared state = %+v; want blocked until %s", st, wantUntil)
			}
			od := hub.OpenDesignStatus()
			if !od.Blocked || od.BlockedUntil != wantUntil.UTC().Format(time.RFC3339) ||
				od.NextProbeAt != wantUntil.UTC().Format(time.RFC3339) {
				t.Fatalf("hub OpenDesignStatus = %+v; want blocked until %s", od, wantUntil)
			}
		})
	}
}

// A short-term rate_limit_error 429 sends no block report and leaves the hub's
// OpenDesign account usable.
func TestHubSharedOpenDesignShortTerm429LeavesAccountUsable(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"type":"rate_limit_error","message":"short burst"}}`)
	}))
	t.Cleanup(up.Close)
	hub, e := hubWithOpenDesignEdge(t, up.URL, base)
	rec := serveOpenDesignLimit(t, e)
	if rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "2" {
		t.Fatalf("short-term response = %d Retry-After=%q", rec.Code, rec.Header().Get("Retry-After"))
	}
	if st := hub.ProviderStateSnapshot(); len(st) != 0 {
		t.Fatalf("short-term 429 created hub block state: %+v", st)
	}
	if od := hub.OpenDesignStatus(); od.Blocked || len(od.Accounts) != 0 {
		t.Fatalf("short-term 429 hub status = %+v; want unblocked", od)
	}
}

// A node provider_event carrying blockedUntil updates the shared deadline; an
// older event without it still uses the configured default interval.
func TestProviderEventCarriesEffectiveBlockedUntil(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	hub := newProviderTestHub(now, func() float64 { return 0 })
	hub.Now = func() time.Time { return now }
	until := base.Add(45 * time.Minute)
	body, _ := json.Marshal(map[string]any{
		"provider":     "open-design",
		"detectedAt":   base.UTC().Format(time.RFC3339Nano),
		"blockedUntil": until.UTC().Format(time.RFC3339Nano),
	})
	rec := httptest.NewRecorder()
	hub.handleProviderEvent(rec, httptest.NewRequest(http.MethodPost, "/status?provider_event=1", strings.NewReader(string(body))), "laptop")
	if rec.Code != http.StatusOK {
		t.Fatalf("provider event status = %d", rec.Code)
	}
	st := hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || !st[0].BlockedUntil.Equal(until) || !st[0].NextProbeAt.Equal(until) {
		t.Fatalf("state after event with deadline = %+v; want until %s", st, until)
	}

	legacyBody := `{"provider":"open-design","detectedAt":"` + base.Add(2*time.Hour).Format(time.RFC3339Nano) + `"}`
	rec = httptest.NewRecorder()
	hub.handleProviderEvent(rec, httptest.NewRequest(http.MethodPost, "/status?provider_event=1", strings.NewReader(legacyBody)), "laptop")
	if rec.Code != http.StatusOK {
		t.Fatalf("legacy provider event status = %d", rec.Code)
	}
	detected := base.Add(2 * time.Hour)
	st = hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || !st[0].BlockedUntil.Equal(detected.Add(5*time.Hour)) {
		t.Fatalf("state after legacy event = %+v; want default until %s", st, detected.Add(5*time.Hour))
	}
}

// ReportOpenDesignBlockUntil sends the effective deadline to connected hubs.
func TestNodeReportsOpenDesignBlockDeadline(t *testing.T) {
	var gotBody []byte
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotBody, _ = io.ReadAll(req.Body)
		if req.URL.Query().Get("provider_event") != "1" {
			t.Errorf("event query = %q", req.URL.RawQuery)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"ok":true,"event":true}`)),
		}, nil
	})}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	detected := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	until := detected.Add(2 * time.Hour)
	router.ReportOpenDesignBlockUntil("open-design", detected, until)
	var event struct {
		Provider     string    `json:"provider"`
		DetectedAt   time.Time `json:"detectedAt"`
		BlockedUntil time.Time `json:"blockedUntil"`
	}
	if err := json.Unmarshal(gotBody, &event); err != nil {
		t.Fatalf("event body %q: %v", gotBody, err)
	}
	if event.Provider != "open-design" || !event.DetectedAt.Equal(detected) || !event.BlockedUntil.Equal(until) {
		t.Fatalf("event = %+v; want provider open-design detected %s until %s", event, detected, until)
	}
	if strings.Contains(string(gotBody), "sk-") || strings.Contains(string(gotBody), "key") {
		t.Fatalf("event body contains sensitive text: %s", gotBody)
	}
}
