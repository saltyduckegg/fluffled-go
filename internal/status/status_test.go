package status

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/egress"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
)

func decodeStatus(t *testing.T, h http.Handler) map[string]any {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status endpoint = %d", rec.Code)
	}
	var v map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return v
}

func snapshot(at time.Time, headroom int) meter.Snapshot {
	return meter.Snapshot{
		Rolling:   meter.Window{Percent: 10, ResetsAt: at.Add(time.Hour)},
		Weekly:    meter.Window{Percent: 20, ResetsAt: at.Add(24 * time.Hour)},
		Monthly:   meter.Window{Percent: headroom, ResetsAt: at.Add(30 * 24 * time.Hour)},
		FetchedAt: at,
	}
}

func TestStatusAddsOpenDesignAndPlacementFields(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	st := &Store{}
	st.Set(snapshot(now, 50))
	h := HandlerWithOptions(Options{
		ID:     "hub-a",
		Role:   "hub",
		MaxAge: 5 * time.Minute,
		Now:    func() time.Time { return now },
		OpenDesign: func() *OpenDesignStatus {
			return &OpenDesignStatus{
				Blocked: true, BlockedUntil: now.Add(5 * time.Hour).Format(time.RFC3339),
				NextProbeAt: now.Add(5 * time.Hour).Format(time.RFC3339),
				Accounts: []OpenDesignAccountStatus{{
					Account: "laptop/open-design", Blocked: true,
					ProbeAttempts: 1, LastProbeResult: "failed", Revision: 2,
				}},
			}
		},
		Placement: func() *PlacementStatus {
			return &PlacementStatus{
				Rule: "90/10", Branch: "open-design", Selected: "laptop/open-design",
				ProviderAccount: "laptop/open-design", ProviderHint: "open-design",
			}
		},
	}, "hub-a", st)
	v := decodeStatus(t, h)
	for _, key := range []string{"id", "role", "draining", "key", "ok", "fresh", "headroom",
		"binding", "ageSeconds", "serveLocal", "egress", "windows", "spend", "openDesign", "placement"} {
		if _, ok := v[key]; !ok {
			t.Fatalf("status missing %q: %v", key, v)
		}
	}
	od := v["openDesign"].(map[string]any)
	if od["blocked"] != true || od["blockedUntil"] == nil || od["nextProbeAt"] == nil {
		t.Fatalf("openDesign = %v", od)
	}
	accounts := od["accounts"].([]any)
	if len(accounts) != 1 || accounts[0].(map[string]any)["account"] != "laptop/open-design" ||
		accounts[0].(map[string]any)["probeAttempts"] != float64(1) {
		t.Fatalf("openDesign accounts = %v", accounts)
	}
	pl := v["placement"].(map[string]any)
	if pl["rule"] != "90/10" || pl["providerAccount"] != "laptop/open-design" || pl["providerHint"] != "open-design" {
		t.Fatalf("placement = %v", pl)
	}
}

// Every new key is present even when false or zero, and the old keys keep
// their names and meaning: ok is "a snapshot exists", not freshness.
func TestStatusAlwaysEmitsNewKeysAndOldKeys(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	st := &Store{}
	st.Set(snapshot(now, 50))
	tracker := egress.New(3, time.Minute)
	tracker.Now = func() time.Time { return now }

	h := HandlerWithOptions(Options{
		ID:     "node-c",
		Role:   "node",
		MaxAge: 5 * time.Minute,
		Now:    func() time.Time { return now },
		Egress: tracker.Snapshot,
	}, "node-c", st)
	v := decodeStatus(t, h)

	for _, key := range []string{"id", "role", "draining", "key", "ok", "fresh", "headroom",
		"binding", "ageSeconds", "serveLocal", "egress", "windows", "spend"} {
		if _, ok := v[key]; !ok {
			t.Fatalf("status is missing %q: %v", key, v)
		}
	}
	if v["ok"] != true {
		t.Fatalf("ok = %v; want true for an existing snapshot", v["ok"])
	}
	if v["fresh"] != true {
		t.Fatalf("fresh = %v; want true for a new snapshot", v["fresh"])
	}
	if v["serveLocal"] != true {
		t.Fatalf("serveLocal = %v; want true", v["serveLocal"])
	}
	eg, ok := v["egress"].(map[string]any)
	if !ok {
		t.Fatalf("egress = %v; want an object", v["egress"])
	}
	for _, key := range []string{"ok", "consecutiveFailures", "cooling"} {
		if _, ok := eg[key]; !ok {
			t.Fatalf("egress is missing %q: %v", key, eg)
		}
	}
	if eg["ok"] != true || eg["consecutiveFailures"] != float64(0) || eg["cooling"] != false {
		t.Fatalf("egress = %v", eg)
	}
}

// Freshness comes from the snapshot age, not from the handler answering. An
// old snapshot still reports ok:true (it exists) but fresh:false.
func TestStatusFreshnessComesFromSnapshotAge(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	st := &Store{}
	st.Set(snapshot(now.Add(-66*time.Minute), 95))

	h := HandlerWithOptions(Options{
		MaxAge: 5 * time.Minute,
		Now:    func() time.Time { return now },
	}, "k", st)
	v := decodeStatus(t, h)

	if v["ok"] != true {
		t.Fatalf("ok = %v; want true: a snapshot exists", v["ok"])
	}
	if v["fresh"] != false {
		t.Fatalf("fresh = %v; want false for a 66-minute-old snapshot", v["fresh"])
	}
	if age, _ := v["ageSeconds"].(float64); age != 66*60 {
		t.Fatalf("ageSeconds = %v; want %d", v["ageSeconds"], 66*60)
	}
}

// serveLocal and the egress object follow the tracker, including a false value
// (the field has no omitempty) and the previous failure time after recovery.
func TestStatusServeLocalAndEgress(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	tracker := egress.New(3, time.Minute)
	tracker.Now = func() time.Time { return now }
	tracker.Failure()
	tracker.Failure()
	tracker.Failure()

	st := &Store{}
	st.Set(snapshot(now, 50))
	h := HandlerWithOptions(Options{
		MaxAge: 5 * time.Minute,
		Now:    func() time.Time { return now },
		Egress: tracker.Snapshot,
	}, "k", st)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	if body := rec.Body.String(); !contains(body, `"serveLocal":false`) {
		t.Fatalf("body = %q; want an explicit serveLocal:false", body)
	}
	var v map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	if v["serveLocal"] != false {
		t.Fatalf("serveLocal = %v; want false while cooling", v["serveLocal"])
	}
	eg := v["egress"].(map[string]any)
	if eg["ok"] != false || eg["cooling"] != true || eg["consecutiveFailures"] != float64(3) {
		t.Fatalf("egress = %v", eg)
	}
	if eg["lastFailureAt"] == "" || eg["cooldownUntil"] == "" {
		t.Fatalf("egress timestamps missing: %v", eg)
	}

	now = now.Add(2 * time.Minute)
	tracker.Success()
	v = decodeStatus(t, HandlerWithOptions(Options{
		MaxAge: 5 * time.Minute,
		Now:    func() time.Time { return now },
		Egress: tracker.Snapshot,
	}, "k", st))
	eg = v["egress"].(map[string]any)
	if v["serveLocal"] != true || eg["cooling"] != false || eg["ok"] != true {
		t.Fatalf("after success status = %v", v)
	}
	if eg["lastFailureAt"] == "" {
		t.Fatalf("lastFailureAt was cleared by a success: %v", eg)
	}
}

// A failed fetch records its time and leaves the last snapshot visible. A later
// Set clears the error but keeps the time of the most recent failure.
func TestStatusFailureTimeSurvivesRecovery(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	st := &Store{}
	st.Set(snapshot(now.Add(-10*time.Minute), 80))
	st.Fail(errors.New("lookup upstream: i/o timeout"))

	v := decodeStatus(t, HandlerWithOptions(Options{
		MaxAge: 5 * time.Minute,
		Now:    func() time.Time { return now },
	}, "k", st))
	if v["lastErrorAt"] == nil || v["lastErrorAt"] == "" {
		t.Fatalf("lastErrorAt missing after a failed fetch: %v", v)
	}
	if v["error"] != "lookup upstream: i/o timeout" {
		t.Fatalf("error = %v", v["error"])
	}
	if v["ok"] != true || v["fresh"] != false {
		t.Fatalf("failed fetch changed the snapshot flags: %v", v)
	}

	st.Set(snapshot(now, 80))
	v = decodeStatus(t, HandlerWithOptions(Options{
		MaxAge: 5 * time.Minute,
		Now:    func() time.Time { return now },
	}, "k", st))
	if v["error"] != nil && v["error"] != "" {
		t.Fatalf("error = %v; want cleared after Set", v["error"])
	}
	if v["fresh"] != true {
		t.Fatalf("fresh = %v; want true after Set", v["fresh"])
	}
	if v["lastErrorAt"] == nil || v["lastErrorAt"] == "" {
		t.Fatalf("lastErrorAt disappeared after recovery: %v", v)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// With no snapshot ever stored /status is still a complete document.
func TestStatusWithNoSnapshot(t *testing.T) {
	rec := httptest.NewRecorder()
	HandlerWithOptions(Options{}, "k", &Store{}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	var v map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatal(err)
	}
	if v["ok"] != false || v["fresh"] != false {
		t.Fatalf("ok/fresh = %v/%v; want false/false", v["ok"], v["fresh"])
	}
	if _, ok := v["egress"].(map[string]any); !ok {
		t.Fatalf("egress = %v; want an object with no snapshot", v["egress"])
	}
	if _, ok := v["serveLocal"]; !ok {
		t.Fatalf("serveLocal missing with no snapshot: %v", v)
	}
}

// AC8/R11: the compact object appears only when a compactor reports it, with
// the four documented fields.
func TestCompactStatusAppearsOnlyWhenPresent(t *testing.T) {
	store := &Store{}

	with := HandlerWithOptions(Options{
		ID:   "hub-a",
		Role: "hub",
		Compact: func() *Compact {
			return &Compact{
				LastProvider: "minimax",
				Fallback:     true,
				LastError:    "minimax: http 500",
				LastAt:       "2026-12-07T12:00:00Z",
			}
		},
	}, "key-id", store)
	rec := httptest.NewRecorder()
	with(rec, httptest.NewRequest(http.MethodGet, "/status", nil))

	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	raw, ok := got["compact"]
	if !ok {
		t.Fatal("/status omitted compact with a compactor")
	}
	compact, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("compact = %T", raw)
	}
	if compact["lastProvider"] != "minimax" || compact["fallback"] != true ||
		compact["lastError"] != "minimax: http 500" || compact["lastAt"] != "2026-12-07T12:00:00Z" {
		t.Fatalf("compact = %v", compact)
	}

	without := HandlerWithOptions(Options{ID: "node", Role: "node"}, "key-id", store)
	rec = httptest.NewRecorder()
	without(rec, httptest.NewRequest(http.MethodGet, "/status", nil))
	got = map[string]any{}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["compact"]; ok {
		t.Fatalf("/status included compact without a compactor: %v", got["compact"])
	}
}

// A nil value from the closure means there is nothing to report.
func TestCompactStatusNilClosureValueIsOmitted(t *testing.T) {
	h := HandlerWithOptions(Options{Compact: func() *Compact { return nil }}, "k", &Store{})
	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodGet, "/status", nil))

	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["compact"]; ok {
		t.Fatal("/status included a nil compact object")
	}
}

// AC15: /status adds the active provider, fallback reason and per-provider
// state while keeping every existing top-level field.
func TestStatusProviderChainFieldsAreAdditive(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	st := &Store{}
	st.Set(snapshot(now, 40))
	providers := []ProviderStatus{
		{
			Name: "open-design", Order: 1, Model: "deepseek-v4.1-flash-eco",
			Usable: false, Active: false, Cooling: true,
			CooldownUntil: now.Add(time.Minute).Format(time.RFC3339),
			WeeklyFull:    true, Headroom: 0.10, Windows: snapshot(now, 90),
			OK: true, Fresh: true, Reason: "rate_limited",
			Error: "rate limited (HTTP 429)", Selections: 2,
			LastSelectedAt: now.Add(-time.Minute).Format(time.RFC3339),
		},
		{
			Name: "opencode-go", Order: 2, Usable: true, Active: true,
			WeeklyFull: false, Headroom: 0.40, Windows: snapshot(now, 60),
			OK: true, Fresh: true, Selections: 3,
			LastSelectedAt: now.Format(time.RFC3339),
			FallbackReason: "rate_limited",
		},
	}
	h := HandlerWithOptions(Options{
		ID:             "node-1",
		Role:           "node",
		MaxAge:         5 * time.Minute,
		Now:            func() time.Time { return now },
		Providers:      func() []ProviderStatus { return providers },
		ActiveProvider: func() (string, string) { return "opencode-go", "rate_limited" },
	}, "node-1", st)
	v := decodeStatus(t, h)

	for _, key := range []string{"id", "role", "draining", "key", "ok", "fresh", "headroom",
		"binding", "ageSeconds", "serveLocal", "egress", "windows", "spend",
		"activeProvider", "fallbackReason", "providers"} {
		if _, ok := v[key]; !ok {
			t.Fatalf("status is missing %q: %v", key, v)
		}
	}
	if v["activeProvider"] != "opencode-go" || v["fallbackReason"] != "rate_limited" {
		t.Fatalf("active/fallback = %v/%v", v["activeProvider"], v["fallbackReason"])
	}
	raw, ok := v["providers"].([]any)
	if !ok || len(raw) != 2 {
		t.Fatalf("providers = %v", v["providers"])
	}
	first := raw[0].(map[string]any)
	for _, key := range []string{"name", "order", "usable", "active", "cooling", "cooldownUntil",
		"weeklyFull", "headroom", "windows", "ok", "fresh", "error", "reason",
		"lastSelectedAt", "selections", "fallbackReason"} {
		if key == "fallbackReason" {
			if _, ok := first[key]; ok {
				t.Fatalf("inactive provider should not carry fallbackReason: %v", first)
			}
			continue
		}
		if _, ok := first[key]; !ok {
			t.Fatalf("provider entry missing %q: %v", key, first)
		}
	}
	second := raw[1].(map[string]any)
	if second["active"] != true || second["fallbackReason"] != "rate_limited" || second["usable"] != true {
		t.Fatalf("provider 2 status = %v", second)
	}
}

func TestStatusWithoutProvidersKeepsOldShape(t *testing.T) {
	h := HandlerWithOptions(Options{ID: "node", Role: "node"}, "k", &Store{})
	v := decodeStatus(t, h)
	for _, key := range []string{"activeProvider", "fallbackReason", "providers"} {
		if _, ok := v[key]; ok {
			t.Fatalf("status included %q without a provider chain", key)
		}
	}
}
