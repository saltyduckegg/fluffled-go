package status

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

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
