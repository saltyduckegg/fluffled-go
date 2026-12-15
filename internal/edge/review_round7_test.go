package edge

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// An old asynchronous probe returning 2xx must not clear a newer 429 block
// recorded while that probe was in flight; a fresh probe against the new
// generation still clears it.
func TestStaleEdgeProbeResultDoesNotClearNewerBlock(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)

	var modeMu sync.Mutex
	mode := "block"
	var edge *Edge
	od := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		modeMu.Lock()
		current := mode
		modeMu.Unlock()
		switch current {
		case "block":
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"error":{"type":"quota_exceeded"}}`)
		case "probe-stale":
			// A real request receives a new 429 while the probe is in flight.
			edge.markOpenDesignBlocked(edge.providers[0], base.Add(5*time.Hour+10*time.Minute))
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}]}`)
		}
	}))
	t.Cleanup(od.Close)

	edge = newMultiProviderEdge(t, od.URL, p2.srv.URL, multiEdgeOptions{})
	edge.SetNow(func() time.Time { return now })
	setMode := func(m string) {
		modeMu.Lock()
		mode = m
		modeMu.Unlock()
	}

	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	rec := serveChat(edge, chatRequest("sess-edge-stale", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("initial 429 retry = %d %q", rec.Code, rec.Body.String())
	}
	st := statusMap(t, edge)["open-design"]
	if st["blocked"] != true {
		t.Fatalf("initial open-design block state = %v", st)
	}

	now = base.Add(5 * time.Hour)
	setMode("probe-stale")
	res := edge.ProbeProvider(context.Background(), "open-design")
	if !res.OK || res.StatusCode != http.StatusOK {
		t.Fatalf("stale probe result = %+v; want 200 response", res)
	}
	newerUntil := base.Add(5*time.Hour + 10*time.Minute).Add(5 * time.Hour)
	st = statusMap(t, edge)["open-design"]
	attempts := st["probeAttempts"]
	if st["blocked"] != true || st["blockedUntil"] != newerUntil.UTC().Format(time.RFC3339) ||
		st["nextProbeAt"] != newerUntil.UTC().Format(time.RFC3339) ||
		st["lastProbeResult"] == "success" || st["recoveredAt"] != nil ||
		st["lastProbeAt"] != nil ||
		(attempts != nil && attempts != float64(0)) {
		t.Fatalf("state after stale probe 200 = %v; want newer block until %s preserved",
			st, newerUntil.UTC().Format(time.RFC3339))
	}

	now = newerUntil
	setMode("probe-ok")
	res = edge.ProbeProvider(context.Background(), "open-design")
	if !res.OK || res.StatusCode != http.StatusOK {
		t.Fatalf("current probe result = %+v; want 200 response", res)
	}
	st = statusMap(t, edge)["open-design"]
	if st["blocked"] != false || st["usable"] != true || st["lastProbeResult"] != "success" ||
		st["probeAttempts"] != float64(1) || st["recoveredAt"] != now.UTC().Format(time.RFC3339) ||
		st["lastProbeAt"] != now.UTC().Format(time.RFC3339) ||
		st["blockedUntil"] != nil || st["nextProbeAt"] != nil {
		t.Fatalf("state after current-generation probe 200 = %v; want recovered", st)
	}
}

// The shared block checker is scoped to the edge's own provider name, so a
// block owned by another account does not disable this edge's OpenDesign.
func TestEdgeOpenDesignBlockCheckerIsPerProvider(t *testing.T) {
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)))
	var sawProvider string
	e.SetOpenDesignBlockChecker(func(provider string) (bool, time.Time) {
		sawProvider = provider
		return false, time.Time{}
	})

	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	rec := serveChat(e, chatRequest("sess-edge-scope", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("open-design response = %d %q", rec.Code, rec.Body.String())
	}
	if sawProvider != "open-design" {
		t.Fatalf("block checker provider = %q; want open-design", sawProvider)
	}
}
