package relay

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
)

type mpUpstream struct {
	srv  *httptest.Server
	mu   sync.Mutex
	reqs []http.Header
}

func newMPUpstream(t *testing.T, body string) *mpUpstream {
	t.Helper()
	u := &mpUpstream{}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		u.mu.Lock()
		u.reqs = append(u.reqs, r.Header.Clone())
		u.mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(u.srv.Close)
	return u
}

func (u *mpUpstream) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return len(u.reqs)
}

// AC17: a hub-role process with multiple providers serves hub-local requests
// through the same edge provider chain and priority fallback rules.
func TestHubLocalServesMultiProviderChain(t *testing.T) {
	p1 := newMPUpstream(t, "open-design")
	p2 := newMPUpstream(t, "opencode-go")
	dir := t.TempDir()
	key1 := filepath.Join(dir, "open-design.key")
	key2 := filepath.Join(dir, "opencode-go.key")
	if err := os.WriteFile(key1, []byte("hub-primary-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key2, []byte("hub-fallback-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		ID:          "hub-a",
		Role:        "hub",
		KeyID:       "hub-a",
		SessionSalt: testSalt,
		Providers: []config.Provider{
			{
				Name: "open-design", BaseURL: p1.srv.URL, PathPrefix: "",
				SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
				AuthHeader: "Authorization", AuthScheme: "Bearer", KeyFile: key1,
				Model: "deepseek-v4.1-flash-eco", CooldownSeconds: 60,
			},
			{
				Name: "opencode-go", BaseURL: p2.srv.URL, PathPrefix: "/inference/go/openai",
				SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
				UsageURL: "/inference/go/v1/usage", UsageKey: "opencode",
				AuthHeader: "Authorization", AuthScheme: "Bearer", KeyFile: key2,
				CooldownSeconds: 60,
			},
		},
	}
	e, err := edge.New(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	e.SetNow(func() time.Time { return now })
	hub := NewHub(e, nil, 0.15, func(context.Context) (health.Status, bool) {
		return health.Status{MonthlyPct: 0.2, Headroom: 0.8, ResetAt: now.Add(24 * time.Hour), At: now}, true
	}, 0.9, nil)
	hub.ID = "hub-a"
	hub.KeyID = "hub-a"

	request := func(session string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		req.Header.Set("X-Opencode-Session", session)
		rec := httptest.NewRecorder()
		hub.ServeHTTP(rec, req)
		return rec
	}

	rec := request("hub-sess-1")
	if rec.Code != http.StatusOK || rec.Body.String() != "open-design" {
		t.Fatalf("first hub request = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 0 {
		t.Fatalf("requests = p1:%d p2:%d", p1.count(), p2.count())
	}
	if got := p1.reqs[0].Get("Authorization"); got != "Bearer hub-primary-key" {
		t.Fatalf("hub primary auth = %q", got)
	}

	e.SetProviderUsage("open-design", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: now}, nil)
	rec = request("hub-sess-2")
	if rec.Code != http.StatusOK || rec.Body.String() != "opencode-go" {
		t.Fatalf("fallback hub request = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("fallback requests = p1:%d p2:%d", p1.count(), p2.count())
	}
	if got := p2.reqs[0].Get("Authorization"); got != "Bearer hub-fallback-key" {
		t.Fatalf("hub fallback auth = %q", got)
	}
	active, fallback := e.ActiveProvider()
	if active != "opencode-go" || fallback != "weekly_full" {
		t.Fatalf("hub active/fallback = %q/%q", active, fallback)
	}
}
