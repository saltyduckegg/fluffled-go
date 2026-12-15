package relay

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/status"
)

func openDesignOnlyEdge(t *testing.T, id string) (*edge.Edge, *status.Store) {
	t.Helper()
	keyFile := writeProviderKey(t, t.TempDir(), "od.key", "od-key")
	e := testProviderEdge(t, id, []config.Provider{{
		Name: "open-design", BaseURL: "http://127.0.0.1:1", SessionHeader: "X-Opencode-Session",
		KeyFile: keyFile,
	}})
	return e, &status.Store{}
}

func statusHandlerTransport(handler http.Handler) roundTripFunc {
	return func(req *http.Request) (*http.Response, error) {
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		return &http.Response{
			StatusCode: rr.Code,
			Header:     rr.Header().Clone(),
			Body:       io.NopCloser(strings.NewReader(rr.Body.String())),
		}, nil
	}
}

func TestFetchStatusDecodesProvidersWhenLegacyStatusUnavailable(t *testing.T) {
	now := time.Now()
	h := newProviderTestHub(now, nil)
	e, store := openDesignOnlyEdge(t, "laptop")
	handler := status.HandlerWithOptions(status.Options{
		ID: "laptop", Role: config.KindNode, Providers: e.StatusProviders,
	}, "laptop", store)
	h.links["laptop"] = &link{kind: config.KindNode, tr: statusHandlerTransport(handler)}

	entry, ok := h.fetchStatus(context.Background(), "laptop")
	if !ok {
		t.Fatal("fetchStatus rejected ok:false status carrying providers[]")
	}
	if len(entry.providers) != 1 || entry.providers[0].Name != "open-design" || !entry.providers[0].Usable {
		t.Fatalf("decoded providers = %+v; want one usable open-design provider", entry.providers)
	}

	// A legacy status with no usage snapshot and no providers[] stays unavailable.
	for _, body := range []string{
		`{"id":"old","role":"node","key":"old","ok":false,"serveLocal":true}`,
		`{"id":"old","role":"node","key":"old","ok":false,"serveLocal":true,"providers":[]}`,
	} {
		old := newProviderTestHub(now, nil)
		old.links["old"] = &link{kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(body)),
			}, nil
		})}
		if _, ok := old.fetchStatus(context.Background(), "old"); ok {
			t.Fatalf("fetchStatus accepted unavailable legacy status %s", body)
		}
	}
}

func TestOpenDesignOnlyNodeEligibleFor90_10Placement(t *testing.T) {
	now := time.Now()
	h := newProviderTestHub(now, nil)
	h.cached = map[string]statusEntry{}
	h.priority = []string{"laptop"}
	h.peers["laptop"] = config.Peer{ID: "laptop", Kind: config.KindNode, Token: "la"}
	e, store := openDesignOnlyEdge(t, "laptop")
	handler := status.HandlerWithOptions(status.Options{
		ID: "laptop", Role: config.KindNode, Providers: e.StatusProviders,
	}, "laptop", store)
	h.links["laptop"] = &link{kind: config.KindNode, tr: statusHandlerTransport(handler)}

	entry, ok := h.fetchStatus(context.Background(), "laptop")
	if !ok {
		t.Fatal("fetchStatus rejected OpenDesign-only node status")
	}
	accts := h.accountsForEntry("laptop", entry, now)
	if len(accts) != 1 || accts[0].AccountID != "laptop/open-design" || !accts[0].IsOpenDesign || !accts[0].Usable {
		t.Fatalf("OpenDesign-only node accounts = %+v; want one usable laptop/open-design", accts)
	}

	h.Rnd = func() float64 { return 0 }
	p, ok := h.selectNode(context.Background(), "", "sess-od-only", "conv-od-only")
	if !ok {
		t.Fatal("selectNode refused with a usable OpenDesign-only node")
	}
	if p.Node != "laptop" || p.Account != "laptop/open-design" || p.Provider != "open-design" ||
		p.Rule != placementRuleOpenDesign || p.Branch != placementBranchOpenDesign {
		t.Fatalf("placement = %+v; want laptop/open-design on the 90/10 OpenDesign branch", p)
	}
}

func TestHubOpenDesignOnlySelfAccountUsable(t *testing.T) {
	e, _ := openDesignOnlyEdge(t, "hub-a")
	h := NewHub(e, nil, 0.15, func(context.Context) (health.Status, bool) {
		return health.Status{}, false
	}, 0.90, nil)
	h.ID = "hub-a"
	h.KeyID = "hub-a"
	h.Rnd = func() float64 { return 0 }

	entry, ok := h.entryOf(context.Background(), "")
	if !ok {
		t.Fatal("hub self entry unavailable despite a configured OpenDesign provider")
	}
	if len(entry.providers) != 1 || entry.providers[0].Name != "open-design" || !entry.providers[0].Usable {
		t.Fatalf("hub self providers = %+v; want one usable open-design provider", entry.providers)
	}
	accts := h.accountsForEntry("", entry, time.Now())
	if len(accts) != 1 || accts[0].AccountID != "hub-a/open-design" || !accts[0].IsOpenDesign || !accts[0].Usable {
		t.Fatalf("hub self accounts = %+v; want one usable hub-a/open-design", accts)
	}

	p, ok := h.selectNode(context.Background(), "", "sess-hub-od", "conv-hub-od")
	if !ok {
		t.Fatal("selectNode refused with a usable hub self OpenDesign account")
	}
	if p.Account != "hub-a/open-design" || p.Provider != "open-design" || p.Rule != placementRuleOpenDesign {
		t.Fatalf("hub self placement = %+v; want hub-a/open-design on the 90/10 rule", p)
	}
}
