package relay

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/compact"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

type mpLaptopRig struct {
	hub      *hubRig
	nodeEdge *edge.Edge
	router   *NodeRouter
	od       *recUpstream
	oc       *recUpstream
	sess     interface{ Close() error }
}

func newMPLaptopRig(t *testing.T, hubPct, hubHeadroom float64, rnd func() float64) *mpLaptopRig {
	t.Helper()
	return newMPLaptopRigWithCompactor(t, hubPct, hubHeadroom, rnd, nil)
}

func newMPLaptopRigWithCompactor(t *testing.T, hubPct, hubHeadroom float64, rnd func() float64, comp *compact.Manager) *mpLaptopRig {
	t.Helper()
	od := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	dir := t.TempDir()
	odKey := writeProviderKey(t, dir, "od.key", "sk-test-od-key")
	ocKey := writeProviderKey(t, dir, "oc.key", "sk-test-oc-key")
	e := testProviderEdge(t, "laptop", []config.Provider{
		{
			Name: "open-design", BaseURL: od.srv.URL, SessionHeader: "X-Opencode-Session",
			RequestEncoding: "none", AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: odKey, Model: "od-model",
		},
		{
			Name: "opencode-go", BaseURL: oc.srv.URL, PathPrefix: "/inference/go/openai",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: ocKey, Model: "oc-model",
		},
	})
	a := newHubRig(t, "hub-a", hubPct, hubHeadroom, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
	}, comp)
	a.hub.Rnd = rnd
	now := time.Now()
	status := providerStatusHandler("laptop", config.KindNode, "laptop-key", 0.5, 0.5, []providerStatusEntry{
		{Name: "open-design", Usable: false, WeeklyFull: true, Reason: "weekly_full", MonthlyPct: 0, ResetAt: now.Add(3 * 24 * time.Hour)},
		{Name: "opencode-go", Usable: true, Headroom: 0.8, MonthlyPct: 0.01, ResetAt: now.Add(30 * 24 * time.Hour)},
	})
	router := NewNodeRouter("laptop", []*HubLink{{ID: "hub-a", Addr: a.addr, Token: "la", Fingerprint: a.fp}}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.5, 0.5), true })
	router.SessionHeader = "X-Opencode-Session"
	router.Rnd = func() float64 { return 0 }
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, _, err := Join(ctx, a.addr, a.fp, "hub-a", HelloInfo{
		ID: "laptop", Token: "la", Role: config.KindNode, KeyID: "laptop",
		ClusterID: testCluster, SaltFP: SaltFingerprint(testSalt + ":laptop"),
		AccountFP: e.AccountFingerprint(),
	})
	if err != nil {
		t.Fatalf("join laptop: %v", err)
	}
	router.SetLink("hub-a", sess, true)
	mux := http.NewServeMux()
	mux.Handle("/status", edge.WrapProviderControlStatus(status, e))
	mux.Handle("/", e)
	go func() { _ = sess.Serve(mux) }()
	e.SetForwarder(router)
	t.Cleanup(func() { _ = sess.Close() })
	return &mpLaptopRig{hub: a, nodeEdge: e, router: router, od: od, oc: oc, sess: sess}
}

func (r *mpLaptopRig) do(session, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Opencode-Session", session)
	rec := httptest.NewRecorder()
	r.nodeEdge.ServeHTTP(rec, req)
	return rec
}

// TestProviderHintServeLocalRuntimeAndStickiness drives a real multi-provider
// laptop node through a hub: selecting laptop/opencode-go while OpenDesign is
// usable serves only OpenCode with its own key/model; later turns stay on that
// provider account; selecting laptop/open-design serves only OpenDesign.
func TestProviderHintServeLocalRuntimeAndStickiness(t *testing.T) {
	logs := captureLog(t)
	r := newMPLaptopRig(t, 0.99, 0.90, func() float64 { return 0.95 })
	calls := 0
	r.hub.hub.Rnd = func() float64 {
		calls++
		if calls%2 == 1 {
			return 0.95 // take the 10% non-OpenDesign branch
		}
		return 0 // and pick the heaviest non-OpenDesign account
	}
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	rec := r.do("sess-hint-oc", body)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("opencode hint response = %d %q", rec.Code, rec.Body.String())
	}
	if r.od.count() != 0 || r.oc.count() != 1 {
		t.Fatalf("hinted opencode = od:%d oc:%d; want 0/1", r.od.count(), r.oc.count())
	}
	got := r.oc.requests()[0]
	if got.auth != "Bearer sk-test-oc-key" || got.path != "/inference/go/openai/v1/chat/completions" {
		t.Fatalf("opencode request = %s %s", got.path, got.auth)
	}
	if !strings.Contains(string(got.body), `"model":"oc-model"`) {
		t.Fatalf("opencode model rewrite missing: %s", got.body)
	}
	if got.header.Get(edge.HeaderProviderHint) != "" || headerHasPrefix(got.header, "X-Fluffle-") {
		t.Fatalf("internal headers leaked upstream: %v", got.header)
	}
	if headerHasPrefix(rec.Header(), "X-Fluffle-") {
		t.Fatalf("client saw internal headers: %v", rec.Header())
	}
	r.hub.hub.mu.Lock()
	aff := r.hub.hub.affinity["sess-hint-oc"]
	r.hub.hub.mu.Unlock()
	if aff != "laptop/opencode-go" {
		t.Fatalf("hub affinity = %q; want laptop/opencode-go", aff)
	}
	routerRec, _ := r.router.snapshot("sess-hint-oc")
	if routerRec.ServingKey != "laptop/opencode-go" {
		t.Fatalf("node router serving account = %q", routerRec.ServingKey)
	}

	// Later turn sticks to the selected provider account without OpenDesign.
	body2 := `{"model":"client-model","messages":[{"role":"user","content":"more"}]}`
	rec = r.do("sess-hint-oc", body2)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("second opencode turn = %d %q", rec.Code, rec.Body.String())
	}
	if r.od.count() != 0 || r.oc.count() != 2 {
		t.Fatalf("second turn accounts = od:%d oc:%d; want 0/2", r.od.count(), r.oc.count())
	}

	// A new session in the 90% branch selects laptop/open-design and is served
	// by the OpenDesign upstream only, with its own key and model.
	r.hub.hub.Rnd = func() float64 { return 0 }
	rec = r.do("sess-hint-od", body)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("open-design hint response = %d %q", rec.Code, rec.Body.String())
	}
	if r.od.count() != 1 || r.oc.count() != 2 {
		t.Fatalf("hinted open-design = od:%d oc:%d; want 1/2", r.od.count(), r.oc.count())
	}
	odReq := r.od.requests()[0]
	if odReq.auth != "Bearer sk-test-od-key" || odReq.path != "/v1/chat/completions" {
		t.Fatalf("open-design request = %s %s", odReq.path, odReq.auth)
	}
	if !strings.Contains(string(odReq.body), `"model":"od-model"`) {
		t.Fatalf("open-design model rewrite missing: %s", odReq.body)
	}
	if odReq.header.Get(edge.HeaderProviderHint) != "" {
		t.Fatal("provider hint leaked to open-design upstream")
	}
	r.hub.hub.mu.Lock()
	affOD := r.hub.hub.affinity["sess-hint-od"]
	r.hub.hub.mu.Unlock()
	if affOD != "laptop/open-design" {
		t.Fatalf("hub affinity for od session = %q", affOD)
	}
	ps := r.hub.hub.PlacementStatus()
	if ps == nil || ps.Rule != placementRuleOpenDesign || ps.Branch != "open-design" || ps.ProviderAccount != "laptop/open-design" || ps.ProviderHint != "open-design" {
		t.Fatalf("hub placement status = %+v", ps)
	}
	for _, want := range []string{"rule=time-share", "provider=opencode-go", "hint=opencode-go", "provider=open-design", "hint=open-design"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("logs missing %q: %s", want, logs.String())
		}
	}
	for _, secret := range []string{"sk-test-od-key", "sk-test-oc-key"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("logs leaked %q", secret)
		}
	}
}

// TestHubDispatchesProviderHintToPeerNodeAndKeepsAccount covers hub->peer node
// provider hint dispatch and keeps the selected provider account across turns.
func TestHubDispatchesProviderHintToPeerNodeAndKeepsAccount(t *testing.T) {
	_ = captureLog(t)
	od := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	dir := t.TempDir()
	odKey := writeProviderKey(t, dir, "od.key", "sk-test-od-key")
	ocKey := writeProviderKey(t, dir, "oc.key", "sk-test-oc-key")
	laptopEdge := testProviderEdge(t, "laptop", []config.Provider{
		{
			Name: "open-design", BaseURL: od.srv.URL, SessionHeader: "X-Opencode-Session",
			RequestEncoding: "none", AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: odKey, Model: "od-model",
		},
		{
			Name: "opencode-go", BaseURL: oc.srv.URL, PathPrefix: "/inference/go/openai",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: ocKey, Model: "oc-model",
		},
	})
	a := newHubRig(t, "hub-a", 0.99, 0.90, []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
		{ID: "node-c", Kind: config.KindNode, Token: "nca"},
	}, nil)
	calls := 0
	a.hub.Rnd = func() float64 {
		calls++
		if calls%2 == 1 {
			return 0.95
		}
		return 0
	}
	now := time.Now()
	laptopStatus := providerStatusHandler("laptop", config.KindNode, "laptop-key", 0.5, 0.5, []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: now.Add(5 * 24 * time.Hour)},
		{Name: "opencode-go", Usable: true, Headroom: 0.8, MonthlyPct: 0.01, ResetAt: now.Add(30 * 24 * time.Hour)},
	})
	laptopSess, _, err := Join(context.Background(), a.addr, a.fp, "hub-a", HelloInfo{
		ID: "laptop", Token: "la", Role: config.KindNode, KeyID: "laptop",
		ClusterID: testCluster, SaltFP: SaltFingerprint(testSalt + ":laptop"),
		AccountFP: laptopEdge.AccountFingerprint(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer laptopSess.Close()
	mux := http.NewServeMux()
	mux.Handle("/status", edge.WrapProviderControlStatus(laptopStatus, laptopEdge))
	mux.Handle("/", laptopEdge)
	go func() { _ = laptopSess.Serve(mux) }()

	// node-c is a legacy entry node with its own router; its own upstream is
	// never used because the hub places the session on laptop/opencode-go.
	nodeC := newNodeRig(t, "node-c", 0.99, 0.01, hubConn{a, "nca"})
	body := `{"model":"client-model","messages":[{"role":"user","content":"` + strings.Repeat("x", 2000) + `"}]}`
	rec := nodeC.do("sess-peer-oc", body)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("peer node hinted response = %d %q", rec.Code, rec.Body.String())
	}
	if od.count() != 0 || oc.count() != 1 {
		t.Fatalf("peer node dispatch = od:%d oc:%d; want 0/1", od.count(), oc.count())
	}
	got := oc.requests()[0]
	if got.auth != "Bearer sk-test-oc-key" || !strings.Contains(string(got.body), `"model":"oc-model"`) {
		t.Fatalf("dispatched opencode request = %s %s", got.auth, got.body)
	}
	routerRec, _ := nodeC.router.snapshot("sess-peer-oc")
	if routerRec.ServingKey != "laptop/opencode-go" {
		t.Fatalf("entry router serving key = %q; want laptop/opencode-go", routerRec.ServingKey)
	}

	// Second turn with a much smaller (compacted) body: the entry sends the
	// provider account hint; the hub forwards to the same provider account with
	// the provider hint, so compaction does not change the account.
	rec = nodeC.do("sess-peer-oc", `{"model":"client-model","messages":[{"role":"user","content":"again"}]}`)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("second peer node response = %d %q", rec.Code, rec.Body.String())
	}
	if od.count() != 0 || oc.count() != 2 {
		t.Fatalf("second peer node dispatch = od:%d oc:%d; want 0/2", od.count(), oc.count())
	}
	a.hub.mu.Lock()
	aff := a.hub.affinity["sess-peer-oc"]
	a.hub.mu.Unlock()
	if aff != "laptop/opencode-go" {
		t.Fatalf("hub affinity = %q; want laptop/opencode-go", aff)
	}
	select {
	case auth := <-nodeC.up.auth:
		t.Fatalf("node-c upstream was used unexpectedly: %q", auth)
	default:
	}
}

// TestHubOwnEdgeProviderHint verifies a hub placing a session on its own
// provider account serves that provider through its own edge, not its local
// priority chain.
func TestHubOwnEdgeProviderHint(t *testing.T) {
	logs := captureLog(t)
	od := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	dir := t.TempDir()
	odKey := writeProviderKey(t, dir, "od.key", "sk-hub-od-key")
	ocKey := writeProviderKey(t, dir, "oc.key", "sk-hub-oc-key")
	hubEdge := testProviderEdge(t, "hub-own", []config.Provider{
		{
			Name: "open-design", BaseURL: od.srv.URL, SessionHeader: "X-Opencode-Session",
			RequestEncoding: "none", AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: odKey, Model: "od-model",
		},
		{
			Name: "opencode-go", BaseURL: oc.srv.URL, PathPrefix: "/inference/go/openai",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: ocKey, Model: "oc-model",
		},
	})
	a := newHubRig(t, "hub-own", 0.99, 0.90, []config.Peer{
		{ID: "node-c", Kind: config.KindNode, Token: "nc"},
	}, nil)
	a.hub.edge = hubEdge
	a.hub.mu.Lock()
	a.hub.cached["node-c"] = statusEntry{
		s: statusAt(0.99, 0.01), key: "node-c", role: config.KindNode, serveLocal: true, at: time.Now(),
	}
	a.hub.mu.Unlock()
	calls := 0
	a.hub.Rnd = func() float64 {
		calls++
		if calls == 1 {
			return 0.95 // non-OpenDesign 10% branch
		}
		return 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, _, err := Join(ctx, a.addr, a.fp, "hub-own", HelloInfo{
		ID: "node-c", Token: "nc", Role: config.KindNode, KeyID: "node-c",
		ClusterID: testCluster, SaltFP: SaltFingerprint(testSalt + ":node-c"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	req, _ := http.NewRequest(http.MethodPost, "http://hub-own/v1/chat/completions",
		strings.NewReader(`{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("X-Opencode-Session", "sess-hub-own")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `{"provider":"opencode-go"}` {
		t.Fatalf("hub own edge response = %d %q", resp.StatusCode, body)
	}
	if od.count() != 0 || oc.count() != 1 {
		t.Fatalf("hub own edge dispatch = od:%d oc:%d; want 0/1", od.count(), oc.count())
	}
	got := oc.requests()[0]
	if got.auth != "Bearer sk-hub-oc-key" || !strings.Contains(string(got.body), `"model":"oc-model"`) {
		t.Fatalf("hub own opencode request = %s %s", got.auth, got.body)
	}
	for _, want := range []string{"hub-own/opencode-go", "provider=opencode-go", "hint=opencode-go", "rule=time-share"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("logs missing %q: %s", want, logs.String())
		}
	}
}

// TestHubDispatchesProviderHintToPeerHub covers hub->peer hub dispatch with a
// provider hint: the terminal peer hub serves exactly the hinted provider.
func TestHubDispatchesProviderHintToPeerHub(t *testing.T) {
	logs := captureLog(t)
	od := newRecUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	oc := newRecUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	dir := t.TempDir()
	odKey := writeProviderKey(t, dir, "od.key", "sk-b-od-key")
	ocKey := writeProviderKey(t, dir, "oc.key", "sk-b-oc-key")
	bEdge := testProviderEdge(t, "hub-b", []config.Provider{
		{
			Name: "open-design", BaseURL: od.srv.URL, SessionHeader: "X-Opencode-Session",
			RequestEncoding: "none", AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: odKey, Model: "od-model",
		},
		{
			Name: "opencode-go", BaseURL: oc.srv.URL, PathPrefix: "/inference/go/openai",
			SessionHeader: "X-Opencode-Session", RequestEncoding: "none",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
			KeyFile: ocKey, Model: "oc-model",
		},
	})
	a, b := newTwoHubs(t,
		[]config.Peer{{ID: "node-c", Kind: config.KindNode, Token: "nc"}},
		nil, nil, nil, 0.99, 0.50,
	)
	b.hub.edge = bEdge
	now := time.Now()
	b.hub.Status = providerStatusHandler("hub-b", config.KindHub, "hub-b-key", 0.5, 0.5, []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: now.Add(5 * 24 * time.Hour)},
		{Name: "opencode-go", Usable: true, Headroom: 0.8, MonthlyPct: 0.01, ResetAt: now.Add(30 * 24 * time.Hour)},
	})
	// Cache the fake entry node so it is known unusable without a status fetch.
	a.hub.mu.Lock()
	a.hub.cached["node-c"] = statusEntry{
		s:   health.Status{MonthlyPct: 0.99, ResetAt: now.Add(5 * 24 * time.Hour), Headroom: 0.01, At: now},
		key: "node-c", role: config.KindNode, serveLocal: true, at: time.Now(),
	}
	a.hub.mu.Unlock()
	calls := 0
	a.hub.Rnd = func() float64 {
		calls++
		if calls == 1 {
			return 0.95
		}
		return 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, _, err := Join(ctx, a.addr, a.fp, "hub-a", HelloInfo{
		ID: "node-c", Token: "nc", Role: config.KindNode, KeyID: "node-c",
		ClusterID: testCluster, SaltFP: SaltFingerprint(testSalt + ":node-c"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	req, _ := http.NewRequest(http.MethodPost, "http://hub-a/v1/chat/completions",
		strings.NewReader(`{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("X-Opencode-Session", "sess-peer-hub")
	resp, err := sess.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != `{"provider":"opencode-go"}` {
		t.Fatalf("peer hub response = %d %q", resp.StatusCode, body)
	}
	if od.count() != 0 || oc.count() != 1 {
		t.Fatalf("peer hub dispatch = od:%d oc:%d; want 0/1", od.count(), oc.count())
	}
	got := oc.requests()[0]
	if got.auth != "Bearer sk-b-oc-key" || !strings.Contains(string(got.body), `"model":"oc-model"`) {
		t.Fatalf("peer hub opencode request = %s %s", got.auth, got.body)
	}
	if got.header.Get(edge.HeaderProviderHint) != "" {
		t.Fatal("provider hint leaked upstream on peer hub")
	}
	a.hub.mu.Lock()
	aff := a.hub.affinity["sess-peer-hub"]
	a.hub.mu.Unlock()
	if aff != "hub-b/opencode-go" {
		t.Fatalf("hub affinity = %q; want hub-b/opencode-go", aff)
	}
	for _, want := range []string{"hub-b/opencode-go", "provider=opencode-go", "hint=opencode-go"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("logs missing %q: %s", want, logs.String())
		}
	}
}

// Ensure unused import guards compile when helper edits change imports.
var _ = time.Now
var _ = captureLog
