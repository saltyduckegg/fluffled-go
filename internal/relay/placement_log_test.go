package relay

import (
	"context"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

func intPtr(v int) *int           { return &v }
func floatPtr(v float64) *float64 { return &v }
func stringPtr(v string) *string  { return &v }
func boolPtr(v bool) *bool        { return &v }

// placementTestNode builds one candidate with the metrics the hub reports.
func placementTestNode(name string, month int, reset string, pace, headroom float64, usable bool, reason string) placementNode {
	return placementNode{
		ID:       name,
		Month:    intPtr(month),
		Reset:    stringPtr(reset),
		Pace:     floatPtr(pace),
		Headroom: floatPtr(headroom),
		Usable:   boolPtr(usable),
		Reason:   reason,
	}
}

// placementResponse is a stub hub response carrying one placement summary.
func placementResponse(status int, servedBy string, s placementSummary) *http.Response {
	h := http.Header{}
	if servedBy != "" {
		h.Set(edge.HeaderServedBy, servedBy)
	}
	h.Set(edge.HeaderPlacement, s.encode())
	return &http.Response{
		StatusCode: status,
		Header:     h,
		Body:       io.NopCloser(strings.NewReader("ok")),
	}
}

func headerHasPrefix(h http.Header, prefix string) bool {
	for k := range h {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	return false
}

// A first placement is printed once on the entry node with every candidate's
// metrics, the selected node and the selection reason.
func TestEntryLogsFirstPlacementFromHub(t *testing.T) {
	buf := captureLog(t)
	a, b := newTwoHubs(t,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}, {ID: "node-c", Kind: config.KindNode, Token: "nca"}},
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "lb"}, {ID: "node-c", Kind: config.KindNode, Token: "ncb"}},
		nil, nil, 0.10, 0.80,
	)
	laptop := newNodeRig(t, "laptop", 0.5, 0.5, hubConn{a, "la"}, hubConn{b, "lb"})
	a.hub.Rnd = func() float64 { return 0 }
	b.hub.Rnd = func() float64 { return 0 }
	nodeC := newNodeRig(t, "node-c", 0.01, 0.99, hubConn{a, "nca"}, hubConn{b, "ncb"})
	_ = nodeC
	laptop.router.Rnd = func() float64 { return 0.5 } // owner hub-a

	const session = "ses_db15412d1ffeOT7dpbfA0maTGb"
	const sentinel = "BODY-SENTINEL-MUST-NOT-BE-LOGGED"
	rec := laptop.do(session, `{"model":"m","messages":[{"role":"user","content":"`+sentinel+`"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if headerHasPrefix(rec.Header(), "X-Fluffle-") {
		t.Fatalf("client saw internal headers: %v", rec.Header())
	}

	logs := buf.String()
	if n := strings.Count(logs, "router: place session="+session); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, logs)
	}
	for _, want := range []string{
		"router: place session=" + session + " owner=hub-a candidates=[",
		"node-c month=1% reset=",
		"headroom=0.99 usable=true",
		"selected=node-c month=1% reset=",
		"reason=weighted pace",
		"router: session=" + session + " starts on owner hub \"hub-a\"",
		"router: session=" + session + " laptop -> hub-a -> node-c answered 200",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("log = %q; missing %q", logs, want)
		}
	}
	if strings.Contains(logs, sentinel) {
		t.Fatalf("log contains the request body: %q", logs)
	}
	var placeLine string
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "router: place session="+session) {
			placeLine = line
		}
	}
	if placeLine == "" || strings.Contains(placeLine, "pace=0.0000") {
		t.Fatalf("placement line = %q; want the candidates' and selected node's real pace", placeLine)
	}
	// The selected node's pace is its own, not the hub's or a default: compare
	// it with the same node's candidate row.
	paceOf := func(seg string) string {
		i := strings.Index(seg, "pace=")
		if i < 0 {
			return ""
		}
		rest := seg[i+len("pace="):]
		if j := strings.IndexAny(rest, " ]"); j >= 0 {
			return rest[:j]
		}
		return rest
	}
	candAt := strings.Index(placeLine, "node-c month=")
	selAt := strings.Index(placeLine, "selected=node-c")
	if candAt < 0 || selAt < 0 {
		t.Fatalf("placement line = %q; want a node-c candidate and a selected node-c", placeLine)
	}
	candPace := paceOf(placeLine[candAt:])
	selPace := paceOf(placeLine[selAt:])
	if candPace == "" || selPace != candPace {
		t.Fatalf("selected pace = %q; want the candidate node-c's own pace %q", selPace, candPace)
	}
}

// When the hub's draw picks the entry node, the entry logs the local placement
// and serves the request itself with its own key, exactly once.
func TestEntryServesLocalPlacementEndToEnd(t *testing.T) {
	buf := captureLog(t)
	a := newHubRig(t, "hub-a", 0.50, 0.10, []config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}}, nil)
	a.hub.Rnd = func() float64 { return 0 }
	laptop := newNodeRig(t, "laptop", 0.01, 0.99, hubConn{a, "la"})
	laptop.router.Rnd = func() float64 { return 0 }

	const session = "ses_local_0011223344"
	rec := laptop.do(session, `{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := <-laptop.up.auth; got != "Bearer laptop-key" {
		t.Fatalf("local upstream saw %q; want the entry node's key", got)
	}

	logs := buf.String()
	if n := strings.Count(logs, "router: place session="+session); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, logs)
	}
	for _, want := range []string{
		"owner=hub-a",
		"selected=laptop month=1%",
		"reason=source node; serving locally",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("log = %q; missing %q", logs, want)
		}
	}
}

// The hub's serve-local 409 carries the same summary so the entry can print the
// placement it made instead of only the generic hop line.
func TestHubServeLocalCarriesPlacementSummary(t *testing.T) {
	now := time.Now()
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()

	sess := &tunnel.Session{}
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.99, 0.01),
		Rnd:       func() float64 { return 0 },
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"laptop": {s: statusAt(0.05, 0.90), serveLocal: true, at: now},
		},
		priority:  []string{"laptop"},
		bySession: map[*tunnel.Session]string{sess: "laptop"},
		edge:      newEdge(t, "hub", up.srv.URL),
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "s")
	req.Header.Set(edge.HeaderWantPlacement, "1")
	rec := httptest.NewRecorder()

	h.route(rec, req, sess)

	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d; want 409", rec.Code)
	}
	summary, ok := decodePlacement(rec.Header().Get(edge.HeaderPlacement))
	if !ok {
		t.Fatalf("placement header = %q; want a summary", rec.Header().Get(edge.HeaderPlacement))
	}
	if summary.Kind != placementKindLocal || summary.Selected.ID != "laptop" || summary.Reason != "source node; serving locally" {
		t.Fatalf("summary = %+v; want a local placement on laptop", summary)
	}
	if len(summary.Candidates) == 0 {
		t.Fatalf("summary has no candidates: %+v", summary)
	}
}

// A serve-local answer with a summary prints one placement line with the
// selected entry node; an old hub without the summary keeps today's line.
func TestEntryLogsServeLocalPlacement(t *testing.T) {
	local := statusAt(0.05, 0.90)
	summary := placementSummary{
		Owner: "hub",
		Kind:  placementKindLocal,
		Candidates: []placementNode{
			placementTestNode("laptop", 5, "2027-01-01", 0.05, 0.90, true, ""),
		},
		Selected: placementTestNode("laptop", 5, "2027-01-01", 0.05, 0.90, true, ""),
		Reason:   "source node; serving locally",
	}

	newRouter := func(resp *http.Response) *NodeRouter {
		link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return resp, nil
		})}
		r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
			func(context.Context) (health.Status, bool) { return local, true })
		r.SessionHeader = "X-Opencode-Session"
		r.sessions["s"] = &sessionRecord{OwnerHub: "hub", HomeHub: "hub", Boot: r.boot, Epoch: 1}
		return r
	}
	newReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", "s")
		return req
	}

	t.Run("new hub", func(t *testing.T) {
		buf := captureLog(t)
		resp := placementResponse(http.StatusConflict, "", summary)
		resp.Header.Set(edge.HeaderServeLocal, "1")
		r := newRouter(resp)
		if r.Forward(httptest.NewRecorder(), newReq(), []byte(`{}`), "hub") {
			t.Fatal("Forward handled a serve-local response")
		}
		logs := buf.String()
		if !strings.Contains(logs, "router: place session=s owner=hub candidates=[laptop month=5%") {
			t.Fatalf("log = %q; want a local placement line", logs)
		}
		if !strings.Contains(logs, "selected=laptop month=5%") || !strings.Contains(logs, "reason=source node; serving locally") {
			t.Fatalf("log = %q; want the selected entry node and its reason", logs)
		}
		if n := strings.Count(logs, "serving locally"); n != 1 {
			t.Fatalf("serving locally lines = %d; want only the placement line: %q", n, logs)
		}
	})

	t.Run("old hub", func(t *testing.T) {
		buf := captureLog(t)
		resp := &http.Response{
			StatusCode: http.StatusConflict,
			Header:     http.Header{edge.HeaderServeLocal: []string{"1"}},
			Body:       io.NopCloser(strings.NewReader("local")),
		}
		r := newRouter(resp)
		if r.Forward(httptest.NewRecorder(), newReq(), []byte(`{}`), "hub") {
			t.Fatal("Forward handled a serve-local response")
		}
		logs := buf.String()
		if strings.Contains(logs, "router: place") {
			t.Fatalf("log = %q; an old hub produced a placement line", logs)
		}
		if !strings.Contains(logs, "router: session=s hub placed this node; serving locally") {
			t.Fatalf("log = %q; want the old hub's line", logs)
		}
	})
}

// A moved session's placement summary names both accounts and both paces.
func TestHubMoveCarriesPlacementSummary(t *testing.T) {
	buf := captureLog(t)
	var compactions int32
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()

	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.90),
		Rnd:       func() float64 { return 0 },
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"laptop": {s: statusAt(0.80, 0.10), at: now},
			"node-c": {s: statusAt(0.10, 0.90), at: now},
		},
		priority: []string{"laptop", "node-c"},
		links: map[string]*link{"node-c": {kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
		})}},
		edge:      newEdge(t, "hub", up.srv.URL),
		compactor: countingCompactor(t, &compactions),
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s")
	req.Header.Set(edge.HeaderWantPlacement, "1")
	rec := httptest.NewRecorder()

	h.placeMoved(rec, req, "s", "c", summaryBody(), "laptop", "laptop", true, -1)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 (%s)", rec.Code, buf.String())
	}

	summary, ok := decodePlacement(rec.Header().Get(edge.HeaderPlacement))
	if !ok {
		t.Fatalf("placement header = %q; want a summary", rec.Header().Get(edge.HeaderPlacement))
	}
	if summary.Kind != placementKindMove {
		t.Fatalf("kind = %q; want move", summary.Kind)
	}
	if summary.Old != "laptop" || summary.New != "node-c" {
		t.Fatalf("move = %s -> %s; want laptop -> node-c", summary.Old, summary.New)
	}
	if summary.OldPace == nil || summary.NewPace == nil {
		t.Fatalf("paces = %v/%v; want both", summary.OldPace, summary.NewPace)
	}
	if summary.MoveReason != "serving account moved" {
		t.Fatalf("move reason = %q; want serving account moved", summary.MoveReason)
	}
	if summary.Selected.ID != "node-c" || summary.Selected.Month == nil {
		t.Fatalf("selected = %+v; want node-c's metrics", summary.Selected)
	}
}

func summaryBody() []byte {
	return []byte(`{"model":"m","messages":[` +
		`{"role":"user","content":"a"},{"role":"user","content":"b"},` +
		`{"role":"user","content":"c"},{"role":"user","content":"d"},` +
		`{"role":"user","content":"e"},{"role":"user","content":"f"}]}`)
}

// A refused fallback wrote no response from the peer, so it must not carry the
// failed peer's placement summary on its 503.
func TestRefusedFallbackCarriesNoPlacement(t *testing.T) {
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		edge:      newEdge(t, "hub", up.srv.URL),
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.50),
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{"peer": {s: statusAt(0.10, 0.90), at: time.Now()}},
		links: map[string]*link{"peer": {kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, io.ErrUnexpectedEOF
		})}},
	}
	intended := &placementSummary{
		Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0500",
		Candidates: []placementNode{placementTestNode("peer", 90, "2027-01-01", 0.10, 0.10, true, "")},
		Selected:   placementTestNode("peer", 90, "2027-01-01", 0.10, 0.10, true, ""),
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s")
	req.Header.Set(edge.HeaderWantPlacement, "1")
	rec := httptest.NewRecorder()

	h.serveTarget(rec, req, "s", "c", summaryBody(), "peer", false, true, statusEntry{}, false, "", -1, intended)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want the refused fallback 503", rec.Code)
	}
	if got := rec.Header().Get(edge.HeaderPlacement); got != "" {
		t.Fatalf("refused fallback carried placement %q", got)
	}
}

// A peer that fails after selection is a fallback to the hub; the summary must
// name the hub that served, never the failed peer.
func TestHubFallbackCarriesPlacementSummary(t *testing.T) {
	var compactions int32
	up := newUpstream(http.StatusOK)
	defer up.srv.Close()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		edge:      newEdge(t, "hub", up.srv.URL),
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.50),
		compactor: countingCompactor(t, &compactions),
		affinity:  map[string]string{},
		cached:    map[string]statusEntry{"peer": {s: statusAt(0.10, 0.90), at: time.Now()}},
		links: map[string]*link{"peer": {kind: config.KindNode, tr: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, io.ErrUnexpectedEOF
		})}},
	}
	intended := &placementSummary{
		Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0500",
		Candidates: []placementNode{placementTestNode("peer", 90, "2027-01-01", 0.10, 0.10, true, "")},
		Selected:   placementTestNode("peer", 90, "2027-01-01", 0.10, 0.10, true, ""),
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", "s")
	req.Header.Set(edge.HeaderWantPlacement, "1")
	rec := httptest.NewRecorder()

	h.serveTarget(rec, req, "s", "c", summaryBody(), "peer", true, false, statusEntry{}, false, "", -1, intended)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}
	summary, ok := decodePlacement(rec.Header().Get(edge.HeaderPlacement))
	if !ok {
		t.Fatalf("placement header = %q; want a summary", rec.Header().Get(edge.HeaderPlacement))
	}
	if summary.Kind != placementKindFallback || summary.New != "hub" || summary.Selected.ID != "hub" {
		t.Fatalf("summary = %+v; want the hub as the fallback that served", summary)
	}
	if summary.Old != "peer" || summary.OldPace == nil || summary.NewPace == nil {
		t.Fatalf("summary old/new = %q/%q paces = %v/%v; want peer -> hub", summary.Old, summary.New, summary.OldPace, summary.NewPace)
	}
	if summary.MoveReason != "peer unreachable" {
		t.Fatalf("move reason = %q; want peer unreachable", summary.MoveReason)
	}
	foundHub := false
	for _, c := range summary.Candidates {
		if c.ID == "hub" {
			foundHub = true
		}
	}
	if !foundHub {
		t.Fatalf("candidates = %+v; want the serving hub listed", summary.Candidates)
	}
}

// A compaction move from the entry keeps its compacted line and adds exactly
// one placement line; the next turn repeats neither.
func TestEntryLogsCompactionMoveOnce(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return placementResponse(http.StatusOK, "node-c", placementSummary{
			Owner: "hub-a", Kind: placementKindMove, Reason: "weighted pace 0.1000 weight=0.2000 share=100%",
			Candidates: []placementNode{
				placementTestNode("hub-a", 10, "2027-01-01", 0.1000, 0.90, true, ""),
				placementTestNode("node-c", 42, "2026-12-20", 0.1000, 0.95, true, ""),
			},
			Selected:   placementTestNode("node-c", 42, "2026-12-20", 0.1000, 0.95, true, ""),
			Old:        "unknown",
			New:        "node-c",
			NewPace:    floatPtr(0.1000),
			MoveReason: "serving account moved",
		}), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.99, 0.01), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.Cache.Put("laptop", statusAt(0.99, 0.01))
	r.Cache.Put("hub-a", statusAt(0.10, 0.90))

	const key = "ses_compaction_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "", ServingKey: "laptop", Served: map[string]string{key: "laptop"},
		ServedOrder: []string{key}, Boot: r.boot, Epoch: 1, LastSeen: now,
	})
	r.mu.Lock()
	r.lastTokens[key] = 1000
	r.mu.Unlock()

	if owner, moved, blocked := r.Target(key, key, 100, false); owner != "hub-a" || !moved || blocked {
		t.Fatalf("Target = %q moved=%v blocked=%v; want hub-a, moved", owner, moved, blocked)
	}
	newReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", key)
		return req
	}
	if !r.Forward(httptest.NewRecorder(), newReq(), []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the request")
	}
	if !r.Forward(httptest.NewRecorder(), newReq(), []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the sticky request")
	}

	logs := buf.String()
	if !strings.Contains(logs, "router: session="+key+" compacted, moves to hub \"hub-a\"") {
		t.Fatalf("log = %q; missing the compaction line", logs)
	}
	for _, want := range []string{
		"router: place session=" + key + " owner=hub-a move laptop -> node-c",
		"old_pace=0.0000",
		"new_pace=0.1000",
		"reason=local key unusable; candidates=[",
		"selected=node-c month=42%",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("log = %q; missing %q", logs, want)
		}
	}
	if n := strings.Count(logs, "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, logs)
	}
	if n := strings.Count(logs, "answered"); n != 2 {
		t.Fatalf("answered lines = %d; want 2: %q", n, logs)
	}
}

// An owner failover prints the serving-node move with the entry's own reason,
// and the next sticky request adds no second placement.
func TestEntryLogsFailoverMoveOnce(t *testing.T) {
	buf := captureLog(t)
	linkA := &HubLink{ID: "hub-a", Healthy: false, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, io.ErrUnexpectedEOF
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodGet {
			return statusResponse(10, 0.90), nil
		}
		return placementResponse(http.StatusOK, "node-b", placementSummary{
			Owner: "hub-b", Kind: placementKindMove, Reason: "weighted pace 0.0500 weight=0.1000 share=100%",
			Candidates: []placementNode{
				placementTestNode("hub-b", 10, "2027-01-01", 0.0500, 0.90, true, ""),
				placementTestNode("node-b", 73, "2026-12-12", 0.0297, 0.27, true, ""),
			},
			Selected:   placementTestNode("node-b", 73, "2026-12-12", 0.0297, 0.27, true, ""),
			Old:        "unknown",
			New:        "node-b",
			NewPace:    floatPtr(0.0297),
			MoveReason: "serving account moved",
		}), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.50, 0.50), true })
	r.SessionHeader = "X-Opencode-Session"
	r.Rnd = func() float64 { return 0 }
	r.Cache.Put("hub-a", statusAt(0.80, 0.20))
	r.Cache.Put("hub-b", statusAt(0.10, 0.90))
	r.Cache.Put("node-c", statusAt(0.73, 0.27))

	const key = "ses_failover_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "hub-a", HomeHub: "hub-a", ServingKey: "node-c",
		Served: map[string]string{key: "node-c"}, ServedOrder: []string{key},
		Boot: r.boot, Epoch: 1, LastSeen: time.Now(),
	})
	if owner, _, blocked := r.Target(key, key, 100, false); owner != "hub-b" || blocked {
		t.Fatalf("Target = %q blocked=%v; want hub-b", owner, blocked)
	}
	newReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", key)
		return req
	}
	if !r.Forward(httptest.NewRecorder(), newReq(), []byte(`{}`), "hub-b") {
		t.Fatal("Forward did not handle the failover request")
	}
	if !r.Forward(httptest.NewRecorder(), newReq(), []byte(`{}`), "hub-b") {
		t.Fatal("Forward did not handle the sticky request")
	}

	logs := buf.String()
	if !strings.Contains(logs, "router: session="+key+" failed over \"hub-a\" -> \"hub-b\"") {
		t.Fatalf("log = %q; missing the owner failover line", logs)
	}
	for _, want := range []string{
		"router: place session=" + key + " owner=hub-b move node-c -> node-b",
		"old_pace=", "new_pace=0.0297",
		"reason=owner hub unreachable; candidates=[",
		"selected=node-b month=73%",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("log = %q; missing %q", logs, want)
		}
	}
	if n := strings.Count(logs, "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, logs)
	}
	if strings.Contains(logs, "old_pace=unknown") {
		t.Fatalf("log = %q; the old side's pace was not filled from the entry cache", logs)
	}
	if !strings.Contains(logs, "old_pace=0.02") {
		t.Fatalf("log = %q; want the old node's cached pace", logs)
	}
}

// A sticky session never repeats a placement, even when the hub repeats the
// same summary on every response.
func TestStickyTurnsDoNotRepeatPlacement(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0500 weight=0.1000 share=100%",
		Candidates: []placementNode{placementTestNode("node-c", 42, "2026-12-20", 0.0500, 0.95, true, "")},
		Selected:   placementTestNode("node-c", 42, "2026-12-20", 0.0500, 0.95, true, ""),
	}
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return placementResponse(http.StatusOK, "node-c", summary), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_sticky_0011223344"
	r.store(key, &sessionRecord{OwnerHub: "hub", HomeHub: "hub", Boot: r.boot, Epoch: 1})

	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", key)
		if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub") {
			t.Fatalf("Forward %d did not handle the request", i+1)
		}
	}
	logs := buf.String()
	if n := strings.Count(logs, "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, logs)
	}
	if n := strings.Count(logs, "answered"); n != 3 {
		t.Fatalf("answered lines = %d; want 3: %q", n, logs)
	}
}

// The candidate list carries each account's reason and never invents metrics
// for an account with no status; building it adds no status request.
func TestPlacementCandidatesCarryReasons(t *testing.T) {
	now := time.Now()
	statusCalls := 0
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status: func(context.Context) (health.Status, bool) {
			statusCalls++
			return statusAt(0.60, 0.97), true
		},
		Rnd:      func() float64 { return 0 },
		affinity: map[string]string{},
		cached: map[string]statusEntry{
			"laptop":     {s: statusAt(0.05, 0.90), at: now},
			"node-c":     {s: statusAt(0.42, 0.95), at: now},
			"node-dead":  {s: statusAt(0.10, 0.01), at: now},
			"node-drain": {s: statusAt(0.20, 0.90), draining: true, at: now},
		},
		priority: []string{"laptop", "node-c", "node-dead", "node-drain", "node-missing"},
	}
	p, ok := h.selectNode(context.Background(), "laptop", "ses_reasons_0011223344", "conv")
	if !ok || p.Node != "node-c" {
		t.Fatalf("placement = %q, %v; want node-c", p.Node, ok)
	}
	if statusCalls != 1 {
		t.Fatalf("status reads = %d; want only the hub's own", statusCalls)
	}
	byID := map[string]placementNode{}
	for _, c := range p.Candidates {
		byID[c.ID] = c
	}
	if c := byID["laptop"]; c.Month == nil || c.Reason != "source" {
		t.Fatalf("source candidate = %+v; want metrics and reason=source", c)
	}
	if c := byID["node-missing"]; c.Month != nil || c.Reason != "status unavailable" {
		t.Fatalf("uncached candidate = %+v; want no metrics and reason=status unavailable", c)
	}
	if c := byID["node-dead"]; c.Month == nil || c.Reason != "unusable" {
		t.Fatalf("unusable candidate = %+v; want metrics and reason=unusable", c)
	}
	if c := byID["node-drain"]; c.Month == nil || c.Reason != "draining" {
		t.Fatalf("draining candidate = %+v; want metrics and reason=draining", c)
	}
	wantPace := health.Pace(h.cached["node-c"].s, h.targetPct, time.Now())
	if c := byID["node-c"]; c.Pace == nil || math.Abs(*c.Pace-wantPace) > 1e-6 {
		t.Fatalf("candidate node-c pace = %v; want %.6f", c.Pace, wantPace)
	}

	line := h.placementSummaryFor(placementKindFirst, p, "").line()
	for _, want := range []string{
		"laptop month=5%",
		"reason=source",
		"node-missing reason=status unavailable",
		"node-dead month=10%",
		"reason=unusable",
		"node-drain month=20%",
		"reason=draining",
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("line = %q; missing %q", line, want)
		}
	}
	if strings.Contains(line, "node-missing month=") {
		t.Fatalf("line = %q; fabricated metrics for an uncached candidate", line)
	}
}

// An old hub that returns no placement summary keeps today's hop line and adds
// no placement line, and its response still reaches the client.
func TestOldHubResponseAddsNoPlacementLine(t *testing.T) {
	buf := captureLog(t)
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{edge.HeaderServedBy: []string{"node-c"}},
			Body:       io.NopCloser(strings.NewReader("ok")),
		}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_oldhub_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "hub", Served: map[string]string{key: "node-c"}, Sent: map[string]bool{key: true},
		Boot: r.boot, Epoch: 1,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", key)
	rec := httptest.NewRecorder()
	if !r.Forward(rec, req, []byte(`{}`), "hub") {
		t.Fatal("Forward did not handle the request")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200", rec.Code)
	}
	logs := buf.String()
	if strings.Contains(logs, "router: place") {
		t.Fatalf("log = %q; an old hub produced a placement line", logs)
	}
	if !strings.Contains(logs, "router: session="+key+" laptop -> hub -> node-c answered 200") {
		t.Fatalf("log = %q; want the hop line", logs)
	}
}

// Forged placement markers are stripped from the forwarded request, and they
// never produce a placement line or reach the client response.
func TestForgedPlacementHeadersAreStripped(t *testing.T) {
	buf := captureLog(t)
	var sawPlacement, sawWant string
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		sawPlacement = req.Header.Get(edge.HeaderPlacement)
		sawWant = req.Header.Get(edge.HeaderWantPlacement)
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_forged_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "hub", Served: map[string]string{key: "node-c"}, Sent: map[string]bool{key: true},
		Boot: r.boot, Epoch: 1,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", key)
	req.Header.Set(edge.HeaderPlacement, "forged")
	req.Header.Set(edge.HeaderWantPlacement, "1")
	rec := httptest.NewRecorder()
	if !r.Forward(rec, req, []byte(`{}`), "hub") {
		t.Fatal("Forward did not handle the request")
	}
	if sawPlacement != "" {
		t.Fatalf("hub saw forged %s = %q", edge.HeaderPlacement, sawPlacement)
	}
	if sawWant != "1" {
		t.Fatalf("router sent %s = %q; want 1 on every forwarded request", edge.HeaderWantPlacement, sawWant)
	}
	if headerHasPrefix(rec.Header(), "X-Fluffle-") {
		t.Fatalf("client saw internal headers: %v", rec.Header())
	}
	if strings.Contains(buf.String(), "router: place") {
		t.Fatalf("log = %q; a forged marker produced a placement line", buf.String())
	}
}

// Producing the line makes exactly the one forwarded request the placement
// already needed; it adds no status or pool probe.
func TestPlacementLogAddsNoRequests(t *testing.T) {
	var requests int32
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		atomic.AddInt32(&requests, 1)
		return placementResponse(http.StatusOK, "node-c", placementSummary{
			Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0500 weight=0.1000 share=100%",
			Selected: placementTestNode("node-c", 42, "2026-12-20", 0.0500, 0.95, true, ""),
		}), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_requests_0011223344"
	r.store(key, &sessionRecord{OwnerHub: "hub", HomeHub: "hub", Boot: r.boot, Epoch: 1})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", key)
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub") {
		t.Fatal("Forward did not handle the request")
	}
	if got := atomic.LoadInt32(&requests); got != 1 {
		t.Fatalf("outbound requests = %d; want only the forwarded one", got)
	}
}

// Simultaneous first requests with the same placement print one line, whole.
func TestConcurrentFirstRequestsLogPlacementOnce(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0500 weight=0.1000 share=100%",
		Candidates: []placementNode{
			placementTestNode("hub", 10, "2027-01-01", 0.0500, 0.90, true, ""),
			placementTestNode("node-c", 42, "2026-12-20", 0.0500, 0.95, true, ""),
		},
		Selected: placementTestNode("node-c", 42, "2026-12-20", 0.0500, 0.95, true, ""),
	}
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return placementResponse(http.StatusOK, "node-c", summary), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_concurrent_0011223344"
	r.store(key, &sessionRecord{OwnerHub: "hub", HomeHub: "hub", Boot: r.boot, Epoch: 1})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
			req.Header.Set("X-Opencode-Session", key)
			rec := httptest.NewRecorder()
			if !r.Forward(rec, req, []byte(`{}`), "hub") {
				t.Error("Forward did not handle the request")
				return
			}
			if rec.Code != http.StatusOK {
				t.Errorf("status = %d; want 200", rec.Code)
			}
		}()
	}
	wg.Wait()

	logs := buf.String()
	if n := strings.Count(logs, "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, logs)
	}
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, "router: place") && !strings.Contains(line, "selected=node-c") {
			t.Fatalf("partial placement line = %q", line)
		}
	}
}

// Two summaries whose only difference is float precision below the printed
// digits produce one line; a genuinely different placement still logs.
func TestPlacementDedupesPrecisionOnlyDifference(t *testing.T) {
	buf := captureLog(t)
	r := NewNodeRouter("laptop", nil, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_precision_0011223344"
	r.store(key, &sessionRecord{OwnerHub: "hub", HomeHub: "hub", Boot: r.boot, Epoch: 1})

	first := placementSummary{
		Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0346 weight=0.0692 share=100%",
		Candidates: []placementNode{
			placementTestNode("node-c", 73, "2026-12-12", 0.034611111, 0.27, true, ""),
		},
		Selected: placementTestNode("node-c", 73, "2026-12-12", 0.034611111, 0.27, true, ""),
	}
	second := placementSummary{
		Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0346 weight=0.0692 share=100%",
		Candidates: []placementNode{
			placementTestNode("node-c", 73, "2026-12-12", 0.034611112, 0.27, true, ""),
		},
		Selected: placementTestNode("node-c", 73, "2026-12-12", 0.034611112, 0.27, true, ""),
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			raw := first.encode()
			if i%2 == 1 {
				raw = second.encode()
			}
			r.logPlacement(key, key, key, raw, "")
		}(i)
	}
	wg.Wait()
	if n := strings.Count(buf.String(), "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1 for a precision-only difference: %q", n, buf.String())
	}

	different := placementSummary{
		Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0500 weight=0.1000 share=100%",
		Candidates: []placementNode{
			placementTestNode("node-b", 42, "2026-12-20", 0.0500, 0.95, true, ""),
		},
		Selected: placementTestNode("node-b", 42, "2026-12-20", 0.0500, 0.95, true, ""),
	}
	if !r.logPlacement(key, key, key, different.encode(), "") {
		t.Fatal("a genuinely different placement was suppressed")
	}
	if n := strings.Count(buf.String(), "router: place session="+key); n != 2 {
		t.Fatalf("placement lines = %d; want 2 after a real re-placement: %q", n, buf.String())
	}
}

// A first placement the entry retries on the other hub keeps the first hub's
// placement line; the retry's repeat is suppressed, while a different placement
// on the retry logs its own line.
func TestRetriedFirstPlacementKeepsPlacementLine(t *testing.T) {
	newSummary := func(node string) placementSummary {
		return placementSummary{
			Owner: "hub-a", Kind: placementKindFirst, Reason: "weighted pace 0.0321 weight=0.0652 share=100%",
			Candidates: []placementNode{
				placementTestNode(node, 73, "2026-12-12", 0.0321, 0.27, true, ""),
			},
			Selected: placementTestNode(node, 73, "2026-12-12", 0.0321, 0.27, true, ""),
		}
	}
	newRouter := func(first, second placementSummary) *NodeRouter {
		linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return placementResponse(http.StatusConflict, first.Selected.ID, first), nil
		})}
		linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return placementResponse(http.StatusOK, second.Selected.ID, second), nil
		})}
		r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(), nil)
		r.SessionHeader = "X-Opencode-Session"
		r.Cache.Put("hub-a", statusAt(0.80, 0.20))
		r.Cache.Put("hub-b", statusAt(0.10, 0.90))
		r.store("ses_retry_0011223344", &sessionRecord{
			OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1,
		})
		return r
	}
	newReq := func() *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
		req.Header.Set("X-Opencode-Session", "ses_retry_0011223344")
		return req
	}

	t.Run("same placement is logged once", func(t *testing.T) {
		buf := captureLog(t)
		summary := newSummary("node-c")
		r := newRouter(summary, summary)
		if !r.Forward(httptest.NewRecorder(), newReq(), []byte(`{}`), "hub-a") {
			t.Fatal("Forward did not handle the retry")
		}
		if n := strings.Count(buf.String(), "router: place session=ses_retry_0011223344"); n != 1 {
			t.Fatalf("placement lines = %d; want 1 after the retry: %q", n, buf.String())
		}
	})

	t.Run("different placement logs its own line", func(t *testing.T) {
		buf := captureLog(t)
		r := newRouter(newSummary("node-c"), newSummary("node-b"))
		if !r.Forward(httptest.NewRecorder(), newReq(), []byte(`{}`), "hub-a") {
			t.Fatal("Forward did not handle the retry")
		}
		logs := buf.String()
		if n := strings.Count(logs, "router: place session=ses_retry_0011223344"); n != 2 {
			t.Fatalf("placement lines = %d; want one per placement: %q", n, logs)
		}
		if !strings.Contains(logs, "selected=node-c") || !strings.Contains(logs, "move node-c -> node-b") {
			t.Fatalf("log = %q; want the first placement and the retry's move", logs)
		}
	})
}

// With no other hub to retry on, the placement line is printed exactly once on
// the refusal path.
func TestUnretriedPlacementLogsOnce(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub-a", Kind: placementKindFirst, Reason: "weighted pace 0.0321 weight=0.0652 share=100%",
		Selected: placementTestNode("node-c", 73, "2026-12-12", 0.0321, 0.27, true, ""),
	}
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return placementResponse(http.StatusConflict, "node-c", summary), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_unretried_0011223344"
	r.store(key, &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", key)
	rec := httptest.NewRecorder()
	if !r.Forward(rec, req, []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the refusal")
	}
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d; want the first hub's 409", rec.Code)
	}
	if n := strings.Count(buf.String(), "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, buf.String())
	}
}

// A failover can reach a hub that has no affinity for the session and reports a
// first placement; the entry still renders the serving-node move pair.
func TestEntryLogsFailoverFirstSummaryAsMove(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub-b", Kind: placementKindFirst, Reason: "weighted pace 0.0297 weight=0.0594 share=100%",
		Candidates: []placementNode{
			placementTestNode("hub-b", 10, "2027-01-01", 0.0500, 0.90, true, ""),
			placementTestNode("node-b", 73, "2026-12-12", 0.0297, 0.27, true, ""),
		},
		Selected: placementTestNode("node-b", 73, "2026-12-12", 0.0297, 0.27, true, ""),
	}
	link := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return placementResponse(http.StatusOK, "node-b", summary), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	r.Cache.Put("node-c", statusAt(0.73, 0.27))

	const key = "ses_failover_first_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "hub-b", HomeHub: "hub-a", ServingKey: "node-c",
		Served: map[string]string{key: "node-c"}, Sent: map[string]bool{key: true},
		MoveReason: "owner hub unreachable",
		Boot:       r.boot, Epoch: 2,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", key)
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub-b") {
		t.Fatal("Forward did not handle the request")
	}

	logs := buf.String()
	for _, want := range []string{
		"router: place session=" + key + " owner=hub-b move node-c -> node-b",
		"old_pace=",
		"new_pace=0.0297",
		"reason=owner hub unreachable; candidates=[",
		"selected=node-b month=73%",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("log = %q; missing %q", logs, want)
		}
	}
	if n := strings.Count(logs, "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, logs)
	}
	if strings.Contains(logs, "old_pace=unknown") {
		t.Fatalf("log = %q; the old side's pace was not filled from the entry cache", logs)
	}
	if !strings.Contains(logs, "old_pace=0.02") {
		t.Fatalf("log = %q; want the old node's cached pace", logs)
	}
}

// A failover whose first summary selects the same serving node is not a new
// placement and adds no line.
func TestEntryKeepsFailoverWithSameServingNodeLogFree(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub-b", Kind: placementKindFirst, Reason: "weighted pace 0.0321 weight=0.0642 share=100%",
		Selected: placementTestNode("node-c", 73, "2026-12-12", 0.0321, 0.27, true, ""),
	}
	link := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return placementResponse(http.StatusOK, "node-c", summary), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"

	const key = "ses_failover_same_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "hub-b", HomeHub: "hub-a", ServingKey: "node-c",
		Served: map[string]string{key: "node-c"}, Sent: map[string]bool{key: true},
		MoveReason: "owner hub unreachable",
		Boot:       r.boot, Epoch: 2,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", key)
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub-b") {
		t.Fatal("Forward did not handle the request")
	}

	logs := buf.String()
	if strings.Contains(logs, "router: place") {
		t.Fatalf("log = %q; a failover that kept the serving node produced a placement line", logs)
	}
	if !strings.Contains(logs, "router: session="+key+" laptop -> hub-b -> node-c answered 200") {
		t.Fatalf("log = %q; want the hop line", logs)
	}
}

// The summary's month rounds the same way the hub's %.0f prints it.
func TestPlacementMonthRoundsLikeHub(t *testing.T) {
	st := health.Status{MonthlyPct: 0.296, ResetAt: time.Now().Add(24 * time.Hour), Headroom: 0.5}
	n := placementNodeMetrics("node", statusEntry{s: st}, 0.05, "")
	if n.Month == nil || *n.Month != 30 {
		t.Fatalf("month = %v; want 30 for 29.6%%", n.Month)
	}
}

// A sticky turn asks the hub for its placement, so a hub move that was not
// predicted on the entry is still visible.
func TestStickyTurnLogsHubMove(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub", Kind: placementKindMove, Reason: "weighted pace 0.0297 weight=0.0594 share=100%",
		Candidates: []placementNode{
			placementTestNode("node-b", 73, "2026-12-12", 0.0297, 0.27, true, ""),
		},
		Selected:   placementTestNode("node-b", 73, "2026-12-12", 0.0297, 0.27, true, ""),
		Old:        "node-c",
		New:        "node-b",
		OldPace:    floatPtr(0.0321),
		NewPace:    floatPtr(0.0297),
		MoveReason: "serving account moved",
	}
	var sawWant string
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		sawWant = req.Header.Get(edge.HeaderWantPlacement)
		if sawWant != "1" {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
		}
		return placementResponse(http.StatusOK, "node-b", summary), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_sticky_move_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "hub", HomeHub: "hub",
		Served: map[string]string{key: "node-c"}, Sent: map[string]bool{key: true},
		Boot: r.boot, Epoch: 1,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", key)
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub") {
		t.Fatal("Forward did not handle the sticky request")
	}
	if sawWant != "1" {
		t.Fatalf("sticky outbound %s = %q; want 1", edge.HeaderWantPlacement, sawWant)
	}
	logs := buf.String()
	if !strings.Contains(logs, "router: place session="+key+" owner=hub move node-c -> node-b") {
		t.Fatalf("log = %q; want the hub move on a sticky turn", logs)
	}
}

// A fallback's own move reason is more specific than the entry's pending
// compaction reason, so it must survive.
func TestEntryKeepsFallbackMoveReason(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub-a", Kind: placementKindFallback, Reason: "peer unreachable",
		Candidates: []placementNode{
			placementTestNode("node-c", 42, "2026-12-20", 0.1000, 0.95, true, ""),
			placementTestNode("hub-a", 50, "2027-01-01", 0.0500, 0.50, true, ""),
		},
		Selected:   placementTestNode("hub-a", 50, "2027-01-01", 0.0500, 0.50, true, ""),
		Old:        "node-c",
		New:        "hub-a",
		OldPace:    floatPtr(0.0321),
		NewPace:    floatPtr(0.0500),
		MoveReason: "peer unreachable",
	}
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return placementResponse(http.StatusOK, "hub-a", summary), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const key = "ses_fallback_reason_0011223344"
	r.store(key, &sessionRecord{
		OwnerHub: "hub-a", HomeHub: "hub-a", ServingKey: "laptop",
		Served: map[string]string{key: "laptop"}, Sent: map[string]bool{key: true},
		Moved: map[string]bool{key: true}, MovedOrder: []string{key},
		MoveReason: "local key unusable", Boot: r.boot, Epoch: 1,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", key)
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the request")
	}
	logs := buf.String()
	if !strings.Contains(logs, "reason=peer unreachable; candidates=[") {
		t.Fatalf("log = %q; want the fallback's own reason", logs)
	}
	if strings.Contains(logs, "reason=local key unusable;") {
		t.Fatalf("log = %q; the entry's pending reason overwrote the fallback", logs)
	}
}

// The line carries the full affinity and the true conversation for a subagent,
// and never the request body.
func TestPlacementLogFullAffinityAndConversation(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub", Kind: placementKindFirst, Reason: "weighted pace 0.0500 weight=0.1000 share=100%",
		Selected: placementTestNode("node-c", 42, "2026-12-20", 0.0500, 0.95, true, ""),
	}
	link := &HubLink{ID: "hub", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return placementResponse(http.StatusOK, "node-c", summary), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"

	const affinity = "ses_db15412d1ffeOT7dpbfA0maTGb"
	const child = "ses_child_0011223344"
	const sentinel = "BODY-SENTINEL-MUST-NOT-BE-LOGGED"
	key := r.sessionKey(affinity, child, true)
	r.store(key, &sessionRecord{OwnerHub: "hub", HomeHub: "hub", Boot: r.boot, Epoch: 1})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"prompt":"`+sentinel+`"}`))
	req.Header.Set("X-Opencode-Session", affinity)
	req.Header.Set("X-Opencode-Session-Id", child)
	req.Header.Set("X-Opencode-Parent-Session-Id", affinity)
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{"prompt":"`+sentinel+`"}`), "hub") {
		t.Fatal("Forward did not handle the request")
	}
	logs := buf.String()
	want := "router: place session=" + affinity + " conversation=" + child + " owner=hub"
	if !strings.Contains(logs, want) {
		t.Fatalf("log = %q; want %q", logs, want)
	}
	if strings.Contains(logs, affinity[:8]+" ") || strings.Contains(logs, sentinel) {
		t.Fatalf("log = %q; want the full affinity and no payload", logs)
	}
}

// A fallback lists the serving hub exactly once, including when the decision it
// replaces was a kept one that read no pool (candidates nil) and when the
// inherited candidate list already names the hub.
func TestFallbackSummaryListsServingHubOnce(t *testing.T) {
	now := time.Now()
	self := statusEntry{s: statusAt(0.50, 0.50), at: now}
	for _, tc := range []struct {
		name       string
		candidates []placementNode
	}{
		{"kept decision read no pool", nil},
		{"pool already named the hub", []placementNode{
			placementTestNode("hub", 50, "2027-01-01", 0.0500, 0.50, true, ""),
			placementTestNode("peer", 90, "2027-01-01", 0.0100, 0.90, true, ""),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &Hub{ID: "hub", KeyID: "hub", targetPct: 0.90}
			s := h.fallbackSummaryFor("peer", 0.1000, tc.candidates, self, true, "peer unreachable")
			seen := 0
			for _, c := range s.Candidates {
				if c.ID == "hub" {
					seen++
					if c.Month == nil {
						t.Fatalf("candidates = %+v; serving hub has no metrics", s.Candidates)
					}
				}
			}
			if seen != 1 {
				t.Fatalf("candidates = %+v; serving hub listed %d times, want exactly once", s.Candidates, seen)
			}
			if s.Selected.ID != "hub" || s.New != "hub" {
				t.Fatalf("summary = %+v; want the hub that served", s)
			}
		})
	}
}

// A first placement retried after an unmarked refusal keeps the account the
// hub named: the retry carries it as the serving hint, so the other hub
// forwards to the same account with no summary and one placement prints one
// line. An old target node never sets Served-By, so the entry has to read the
// account from the refusal's summary.
func TestRetriedFirstPlacementOldTargetLogsOnce(t *testing.T) {
	buf := captureLog(t)
	var ca, cb int32
	peersA := []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
		{ID: "node-c", Kind: config.KindNode, Token: "nca"},
	}
	peersB := []config.Peer{
		{ID: "laptop", Kind: config.KindNode, Token: "lb"},
		{ID: "node-c", Kind: config.KindNode, Token: "ncb"},
	}
	a, b := newTwoHubs(t, peersA, peersB, countingCompactor(t, &ca), countingCompactor(t, &cb), 0.9, 0.9)
	// node-c is an old node: no Served-By, and an unmarked 409 refusal.
	legacy := func() http.Handler {
		mux := http.NewServeMux()
		mux.Handle("/status", identityStatusHandler("node-c", config.KindNode, "node-c", 0.001, 0.95, nil))
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte("legacy"))
		})
		return mux
	}
	ncA := startHubSession(t, a.hub, "node-c", "nca", legacy())
	defer ncA.Close()
	ncB := startHubSession(t, b.hub, "node-c", "ncb", legacy())
	defer ncB.Close()
	laptop := newNodeRig(t, "laptop", 0.60, 0.99,
		hubConn{rig: a, token: "la"}, hubConn{rig: b, token: "lb"})

	const key = "ses_retry_oldtarget_0011223344"
	body := `{"model":"m","messages":[` +
		`{"role":"user","content":"PREFIX-1"},{"role":"user","content":"PREFIX-2"},` +
		`{"role":"user","content":"PREFIX-3"},{"role":"user","content":"PREFIX-4"},` +
		`{"role":"user","content":"tail-1"},{"role":"user","content":"tail-2"}]}`
	laptop.do(key, body)
	if n := strings.Count(buf.String(), "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, buf.String())
	}
}

// A retried first placement served by the same account prints one line even
// when the target reported no Served-By (an old target node), so the entry
// cannot name the retry's old side and must not render a second "move".
func TestRetriedPlacementWithoutServedByLogsOnce(t *testing.T) {
	buf := captureLog(t)
	summary := placementSummary{
		Owner: "hub-a", Kind: placementKindFirst, Reason: "weighted pace 0.0321 weight=0.0652 share=100%",
		Candidates: []placementNode{
			placementTestNode("node-c", 73, "2026-12-12", 0.0321, 0.27, true, ""),
		},
		Selected: placementTestNode("node-c", 73, "2026-12-12", 0.0321, 0.27, true, ""),
	}
	noServedBy := func(status int) *http.Response {
		h := http.Header{}
		h.Set(edge.HeaderPlacement, summary.encode())
		return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(strings.NewReader("ok"))}
	}
	linkA := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return noServedBy(http.StatusConflict), nil
	})}
	linkB := &HubLink{ID: "hub-b", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return noServedBy(http.StatusOK), nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{linkA, linkB}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	r.Cache.Put("hub-a", statusAt(0.80, 0.20))
	r.Cache.Put("hub-b", statusAt(0.10, 0.90))
	const key = "ses_retry_noservedby_00112233"
	r.store(key, &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1})
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("{}"))
	req.Header.Set("X-Opencode-Session", key)
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the retry")
	}
	if n := strings.Count(buf.String(), "router: place session="+key); n != 1 {
		t.Fatalf("placement lines = %d; want 1: %q", n, buf.String())
	}
}
