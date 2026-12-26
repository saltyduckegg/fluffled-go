package relay

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

func sameODState(a, b openDesignAccountState) bool {
	return a.Account == b.Account && a.Blocked == b.Blocked &&
		a.BlockedUntil.Equal(b.BlockedUntil) && a.NextProbeAt.Equal(b.NextProbeAt) &&
		a.LastProbeResult == b.LastProbeResult && a.LastProbeError == b.LastProbeError &&
		a.LastProbeAt.Equal(b.LastProbeAt) && a.ProbeAttempts == b.ProbeAttempts &&
		a.RecoveredAt.Equal(b.RecoveredAt) && a.LastBlockedAt.Equal(b.LastBlockedAt) &&
		a.Revision == b.Revision && a.UpdatedAt.Equal(b.UpdatedAt) &&
		a.ProbeClaimedBy == b.ProbeClaimedBy && a.ProbeClaimUntil.Equal(b.ProbeClaimUntil) &&
		a.ProbeClaimWindow.Equal(b.ProbeClaimWindow)
}

func waitLinksGone(t *testing.T, h *Hub, peer string) {
	t.Helper()
	eventually(t, func() bool {
		h.mu.Lock()
		_, ok := h.links[peer]
		h.mu.Unlock()
		return !ok
	})
}

// TestHubProviderStateSyncReconnectAndMissedUpdate verifies block state is
// shared over the peer tunnel on change, survives a peer outage locally,
// reconciles newest/revision on reconnect and recovers a missed update.
func TestHubProviderStateSyncReconnectAndMissedUpdate(t *testing.T) {
	a, b := newTwoHubs(t, nil, nil, nil, nil, 0.5, 0.5)
	mu := sync.Mutex{}
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	setNow := func(next time.Time) {
		mu.Lock()
		now = next
		mu.Unlock()
	}
	a.hub.Now = clock
	b.hub.Now = clock
	t0 := now
	a.hub.RecordOpenDesignBlock("laptop/open-design", t0)
	stateA := a.hub.ProviderStateSnapshot()
	stateB := b.hub.ProviderStateSnapshot()
	if len(stateA) != 1 || len(stateB) != 1 {
		t.Fatalf("states after 429 = a:%v b:%v", stateA, stateB)
	}
	if !sameODState(stateA[0], stateB[0]) {
		t.Fatalf("peer state did not match after 429: a=%+v b=%+v", stateA[0], stateB[0])
	}
	if !stateA[0].Blocked || !stateA[0].BlockedUntil.Equal(t0.Add(5*time.Hour)) ||
		!stateA[0].NextProbeAt.Equal(t0.Add(5*time.Hour)) || stateA[0].Revision != 1 {
		t.Fatalf("blocked state = %+v", stateA[0])
	}
	statusA, statusB := a.hub.OpenDesignStatus(), b.hub.OpenDesignStatus()
	if !statusA.Blocked || !statusB.Blocked || statusA.BlockedUntil != statusB.BlockedUntil ||
		statusA.NextProbeAt != statusB.NextProbeAt || len(statusA.Accounts) != 1 {
		t.Fatalf("openDesign status mismatch: a=%+v b=%+v", statusA, statusB)
	}

	// Peer goes down: both keep their local state and a change on one side is
	// retained locally until reconnect.
	a.hub.mu.Lock()
	peerSess := a.hub.links["hub-b"].sess
	a.hub.mu.Unlock()
	if err := peerSess.Close(); err != nil {
		t.Fatal(err)
	}
	waitLinksGone(t, a.hub, "hub-b")
	waitLinksGone(t, b.hub, "hub-a")
	t1 := t0.Add(time.Hour)
	setNow(t1)
	b.hub.RecordOpenDesignBlock("laptop/open-design", t1)
	if got := len(a.hub.ProviderStateSnapshot()); got != 1 {
		t.Fatalf("hub A lost local state while peer down: %v", a.hub.ProviderStateSnapshot())
	}
	if got := a.hub.ProviderStateSnapshot()[0]; !got.BlockedUntil.Equal(t0.Add(5*time.Hour)) || got.Revision != 1 {
		t.Fatalf("hub A state changed while peer down: %+v", got)
	}
	if got := b.hub.ProviderStateSnapshot()[0]; !got.BlockedUntil.Equal(t1.Add(5*time.Hour)) || got.Revision != 2 {
		t.Fatalf("hub B local update = %+v", got)
	}

	// Reconnect: newest revision converges on both hubs.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := a.hub.DialPeer(ctx, config.Peer{ID: "hub-b", Kind: config.KindHub, Addr: b.addr, Fingerprint: b.fp, Token: "ab-token"})
	if err != nil {
		t.Fatalf("redial hub-b: %v", err)
	}
	go func() { _ = a.hub.ServeSession(sess) }()
	t.Cleanup(func() { _ = sess.Close() })
	eventually(t, func() bool {
		sa, sb := a.hub.ProviderStateSnapshot(), b.hub.ProviderStateSnapshot()
		return len(sa) == 1 && len(sb) == 1 && sameODState(sa[0], sb[0]) &&
			sa[0].Revision == 2 && sa[0].BlockedUntil.Equal(t1.Add(5*time.Hour))
	})

	// Simulate a missed update: B advances locally without broadcasting, and
	// A's periodic anti-entropy sync pulls the newer state.
	t2 := t1.Add(time.Hour)
	setNow(t2)
	b.hub.providerMu.Lock()
	st := b.hub.odStates["laptop/open-design"]
	st.Revision++
	st.UpdatedAt = t2
	st.Blocked = false
	st.BlockedUntil = time.Time{}
	st.NextProbeAt = time.Time{}
	st.RecoveredAt = t2
	st.LastProbeResult = "success"
	b.hub.providerMu.Unlock()
	a.hub.SyncProviderState(ctx)
	eventually(t, func() bool {
		sa, sb := a.hub.ProviderStateSnapshot(), b.hub.ProviderStateSnapshot()
		return len(sa) == 1 && len(sb) == 1 && sameODState(sa[0], sb[0]) &&
			sa[0].Revision == 3 && !sa[0].Blocked && sa[0].LastProbeResult == "success"
	})
}

// TestHubProviderAccountMoveSummarizesBetweenProviders verifies that moving a
// conversation between laptop/open-design and laptop/opencode-go across turns
// is a hub account move: the journal treats them as different accounts, the
// prefix is summarized before the new provider sees it, and the provider hint
// travels with the summarized turn.
func TestHubProviderAccountMoveSummarizesBetweenProviders(t *testing.T) {
	_ = captureLog(t)
	var calls int32
	comp := countingCompactor(t, &calls)
	a := newHubRig(t, "hub-a", 0.85, 0.90, []config.Peer{
		{ID: "entry", Kind: config.KindNode, Token: "entry-token"},
		{ID: "laptop", Kind: config.KindNode, Token: "la"},
	}, comp)
	a.hub.PlacementJournal = OpenHubPlacementJournal(t.TempDir()+"/placement.jsonl", a.id, testSalt)
	a.hub.Rnd = func() float64 { return 0 }
	now := time.Now()
	type captured struct {
		hint string
		body []byte
	}
	var mu sync.Mutex
	var got []captured
	laptopMux := http.NewServeMux()
	laptopMux.Handle("/status", providerStatusHandler("laptop", config.KindNode, "laptop-key", 0.5, 0.5, []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: now.Add(5 * 24 * time.Hour)},
		{Name: "opencode-go", Usable: true, Headroom: 0.85, MonthlyPct: 0.2, ResetAt: now.Add(9 * 24 * time.Hour)},
	}))
	laptopMux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = append(got, captured{hint: r.Header.Get(edge.HeaderProviderHint), body: body})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	laptop := startHubSession(t, a.hub, "laptop", "la", laptopMux)
	defer laptop.Close()
	entry := newEdge(t, "entry", "http://entry.test")
	s := joinPlacementNode(t, a, entry.AccountFingerprint(), identityStatusHandler("entry", config.KindNode, "entry-key", 0.5, 0.5, nil))
	first := sendPlacementTurn(t, s, a.id, "sess-prov-move", "conv-prov-move", "", "", true)
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first turn status = %d", first.StatusCode)
	}
	mu.Lock()
	firstReq := got[0]
	mu.Unlock()
	if firstReq.hint != "open-design" || !strings.Contains(string(firstReq.body), "PRIVATE PREFIX") {
		t.Fatalf("first turn to laptop = hint %q body %s", firstReq.hint, firstReq.body)
	}

	second := sendPlacementTurn(t, s, a.id, "sess-prov-move", "conv-prov-move", "", "laptop/opencode-go", false)
	if second.StatusCode != http.StatusOK {
		t.Fatalf("moved turn status = %d (body %s)", second.StatusCode, readAll(second))
	}
	mu.Lock()
	if len(got) != 2 {
		mu.Unlock()
		t.Fatalf("laptop requests = %d; want 2", len(got))
	}
	secondReq := got[1]
	mu.Unlock()
	if secondReq.hint != "opencode-go" {
		t.Fatalf("moved turn provider hint = %q; want opencode-go", secondReq.hint)
	}
	if strings.Contains(string(secondReq.body), "PRIVATE PREFIX") || !strings.Contains(string(secondReq.body), "THE SUMMARY") {
		t.Fatalf("moved turn body = %s; want only the summary", secondReq.body)
	}
	if atomic.LoadInt32(&calls) == 0 {
		t.Fatal("compactor was not called for the provider account move")
	}
	a.hub.mu.Lock()
	aff := a.hub.affinity["sess-prov-move"]
	a.hub.mu.Unlock()
	if aff != "laptop/opencode-go" {
		t.Fatalf("affinity after provider move = %q; want laptop/opencode-go", aff)
	}
}

// TestLegacyPeerAndNodeControlDegradeGracefully verifies an older peer lacking
// state sync is ignored/logged once without a retry loop, and an older node
// returning normal status JSON for the probe control is treated as one failed
// probe rescheduled a full block later.
func TestLegacyPeerAndNodeControlDegradeGracefully(t *testing.T) {
	logs := captureLog(t)
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := t0
	hub := &Hub{
		ID: "hub-new", KeyID: "hub-new", targetPct: 0.90,
		links:  map[string]*link{},
		cached: map[string]statusEntry{},
	}
	hub.Now = func() time.Time { return now }
	var peerSyncCalls int32
	hub.links["old-hub"] = &link{kind: config.KindHub, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		atomic.AddInt32(&peerSyncCalls, 1)
		if req.URL.Query().Get("provider_state") != "1" {
			t.Errorf("state sync query = %q", req.URL.RawQuery)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"ok":true,"id":"old-hub","role":"hub"}`)),
		}, nil
	})}
	hub.RecordOpenDesignBlock("laptop/open-design", t0)
	if got := atomic.LoadInt32(&peerSyncCalls); got != 1 {
		t.Fatalf("legacy peer sync attempts = %d; want 1", got)
	}
	if !strings.Contains(logs.String(), "unsupported by legacy peer") {
		t.Fatalf("logs missing legacy peer notice: %s", logs.String())
	}
	hub.broadcastProviderState()
	hub.SyncProviderState(context.Background())
	if got := atomic.LoadInt32(&peerSyncCalls); got != 1 {
		t.Fatalf("legacy peer was retried in a loop: %d sync requests", got)
	}
	st := hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked {
		t.Fatalf("local state lost after legacy peer sync: %+v", st)
	}

	var nodeProbeCalls int32
	hub.links["laptop"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		atomic.AddInt32(&nodeProbeCalls, 1)
		if req.URL.Query().Get("provider_probe") != "1" {
			t.Errorf("probe control query = %q", req.URL.RawQuery)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"ok":true,"id":"laptop","role":"node"}`)),
		}, nil
	})}
	now = t0.Add(5 * time.Hour)
	hub.ProviderTick(context.Background())
	if got := atomic.LoadInt32(&nodeProbeCalls); got != 1 {
		t.Fatalf("legacy node probe control calls = %d; want 1", got)
	}
	st = hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || st[0].ProbeAttempts != 1 ||
		st[0].LastProbeResult != "failed" || st[0].LastProbeError != "unsupported_control" ||
		!st[0].NextProbeAt.Equal(now.Add(5*time.Hour)) {
		t.Fatalf("legacy node probe failure state = %+v", st)
	}
	// Same instant: not due again, so no tight retry loop.
	hub.ProviderTick(context.Background())
	if got := atomic.LoadInt32(&nodeProbeCalls); got != 1 {
		t.Fatalf("legacy node was probed again in the same window: %d", got)
	}
}

func TestMergeProviderStatesLatestWins(t *testing.T) {
	base := openDesignAccountState{Account: "laptop/open-design", Blocked: true, Revision: 2,
		UpdatedAt: time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)}
	older := base
	older.Revision = 1
	older.LastProbeResult = "failed"
	if adoptOpenDesignState(base, older) {
		t.Fatal("older revision was adopted")
	}
	newer := base
	newer.Revision = 3
	newer.Blocked = false
	newer.LastProbeResult = "success"
	if !adoptOpenDesignState(base, newer) {
		t.Fatal("newer revision was not adopted")
	}
	laterSameRev := base
	laterSameRev.UpdatedAt = base.UpdatedAt.Add(time.Minute)
	laterSameRev.Blocked = false
	if !adoptOpenDesignState(base, laterSameRev) {
		t.Fatal("later observation at the same revision was not adopted")
	}
	earlierSameRev := base
	earlierSameRev.UpdatedAt = base.UpdatedAt.Add(-time.Minute)
	if adoptOpenDesignState(base, earlierSameRev) {
		t.Fatal("earlier observation at the same revision was adopted")
	}
}

type fakeProbeNode struct {
	mu      sync.Mutex
	probes  int
	ok      bool
	status  int
	detail  string
	queries []string
	bodies  [][]byte
}

func (n *fakeProbeNode) transport() http.RoundTripper {
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Query().Get("provider_probe") != "1" {
			status := `{"id":"laptop","role":"node","key":"laptop","ok":true,"drain":false,"headroom":0.8,"fresh":true,"serveLocal":true,` +
				`"windows":{"monthly":{"percent":10,"resetsAt":"2030-01-01T00:00:00Z"}},` +
				`"providers":[` +
				`{"name":"open-design","usable":true,"headroom":0.8,"fresh":true,"windows":{"monthly":{"percent":10,"resetsAt":"2030-01-01T00:00:00Z"}}},` +
				`{"name":"opencode-go","usable":true,"headroom":0.8,"fresh":true,"windows":{"monthly":{"percent":10,"resetsAt":"2030-01-01T00:00:00Z"}}}` +
				`]}`
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(status)),
			}, nil
		}
		body, _ := io.ReadAll(req.Body)
		n.mu.Lock()
		n.queries = append(n.queries, req.URL.RawQuery)
		n.bodies = append(n.bodies, body)
		n.probes++
		ok, status, detail := n.ok, n.status, n.detail
		n.mu.Unlock()
		var reply string
		if ok {
			reply = `{"probe":true,"provider":"open-design","ok":true,"statusCode":200}`
		} else {
			reply = `{"probe":true,"provider":"open-design","ok":false,"statusCode":` +
				jsonNumber(status) + `,"error":` + jsonString(detail) + `}`
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(reply)),
		}, nil
	})
}

func jsonNumber(v int) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func jsonString(v string) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func (n *fakeProbeNode) count() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.probes
}

func (n *fakeProbeNode) set(ok bool, status int, detail string) {
	n.mu.Lock()
	n.ok, n.status, n.detail = ok, status, detail
	n.mu.Unlock()
}

func attachFakeProbeNode(h *Hub, node *fakeProbeNode) {
	h.mu.Lock()
	h.links["laptop"] = &link{kind: config.KindNode, tr: node.transport()}
	h.mu.Unlock()
}

// TestHubProbeDedupAndFiveHourLoopWithFakeClock advances an injectable clock
// through two failed probe windows and a successful recovery: at most one hub
// probes per window when they communicate, both hubs apply one shared result
// and identical nextProbeAt, and success clears the block and resumes 90/10.
func TestHubProbeDedupAndFiveHourLoopWithFakeClock(t *testing.T) {
	_ = captureLog(t)
	a, b := newTwoHubs(t, nil, nil, nil, nil, 0.5, 0.5)
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	mu := sync.Mutex{}
	now := t0
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	setNow := func(t time.Time) {
		mu.Lock()
		now = t
		mu.Unlock()
	}
	a.hub.Now = clock
	b.hub.Now = clock
	node := &fakeProbeNode{}
	attachFakeProbeNode(a.hub, node)
	attachFakeProbeNode(b.hub, node)

	// Give hub A a plane to place sessions after recovery.
	a.hub.mu.Lock()
	a.hub.priority = []string{"laptop"}
	a.hub.cached["laptop"] = statusEntry{
		key: "laptop", role: config.KindNode, serveLocal: true, at: time.Now(),
		providers: []providerStatusEntry{
			{Name: "open-design", Usable: true, MonthlyPct: 0.1, ResetAt: t0.Add(5 * 24 * time.Hour)},
			{Name: "opencode-go", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: t0.Add(10 * 24 * time.Hour)},
		},
	}
	a.hub.mu.Unlock()

	a.hub.RecordOpenDesignBlock("laptop/open-design", t0)
	ctx := context.Background()

	// First window expiry: the larger-id hub gives the smaller-id hub its
	// priority grace and does not probe; the smaller hub claims and probes.
	setNow(t0.Add(5 * time.Hour))
	node.set(false, 500, "http_500")
	b.hub.ProviderTick(ctx)
	if got := node.count(); got != 0 {
		t.Fatalf("hub-b probed before the claim owner: %d probes", got)
	}
	a.hub.ProviderTick(ctx)
	if got := node.count(); got != 1 {
		t.Fatalf("first window probes = %d; want 1", got)
	}
	firstWindow := t0.Add(5 * time.Hour)
	for _, h := range []*Hub{a.hub, b.hub} {
		st := h.ProviderStateSnapshot()
		if len(st) != 1 || !st[0].Blocked || st[0].ProbeAttempts != 1 ||
			st[0].LastProbeResult != "failed" || st[0].LastProbeError != "http_500" ||
			!st[0].NextProbeAt.Equal(firstWindow.Add(5*time.Hour)) ||
			!st[0].BlockedUntil.Equal(firstWindow.Add(5*time.Hour)) {
			t.Fatalf("state after first failed probe = %+v", st)
		}
	}
	sa, sb := a.hub.ProviderStateSnapshot(), b.hub.ProviderStateSnapshot()
	if !sameODState(sa[0], sb[0]) {
		t.Fatalf("hubs diverged after failed probe: a=%+v b=%+v", sa[0], sb[0])
	}
	// No duplicate probe at the same instant from either hub.
	b.hub.ProviderTick(ctx)
	a.hub.ProviderTick(ctx)
	if got := node.count(); got != 1 {
		t.Fatalf("duplicate probes in one window: %d", got)
	}

	// Second window expiry: another failure repeats the 5h schedule.
	setNow(t0.Add(10 * time.Hour))
	node.set(false, 429, "http_429")
	a.hub.ProviderTick(ctx)
	b.hub.ProviderTick(ctx)
	if got := node.count(); got != 2 {
		t.Fatalf("second window probes = %d; want 2", got)
	}
	for _, h := range []*Hub{a.hub, b.hub} {
		st := h.ProviderStateSnapshot()[0]
		if st.ProbeAttempts != 2 || st.LastProbeResult != "failed" || st.LastProbeError != "http_429" ||
			!st.NextProbeAt.Equal(t0.Add(15*time.Hour)) {
			t.Fatalf("state after second failed probe = %+v", st)
		}
	}

	// Third window expiry: a 2xx clears the block, records recovery and both
	// hubs apply the same single result.
	setNow(t0.Add(15 * time.Hour))
	node.set(true, 200, "")
	a.hub.ProviderTick(ctx)
	b.hub.ProviderTick(ctx)
	if got := node.count(); got != 3 {
		t.Fatalf("recovery probes = %d; want 3", got)
	}
	for _, h := range []*Hub{a.hub, b.hub} {
		st := h.ProviderStateSnapshot()[0]
		if st.Blocked || st.ProbeAttempts != 3 || st.LastProbeResult != "success" ||
			!st.NextProbeAt.IsZero() || !st.RecoveredAt.Equal(t0.Add(15*time.Hour)) {
			t.Fatalf("state after successful probe = %+v", st)
		}
	}
	status := a.hub.OpenDesignStatus()
	if status.Blocked || len(status.Accounts) != 1 || status.Accounts[0].RecoveredAt == "" {
		t.Fatalf("recovered status = %+v", status)
	}

	// Time-share placement resumes: the recovery clock is 11:00 Beijing,
	// the off-peak boundary, so the off-peak 50% share applies.
	a.hub.Rnd = newSeededRnd(11)
	od := 0
	const draws = 2000
	for i := 0; i < draws; i++ {
		p, ok := a.hub.selectNode(ctx, "", "rs", "rc")
		if !ok {
			t.Fatalf("selectNode after recovery refused at %d", i)
		}
		if p.Account == "laptop/open-design" {
			od++
		}
	}
	if share := float64(od) / draws; share < 0.45 || share > 0.55 {
		t.Fatalf("OpenDesign share after recovery = %.3f; want ~0.50 (off-peak)", share)
	}

	// No probe control message carried a credential.
	node.mu.Lock()
	for _, body := range node.bodies {
		if strings.Contains(string(body), "key") || strings.Contains(string(body), "Authorization") {
			t.Fatalf("probe control body contains sensitive text: %s", body)
		}
	}
	for _, q := range node.queries {
		if !strings.Contains(q, "provider_probe=1") {
			t.Fatalf("probe query = %q", q)
		}
	}
	node.mu.Unlock()
}

// TestHubProbeTimeoutSchedulesNextWindow verifies a hub-side probe timeout is
// a probe failure: OpenDesign stays blocked and the next probe is scheduled one
// block interval after the failed probe completes.
func TestHubProbeTimeoutSchedulesNextWindow(t *testing.T) {
	_ = captureLog(t)
	t0 := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := t0
	hub := &Hub{ID: "hub-a", KeyID: "hub-a", targetPct: 0.90, links: map[string]*link{}}
	hub.Now = func() time.Time { return now }
	hub.ProbeTimeout = 30 * time.Millisecond
	var calls int32
	hub.links["laptop"] = &link{kind: config.KindNode, tr: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		atomic.AddInt32(&calls, 1)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}
	hub.RecordOpenDesignBlock("laptop/open-design", t0)
	now = t0.Add(5 * time.Hour)
	hub.ProviderTick(context.Background())
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("probe control calls = %d; want 1", got)
	}
	st := hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || st[0].ProbeAttempts != 1 ||
		st[0].LastProbeResult != "failed" || st[0].LastProbeError != "timeout" ||
		!st[0].NextProbeAt.Equal(now.Add(5*time.Hour)) || st[0].ProbeClaimedBy != "" {
		t.Fatalf("timeout probe state = %+v", st)
	}
}

// TestNodeReportsOpenDesign429PromptlyToHubs checks the node-to-hub event path:
// a local 429 is pushed over the tunnel and reaches both peer hubs promptly.
func TestNodeReportsOpenDesign429PromptlyToHubs(t *testing.T) {
	logs := captureLog(t)
	a, b := newTwoHubs(t,
		[]config.Peer{{ID: "laptop", Kind: config.KindNode, Token: "la"}},
		nil, nil, nil, 0.5, 0.5,
	)
	link := &HubLink{ID: "hub-a", Addr: a.addr, Token: "la", Fingerprint: a.fp}
	router := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(),
		func(context.Context) (health.Status, bool) { return statusAt(0.5, 0.5), true })
	router.SessionHeader = "X-Opencode-Session"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	sess, err := router.JoinLink(ctx, link, HelloInfo{
		ID: "laptop", Token: "la", Role: config.KindNode, KeyID: "laptop",
		ClusterID: testCluster, SaltFP: SaltFingerprint(testSalt + ":laptop"),
		AccountFP: "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
	})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	defer sess.Close()
	go func() { _ = sess.Serve(http.NotFoundHandler()) }()
	detected := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	router.ReportOpenDesignBlock("open-design", detected)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		sa, sb := a.hub.ProviderStateSnapshot(), b.hub.ProviderStateSnapshot()
		if len(sa) == 1 && len(sb) == 1 && sameODState(sa[0], sb[0]) && sa[0].Blocked &&
			sa[0].Account == "laptop/open-design" &&
			sa[0].BlockedUntil.Equal(detected.Add(5*time.Hour)) &&
			sa[0].LastBlockedAt.Equal(detected) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	sa, sb := a.hub.ProviderStateSnapshot(), b.hub.ProviderStateSnapshot()
	if len(sa) != 1 || len(sb) != 1 || !sameODState(sa[0], sb[0]) || !sa[0].Blocked ||
		sa[0].Account != "laptop/open-design" ||
		!sa[0].BlockedUntil.Equal(detected.Add(5*time.Hour)) ||
		!sa[0].LastBlockedAt.Equal(detected) {
		t.Fatalf("states after node report: a=%+v b=%+v logs=%s", sa, sb, logs.String())
	}
	if !strings.Contains(logs.String(), "open-design blocked account=laptop/open-design") {
		t.Fatalf("logs missing prompt block line: %s", logs.String())
	}
	for _, h := range []*Hub{a.hub, b.hub} {
		raw, _ := json.Marshal(h.OpenDesignStatus())
		if !strings.Contains(string(raw), "laptop/open-design") {
			t.Fatalf("shared status missing account: %s", raw)
		}
	}
}

// TestBlockedHintedOpenDesignSessionMovesRaw verifies that once OpenDesign is
// blocked, a hinted session on that account is not kept or granted serve-local,
// and moves to a non-OpenDesign account as a rate-limit switch: the
// conversation is forwarded as it stands and no summariser runs. A fresh
// session's serve-local grant also never chooses OpenDesign during the block.
func TestBlockedHintedOpenDesignSessionMovesRaw(t *testing.T) {
	logs := captureLog(t)
	var calls int32
	comp := countingCompactor(t, &calls)
	a := newHubRig(t, "hub-a", 0.85, 0.90, []config.Peer{{ID: "entry", Kind: config.KindNode, Token: "entry-token"}}, comp)
	a.hub.PlacementJournal = OpenHubPlacementJournal(t.TempDir()+"/placement.jsonl", a.id, testSalt)
	a.hub.Rnd = func() float64 { return 0 }
	now := time.Now()
	entryStatus := providerStatusHandler("entry", config.KindNode, "entry-key", 0.5, 0.5, []providerStatusEntry{
		{Name: "open-design", Usable: true, Headroom: 0.8, MonthlyPct: 0.1, ResetAt: now.Add(5 * 24 * time.Hour)},
		{Name: "opencode-go", Usable: true, Headroom: 0.8, MonthlyPct: 0.01, ResetAt: now.Add(30 * 24 * time.Hour)},
	})
	entry := newEdge(t, "entry", "http://entry.test")
	s := joinPlacementNode(t, a, entry.AccountFingerprint(), entryStatus)
	first := sendPlacementTurn(t, s, a.id, "sess", "conv", "", "", true)
	if first.StatusCode != http.StatusConflict || first.Header.Get(edge.HeaderServeLocal) != "1" ||
		first.Header.Get(edge.HeaderProviderHint) != "open-design" {
		t.Fatalf("first placement = %d %v; want serve-local open-design", first.StatusCode, first.Header)
	}

	a.hub.RecordOpenDesignBlock("entry/open-design", time.Now())
	second := sendPlacementTurn(t, s, a.id, "sess", "conv", "", "entry/open-design", false)
	if second.StatusCode != http.StatusOK {
		t.Fatalf("moved turn status = %d; want 200 raw (body %s)", second.StatusCode, readAll(second))
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("compactor calls = %d; a rate-limit switch must be forwarded raw", got)
	}
	select {
	case body := <-a.up.bodies:
		if string(body) != placementTestBody {
			t.Fatalf("moved body = %s; want the raw conversation", body)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("hub self upstream did not receive the moved request")
	}
	logText := logs.String()
	for _, want := range []string{
		"not kept entry/open-design reason=open-design blocked",
		"move entry/open-design -> hub-a",
	} {
		if !strings.Contains(logText, want) {
			t.Fatalf("logs missing %q: %s", want, logText)
		}
	}
	a.hub.mu.Lock()
	aff := a.hub.affinity["sess"]
	a.hub.mu.Unlock()
	if aff != "" {
		t.Fatalf("affinity after move = %q; want hub self", aff)
	}

	// Fresh session during the block: serve-local grant picks the non-OD
	// entry/opencode-go account, never OpenDesign.
	a.hub.Rnd = func() float64 { return 0 }
	third := sendPlacementTurn(t, s, a.id, "sess-new", "conv-new", "", "", true)
	if third.StatusCode != http.StatusConflict || third.Header.Get(edge.HeaderServeLocal) != "1" {
		t.Fatalf("fresh block placement = %d %v; want serve-local", third.StatusCode, third.Header)
	}
	if got := third.Header.Get(edge.HeaderProviderHint); got != "opencode-go" {
		t.Fatalf("fresh block serve-local provider hint = %q; want opencode-go", got)
	}
}
