package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

const placementTestBody = `{"model":"fixture","messages":[{"role":"user","content":"PRIVATE PREFIX"},{"role":"user","content":"two"},{"role":"user","content":"three"},{"role":"user","content":"four"},{"role":"user","content":"five"},{"role":"user","content":"six"}]}`

func joinPlacementNode(t *testing.T, h *hubRig, account string, handler http.Handler) *tunnel.Session {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, _, err := Join(ctx, h.addr, h.fp, h.id, HelloInfo{
		ID: "entry", Token: "entry-token", Role: config.KindNode,
		KeyID: "entry-key", ClusterID: testCluster, AccountFP: account,
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = s.Serve(handler) }()
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func sendPlacementTurn(t *testing.T, s *tunnel.Session, owner, sessionID, conversation, parent, hint string, fresh bool) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+owner+"/v1/chat/completions", strings.NewReader(placementTestBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Opencode-Session", sessionID)
	req.Header.Set("X-Opencode-Session-Id", conversation)
	req.Header.Set("X-Opencode-Parent-Session-Id", parent)
	req.Header.Set(edge.HeaderOwner, owner)
	req.Header.Set(edge.HeaderEpoch, "entryboot-1")
	req.Header.Set(edge.HeaderServedBy, hint)
	if fresh {
		req.Header.Set(edge.HeaderNewConversation, "1")
	}
	resp, err := s.Transport().RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	return resp
}

func requirePlacementBody(t *testing.T, up *upstream, wantRaw bool) {
	t.Helper()
	select {
	case got := <-up.bodies:
		if wantRaw && string(got) != placementTestBody {
			t.Fatalf("expected original body, got %s", got)
		}
		if !wantRaw && (strings.Contains(string(got), "PRIVATE PREFIX") || !strings.Contains(string(got), "THE SUMMARY")) {
			t.Fatalf("expected only the summarized body, got %s", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not receive an inference request")
	}
}

func requireNoPlacementBody(t *testing.T, up *upstream) {
	t.Helper()
	select {
	case body := <-up.bodies:
		t.Fatalf("unexpected upstream request %s", body)
	default:
	}
}

func TestHubPlacementEvictionRestartAndCredentialChange(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.jsonl")
	peers := []config.Peer{{ID: "entry", Token: "entry-token"}}
	entry := newEdge(t, "entry", "http://entry.test")
	first := newHubRig(t, "fixture-hub", 0.4, 0.9, peers, nil)
	first.hub.PlacementJournal = OpenHubPlacementJournal(path, first.id, testSalt)
	s := joinPlacementNode(t, first, entry.AccountFingerprint(), http.NotFoundHandler())
	reply := sendPlacementTurn(t, s, first.id, "affinity-a", "conversation-a", "", "", true)
	if reply.StatusCode != http.StatusOK {
		t.Fatalf("fresh placement = %d, want 200", reply.StatusCode)
	}
	requirePlacementBody(t, first.up, true)

	for i := 0; i < affinityCap; i++ {
		first.hub.remember(fmt.Sprintf("eviction-%d", i), "")
	}
	first.hub.mu.Lock()
	_, retained := first.hub.affinity["affinity-a"]
	first.hub.mu.Unlock()
	if retained {
		t.Fatal("test did not evict volatile Hub affinity")
	}
	reply = sendPlacementTurn(t, s, first.id, "affinity-a", "conversation-a", "", "", false)
	if reply.StatusCode != http.StatusOK {
		t.Fatalf("placement after eviction = %d, want 200", reply.StatusCode)
	}
	requirePlacementBody(t, first.up, true)
	_ = s.Close()
	_ = first.ln.Close()

	restarted := newHubRig(t, first.id, 0.4, 0.9, peers, nil)
	restarted.up = first.up
	restarted.hub.edge = first.edge
	restarted.hub.PlacementJournal = OpenHubPlacementJournal(path, first.id, testSalt)
	s = joinPlacementNode(t, restarted, entry.AccountFingerprint(), http.NotFoundHandler())
	reply = sendPlacementTurn(t, s, restarted.id, "affinity-a", "conversation-a", "", "", false)
	if reply.StatusCode != http.StatusOK {
		t.Fatalf("placement after restart = %d, want 200", reply.StatusCode)
	}
	requirePlacementBody(t, restarted.up, true)
	_ = s.Close()
	_ = restarted.ln.Close()

	var calls int32
	rotated := newHubRig(t, first.id, 0.4, 0.9, peers, countingCompactor(t, &calls))
	rotated.up = first.up
	newCredential, err := edge.New(&config.Config{
		ID: first.id, KeyID: first.id, SessionSalt: testSalt,
		Provider: config.Provider{
			BaseURL: first.up.srv.URL, SessionHeader: "X-Opencode-Session",
			AuthHeader: "Authorization", AuthScheme: "Bearer",
		},
	}, "replacement-credential")
	if err != nil {
		t.Fatal(err)
	}
	rotated.hub.edge = newCredential
	rotated.hub.PlacementJournal = OpenHubPlacementJournal(path, first.id, testSalt)
	s = joinPlacementNode(t, rotated, entry.AccountFingerprint(), http.NotFoundHandler())
	reply = sendPlacementTurn(t, s, rotated.id, "affinity-a", "conversation-a", "", first.id, false)
	if reply.StatusCode != http.StatusOK {
		t.Fatalf("placement after credential rotation = %d, want summarized 200", reply.StatusCode)
	}
	requirePlacementBody(t, rotated.up, false)
	state, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"affinity-a", "conversation-a", first.id, "replacement-credential", "PRIVATE PREFIX", "THE SUMMARY"} {
		if strings.Contains(string(state), forbidden) {
			t.Fatalf("placement state contains %q", forbidden)
		}
	}
}

func TestHubPlacementAcrossSequentialHubRestarts(t *testing.T) {
	dir := t.TempDir()
	peersA := []config.Peer{{ID: "entry", Token: "entry-token"}, {ID: "hub-b", Kind: config.KindHub, Token: "ab-token"}}
	peersB := []config.Peer{{ID: "entry", Token: "entry-token"}, {ID: "hub-a", Kind: config.KindHub, Token: "ab-token"}}
	newHub := func(id string, peers []config.Peer, old *hubRig, pct float64) *hubRig {
		h := newHubRig(t, id, pct, .9, peers, nil)
		if old != nil {
			h.edge, h.hub.edge, h.up = old.edge, old.edge, old.up
		}
		h.hub.PlacementJournal = OpenHubPlacementJournal(filepath.Join(dir, id+".jsonl"), id, testSalt)
		h.hub.Rnd = func() float64 { return .999999 }
		return h
	}
	connect := func(a, b *hubRig) *tunnel.Session {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s, err := a.hub.DialPeer(ctx, config.Peer{ID: b.id, Kind: config.KindHub, Addr: b.addr, Fingerprint: b.fp, Token: "ab-token"})
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = a.hub.ServeSession(s) }()
		t.Cleanup(func() { _ = s.Close() })
		return s
	}

	entry := newEdge(t, "entry", "http://entry.test")
	entryFP := entry.AccountFingerprint()
	a := newHub("hub-a", peersA, nil, .01) // fixture weights pick its peer
	b := newHub("hub-b", peersB, nil, .4)
	mesh := connect(a, b)
	entryA := joinPlacementNode(t, a, entryFP, http.NotFoundHandler())
	entryB := joinPlacementNode(t, b, entryFP, http.NotFoundHandler())
	turn := func(s *tunnel.Session, owner, sess, conv, parent string, fresh bool, wantStatus int) {
		t.Helper()
		resp := sendPlacementTurn(t, s, owner, sess, conv, parent, "", fresh)
		if resp.StatusCode != wantStatus {
			t.Fatalf("%s placement through %s = %d, want %d", conv, owner, resp.StatusCode, wantStatus)
		}
	}

	turn(entryA, a.id, "parent", "main", "", true, http.StatusOK)
	requirePlacementBody(t, b.up, true)
	// B saw a terminal request. Even if given a new marker on the owner
	// path, that terminal observation cannot authorize raw owner placement.
	turn(entryB, b.id, "parent", "main", "", true, http.StatusServiceUnavailable)
	requireNoPlacementBody(t, b.up)

	_ = mesh.Close()
	_ = entryA.Close()
	_ = a.ln.Close()
	a = newHub(a.id, peersA, a, .01)
	entryA = joinPlacementNode(t, a, entryFP, http.NotFoundHandler())
	// The entry can reconnect before the account that served the conversation.
	// A refusal in that window must not prevent same-account recovery.
	turn(entryA, a.id, "parent", "main", "", false, http.StatusServiceUnavailable)
	requireNoPlacementBody(t, a.up)
	requireNoPlacementBody(t, b.up)
	mesh = connect(a, b)
	turn(entryA, a.id, "parent", "main", "", false, http.StatusOK)
	requirePlacementBody(t, b.up, true)
	turn(entryA, a.id, "parent", "fresh-child", "main", true, http.StatusOK)
	requirePlacementBody(t, b.up, true)

	_ = mesh.Close()
	_ = entryB.Close()
	_ = b.ln.Close()
	b = newHub(b.id, peersB, b, .4)
	connect(a, b)
	entryB = joinPlacementNode(t, b, entryFP, http.NotFoundHandler())
	// A stayed online while B restarted, so the entry tunnel to A is unchanged.
	turn(entryA, a.id, "parent", "main", "", false, http.StatusOK)
	requirePlacementBody(t, b.up, true)
	turn(entryA, a.id, "parent", "fresh-child", "main", false, http.StatusOK)
	requirePlacementBody(t, b.up, true)
	turn(entryB, b.id, "parent", "main", "", false, http.StatusServiceUnavailable)
	requireNoPlacementBody(t, b.up)
	turn(entryB, b.id, "new-affinity", "fresh", "", true, http.StatusOK)
	requirePlacementBody(t, b.up, true)
	requireNoPlacementBody(t, a.up)
}

func TestHubPlacementServeLocalIsDurableBeforeGrant(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.jsonl")
	h := newHubRig(t, "fixture-hub", .01, .9, []config.Peer{{ID: "entry", Token: "entry-token"}}, nil)
	h.hub.PlacementJournal = OpenHubPlacementJournal(path, h.id, testSalt)
	h.hub.Rnd = func() float64 { return .999999 }
	entry := newEdge(t, "entry", "http://entry.test")
	fp := entry.AccountFingerprint()
	s := joinPlacementNode(t, h, fp, identityStatusHandler("entry", config.KindNode, "entry-key", .4, .9, nil))
	reply := sendPlacementTurn(t, s, h.id, "session", "conversation", "", "", true)
	if reply.StatusCode != http.StatusConflict || reply.Header.Get(edge.HeaderServeLocal) != "1" {
		t.Fatalf("serve-local grant = %d %v", reply.StatusCode, reply.Header)
	}
	reopened := OpenHubPlacementJournal(path, h.id, testSalt)
	saved, found := reopened.lookup(movedKey("session", "conversation"))
	if !found || saved.account != reopened.account("entry", fp) {
		t.Fatal("source-account exposure was not durable at grant")
	}
}

func TestHubPlacementBoundsAndDegradedState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.jsonl")
	hubID := "fixture-hub"
	fp := newEdge(t, "entry", "http://entry.test").AccountFingerprint()
	j := openHubPlacementJournal(path, hubID, testSalt, 2)
	for _, id := range []string{"old", "middle", "next", "recent", "latest"} {
		if _, err := j.reserve(id, "entry", fp, false, true, false); err != nil {
			t.Fatal(err)
		}
	}
	j = openHubPlacementJournal(path, hubID, testSalt, 2)
	if entries, capacity, healthy := j.Snapshot(); entries != 2 || capacity != 2 || !healthy {
		t.Fatalf("journal state = %d/%d healthy=%t", entries, capacity, healthy)
	}
	if _, err := j.reserve("old", "entry", fp, false, false, false); !errors.Is(err, errPlacementMove) {
		t.Fatalf("evicted record must compact or refuse, got %v", err)
	}
	if _, err := j.reserve("latest", "entry", fp, false, false, false); err != nil {
		t.Fatalf("kept record should continue on its account: %v", err)
	}
	if _, err := j.reserve("latest", "other", fp, false, false, false); !errors.Is(err, errPlacementMove) {
		t.Fatalf("recorded account must disallow different route: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if _, err := j.reserve("latest", "entry", fp, false, false, false); !errors.Is(err, errPlacementState) {
		t.Fatalf("missing file during an existing reservation = %v", err)
	}
	if j.healthy() {
		t.Fatal("failed write was not observable")
	}
	if OpenHubPlacementJournal(path, hubID, testSalt).healthy() {
		t.Fatal("lost journal with existing .enabled marker was treated as new")
	}

	corruptPath := filepath.Join(t.TempDir(), "corrupt.jsonl")
	if !OpenHubPlacementJournal(corruptPath, hubID, testSalt).healthy() {
		t.Fatal("initialization failed")
	}
	if err := os.WriteFile(corruptPath, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	paths := []string{corruptPath, filepath.Join(t.TempDir(), "missing-directory", "placement.jsonl")}
	for _, badPath := range paths {
		h := newHubRig(t, hubID, .4, .9, []config.Peer{{ID: "entry", Token: "entry-token"}}, nil)
		h.hub.PlacementJournal = OpenHubPlacementJournal(badPath, hubID, testSalt)
		if h.hub.PlacementJournal.healthy() {
			t.Fatalf("invalid state %q was accepted", badPath)
		}
		s := joinPlacementNode(t, h, fp, http.NotFoundHandler())
		resp := sendPlacementTurn(t, s, h.id, "fresh", "fresh", "", "", true)
		if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get(edge.HeaderNotServed) != "1" {
			t.Fatalf("degraded journal response = %d %v", resp.StatusCode, resp.Header)
		}
		requireNoPlacementBody(t, h.up)
	}
}

func TestHubPlacementUndoKeepsOtherAttempts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.jsonl")
	j := openHubPlacementJournal(path, "hub-a", testSalt, 2)
	fp := newEdge(t, "entry", "http://entry.test").AccountFingerprint()
	undo, err := j.reserve("shared", "entry", fp, false, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := j.reserve("shared", "entry", fp, false, false, false); err != nil {
		t.Fatal(err)
	}
	undo()
	if _, found := j.lookup("shared"); !found {
		t.Fatal("a later attempt may already have reached the same account")
	}
	oldUndo, err := j.reserve("evicted", "entry", fp, false, true, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"other-a", "other-b", "evicted"} {
		if _, err := j.reserve(id, "entry", fp, false, true, false); err != nil {
			t.Fatal(err)
		}
	}
	oldUndo()
	reopened := openHubPlacementJournal(path, "hub-a", testSalt, 2)
	if proof, found := reopened.lookup("evicted"); !found || proof.account != j.account("entry", fp) {
		t.Fatal("a stale rollback erased a newer durable reservation")
	}
}

func TestHubPlacementFirstUpgradeRejectsUnprovenHistory(t *testing.T) {
	hubID := "fixture-hub"
	h := newHubRig(t, hubID, .4, .9, []config.Peer{{ID: "entry", Token: "entry-token"}}, nil)
	h.hub.PlacementJournal = OpenHubPlacementJournal(filepath.Join(t.TempDir(), "placement.jsonl"), hubID, testSalt)
	legacy := joinPlacementNode(t, h, "", http.NotFoundHandler())
	resp := sendPlacementTurn(t, legacy, hubID, "old-affinity", "old-conversation", "", "", true)
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get(edge.HeaderCompactionUnavailable) != "1" {
		t.Fatalf("unverified first marker = %d %v", resp.StatusCode, resp.Header)
	}
	requireNoPlacementBody(t, h.up)
	entryFP := newEdge(t, "entry", "http://entry.test").AccountFingerprint()
	s := joinPlacementNode(t, h, entryFP, http.NotFoundHandler())
	resp = sendPlacementTurn(t, s, hubID, "old-affinity", "older-conversation", "", hubID, false)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unproven same-Hub legacy hint = %d", resp.StatusCode)
	}
	requireNoPlacementBody(t, h.up)
}

func TestHubPlacementTenantRouteChangeAfterRestart(t *testing.T) {
	hubID := "fixture-hub"
	peers := []config.Peer{{ID: "entry", Token: "entry-token"}}
	fp := newEdge(t, "entry", "http://entry.test").AccountFingerprint()
	for _, tc := range []struct {
		name   string
		change func(*config.Provider)
	}{
		{"tenant path", func(p *config.Provider) { p.PathPrefix = "/tenant-b" }},
		{"tenant header", func(p *config.Provider) {
			p.ExtraHeaders = map[string]string{"X-Tenant": "b"}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "placement.jsonl")
			first := newHubRig(t, hubID, .4, .9, peers, nil)
			provider := config.Provider{
				BaseURL: first.up.srv.URL, PathPrefix: "/tenant-a", SessionHeader: "X-Opencode-Session",
				AuthHeader: "Authorization", AuthScheme: "Bearer", ExtraHeaders: map[string]string{"X-Tenant": "a"},
			}
			makeEdge := func(p config.Provider) *edge.Edge {
				t.Helper()
				e, err := edge.New(&config.Config{ID: hubID, KeyID: hubID, SessionSalt: testSalt, Provider: p}, "same-key")
				if err != nil {
					t.Fatal(err)
				}
				return e
			}
			first.hub.edge = makeEdge(provider)
			first.hub.PlacementJournal = OpenHubPlacementJournal(path, hubID, testSalt)
			s := joinPlacementNode(t, first, fp, http.NotFoundHandler())
			res := sendPlacementTurn(t, s, hubID, "session", "conv", "", "", true)
			if res.StatusCode != http.StatusOK {
				t.Fatalf("first placement = %d", res.StatusCode)
			}
			requirePlacementBody(t, first.up, true)
			_ = s.Close()
			_ = first.ln.Close()

			tc.change(&provider)
			restarted := newHubRig(t, hubID, .4, .9, peers, nil)
			restarted.hub.edge = makeEdge(provider)
			restarted.hub.PlacementJournal = OpenHubPlacementJournal(path, hubID, testSalt)
			s = joinPlacementNode(t, restarted, fp, http.NotFoundHandler())
			res = sendPlacementTurn(t, s, hubID, "session", "conv", "", hubID, false)
			if res.StatusCode != http.StatusServiceUnavailable || res.Header.Get(edge.HeaderCompactionUnavailable) != "1" {
				t.Fatalf("changed tenant route = %d %v", res.StatusCode, res.Header)
			}
			requireNoPlacementBody(t, first.up)
		})
	}
}

func TestHubPlacementRejectsTruncationAtRecordBoundary(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.jsonl")
	hubID := "hub-a"
	fp := newEdge(t, "entry", "http://entry.test").AccountFingerprint()
	j := OpenHubPlacementJournal(path, hubID, testSalt)
	if _, err := j.reserve("previous", "entry", fp, false, true, false); err != nil {
		t.Fatal(err)
	}
	oldSize := j.size
	if _, err := j.reserve("previous", "other", fp, true, false, false); err != nil {
		t.Fatal(err)
	}
	reopened := OpenHubPlacementJournal(path, hubID, testSalt)
	if proof, found := reopened.lookup("previous"); !reopened.healthy() || !found || proof.account != "" {
		t.Fatal("committed move did not survive reopen")
	}
	if err := os.Truncate(path, oldSize); err != nil {
		t.Fatal(err)
	}
	reopened = OpenHubPlacementJournal(path, hubID, testSalt)
	if reopened.healthy() {
		t.Fatal("a complete-record truncation resurrected earlier raw placement proof")
	}
	if _, err := reopened.reserve("previous", "entry", fp, false, true, false); !errors.Is(err, errPlacementState) {
		t.Fatalf("reservation after truncation = %v", err)
	}
}

func TestHubPlacementRejectsInvalidHopBeforeRecording(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.jsonl")
	h := newHubRig(t, "fixture-hub", .4, .9, nil, nil)
	h.hub.PlacementJournal = OpenHubPlacementJournal(path, h.id, testSalt)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(placementTestBody))
	req.Header.Set("X-Opencode-Session", "session")
	req.Header.Set(edge.HeaderHop, "2")
	reply := httptest.NewRecorder()
	h.hub.serveDirect(reply, req, "peer")
	if reply.Code != http.StatusLoopDetected {
		t.Fatalf("terminal hop = %d", reply.Code)
	}
	if entries, _, healthy := h.hub.PlacementJournal.Snapshot(); !healthy || entries != 0 {
		t.Fatalf("rejected hop mutated placement state: entries=%d, healthy=%t", entries, healthy)
	}
	requireNoPlacementBody(t, h.up)
}

// TestHubPlacementRowWithoutAccountIsNoEvidence covers a peer that announced no
// account fingerprint (a build before placement evidence): its first placement
// writes a row with no account, and a later turn must not be refused as a move.
// The row is rewritten once an attempt names an account.
func TestHubPlacementRowWithoutAccountIsNoEvidence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub-placement-state.jsonl")
	j := OpenHubPlacementJournal(path, "hub", testCluster)
	if !j.healthy() {
		t.Fatal("journal is not healthy")
	}
	key := movedKey("s1", "conv1")
	if _, err := j.reserve(key, "node-c", "", false, true, false); err != nil {
		t.Fatalf("first placement reservation: %v", err)
	}
	entry, found := j.lookup(key)
	if !found || entry.account == "" || entry.route == "" {
		t.Fatalf("entry = %+v; want a row that names the unverified route", entry)
	}
	if _, same := (&Hub{PlacementJournal: j}).restoredAccount(entry); same {
		t.Fatal("a row without an account fingerprint reported a verified account")
	}
	if _, err := j.reserve(key, "node-c", "", false, false, false); err != nil {
		t.Fatalf("a later turn was refused on a row without an account fingerprint: %v", err)
	}
}
