package edge

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type recordingLocalBlockFwd struct {
	mu           sync.Mutex
	cleared      []string
	recorded     []string
	localBlocked bool
}

func (*recordingLocalBlockFwd) Target(string, string, int, bool) (string, bool, bool) {
	return "", false, false
}
func (*recordingLocalBlockFwd) Failover(context.Context, string, string, bool) string { return "" }
func (*recordingLocalBlockFwd) Forward(http.ResponseWriter, *http.Request, []byte, string) bool {
	return false
}
func (f *recordingLocalBlockFwd) ClearLocalProviderBlock(provider string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleared = append(f.cleared, provider)
}
func (f *recordingLocalBlockFwd) RecordLocalProvider(_, _ string, _ bool, provider string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recorded = append(f.recorded, provider)
}
func (f *recordingLocalBlockFwd) setLocalBlocked(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.localBlocked = v
}
func (f *recordingLocalBlockFwd) isLocalBlocked() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.localBlocked
}
func (f *recordingLocalBlockFwd) clearedCount(provider string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, p := range f.cleared {
		if p == provider {
			n++
		}
	}
	return n
}
func (f *recordingLocalBlockFwd) recordedLast() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.recorded) == 0 {
		return ""
	}
	return f.recorded[len(f.recorded)-1]
}

// An in-flight OpenDesign success that completes after an OpenDesign 429 must
// not clear the five-hour local block set by that 429. Otherwise the node
// router stops handing blocked sessions to a hub and loops on 503.
func TestInFlightOpenDesignSuccessDoesNotClearBlockAfter429(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var odCalls atomic.Int32
	odSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n := odCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			close(entered)
			<-release
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"provider":"open-design"}`)
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"type":"quota_exceeded"}}`)
	}))
	t.Cleanup(odSrv.Close)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, odSrv.URL, oc.srv.URL, multiEdgeOptions{})
	fwd := &recordingLocalBlockFwd{}
	e.SetForwarder(fwd)
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- serveChat(e, chatRequest("sess-inflight", body))
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight OpenDesign request never reached the upstream")
	}

	second := serveChat(e, chatRequest("sess-429", body))
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("429 fallback = %d %q", second.Code, second.Body.String())
	}
	e.provMu.Lock()
	blocked := e.providers[0].odBlocked
	e.provMu.Unlock()
	if !blocked {
		t.Fatal("OpenDesign 429 did not set the five-hour block")
	}

	close(release)
	first := <-firstDone
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("in-flight OpenDesign response = %d %q", first.Code, first.Body.String())
	}
	if got := fwd.clearedCount("open-design"); got != 0 {
		t.Fatalf("in-flight OpenDesign success cleared the local block %d times", got)
	}
}

// When the hub-selected provider hint is blocked before any attempt, the 503
// must name the blocked hint and must not label the usable fallback provider
// as "unavailable": no local fallback is tried on that request.
func TestHintBlockedReportsUsableProviderAsNotTried(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(func() time.Time { return now })
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	init := serveChat(e, chatRequest("sess-init", body))
	if init.Code != http.StatusOK || init.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("initial 429 fallback = %d %q", init.Code, init.Body.String())
	}
	// Advance past the short 429 cooldown while the five-hour block is active.
	now = base.Add(61 * time.Second)
	req := relayedChatRequest("sess-hinted", body)
	req.Header.Set(HeaderProviderHint, "open-design")
	rec := serveChat(e, req)
	text := rec.Body.String()
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("hinted blocked status = %d %q", rec.Code, text)
	}
	for _, want := range []string{
		"no provider is available",
		"open-design: blocked after rate limit (open_design_blocked)",
		"opencode-go: not tried: selected provider is unavailable (hint_unavailable)",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("503 body %q missing %q", text, want)
		}
	}
	if strings.Contains(text, "opencode-go: unavailable") {
		t.Fatalf("503 body mislabels usable opencode-go as unavailable: %q", text)
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("hinted blocked dialed providers: od=%d oc=%d; want 1/1", p1.count(), p2.count())
	}
}

// An OpenDesign 402 sets a provider cooldown, not the five-hour OpenDesign
// block. Its transparent fallback to opencode-go must still update the local
// provider record, otherwise the next turn stays pinned to OpenDesign and
// fails with 503 until the cooldown expires.
func TestOpenDesign402FallbackStillRecordsFallbackProvider(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusPaymentRequired, `{"type":"error","error":{"type":"insufficient_balance_error","message":"API wallet balance limit reached"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(func() time.Time { return now })
	fwd := &recordingLocalBlockFwd{}
	e.SetForwarder(fwd)
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	first := serveChat(e, chatRequest("sess-402", body))
	if first.Code != http.StatusOK || first.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("402 fallback = %d %q", first.Code, first.Body.String())
	}
	if got := fwd.recordedLast(); got != "opencode-go" {
		t.Fatalf("recorded fallback provider = %q; want opencode-go", got)
	}
	e.provMu.Lock()
	blocked := e.providers[0].odBlocked
	e.provMu.Unlock()
	if blocked {
		t.Fatal("a 402 must not set the five-hour OpenDesign block")
	}

	second := serveChat(e, chatRequest("sess-402", body))
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("next turn after 402 fallback = %d %q; want the recorded opencode-go", second.Code, second.Body.String())
	}
	if p1.count() != 1 || p2.count() != 2 {
		t.Fatalf("providers after 402 fallback = od:%d oc:%d; want 1/2", p1.count(), p2.count())
	}
}

// The 429 block reporter sets the node router's local block after releasing
// the edge's provider mutex. An in-flight 2xx that checks eligibility while
// the reporter is still pending must see the newer edge block and must not
// clear the router block when the reporter completes.
func TestInFlightOpenDesignSuccessCannotClearBlockBeforeReporter(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var odCalls atomic.Int32
	odSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n := odCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			close(entered)
			<-release
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"provider":"open-design"}`)
			return
		}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"type":"quota_exceeded"}}`)
	}))
	t.Cleanup(odSrv.Close)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, odSrv.URL, oc.srv.URL, multiEdgeOptions{})
	fwd := &recordingLocalBlockFwd{}
	e.SetForwarder(fwd)
	reporterEntered := make(chan struct{})
	reporterRelease := make(chan struct{})
	e.SetOpenDesignBlockReporter(func(string, time.Time) {
		close(reporterEntered)
		<-reporterRelease
		fwd.setLocalBlocked(true)
	})
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- serveChat(e, chatRequest("sess-inflight", body))
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight OpenDesign request never reached the upstream")
	}

	secondDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		secondDone <- serveChat(e, chatRequest("sess-429", body))
	}()
	select {
	case <-reporterEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("OpenDesign 429 reporter was not called")
	}

	close(release)
	first := <-firstDone
	if first.Code != http.StatusOK {
		t.Fatalf("in-flight response = %d %q", first.Code, first.Body.String())
	}
	close(reporterRelease)
	second := <-secondDone
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("429 fallback = %d %q", second.Code, second.Body.String())
	}
	if got := fwd.clearedCount("open-design"); got != 0 {
		t.Fatalf("in-flight OpenDesign success cleared the local block %d times", got)
	}
	if !fwd.isLocalBlocked() {
		t.Fatal("reporter did not establish the local block")
	}
}
