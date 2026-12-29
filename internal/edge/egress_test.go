package edge

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/egress"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/tunnel"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// closedLoopback returns an address nothing listens on.
func closedLoopback(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func newEgressEdge(t *testing.T, baseURL string) (*Edge, *egress.Tracker) {
	t.Helper()
	e, err := New(&config.Config{
		ID:          "node",
		KeyID:       "node",
		Provider:    config.Provider{BaseURL: baseURL, SessionHeader: "X-Opencode-Session"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	// Tests keep the same-account retry window short; the production default
	// is DefaultEgressRetryWindow.
	e.retryWindow = 40 * time.Millisecond
	e.retryBackoff = 5 * time.Millisecond
	tr := egress.New(3, time.Minute)
	e.SetEgress(tr)
	return e, tr
}

func relayedRequest() *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	return req.WithContext(tunnel.WithRelayed(req.Context()))
}

// A dial/DNS failure before any byte was written is a readable, marked 503, so
// another hub may retry it.
func TestPreConnectEgressFailureIsMarked503(t *testing.T) {
	e, tr := newEgressEdge(t, "http://"+closedLoopback(t))
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 (body %q)", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(HeaderNotServed); got != "1" {
		t.Fatalf("Not-Served = %q; want 1", got)
	}
	if got := rec.Header().Get(HeaderEgressFailed); got != "1" {
		t.Fatalf("Egress-Failed = %q; want 1", got)
	}
	if !strings.Contains(strings.ToLower(rec.Body.String()), "egress") {
		t.Fatalf("body = %q; want a readable egress failure", rec.Body.String())
	}
	if s := tr.Snapshot(); s.ConsecutiveFailures != 1 || !s.OK {
		t.Fatalf("tracker = %+v; want one recorded failure below the threshold", s)
	}
}

// A client-facing local error carries the same readable 503 but no internal
// retry markers.
func TestLocalEgressFailureDoesNotLeakMarkers(t *testing.T) {
	e, _ := newEgressEdge(t, "http://"+closedLoopback(t))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503", rec.Code)
	}
	for _, h := range []string{HeaderNotServed, HeaderEgressFailed} {
		if got := rec.Header().Get(h); got != "" {
			t.Fatalf("client saw internal marker %s=%q", h, got)
		}
	}
	if !strings.Contains(strings.ToLower(rec.Body.String()), "egress") {
		t.Fatalf("body = %q; want a readable failure", rec.Body.String())
	}
}

// An upstream HTTP response is passed through unchanged. It is never marked,
// even when the upstream forges internal headers, and it counts as an egress
// success.
func TestUpstream5xxPassesThroughUnmarked(t *testing.T) {
	var sawMarkers http.Header
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawMarkers = r.Header.Clone()
		w.Header().Set(HeaderNotServed, "1")
		w.Header().Set(HeaderEgressFailed, "1")
		w.Header().Set(HeaderPoolFull, "1")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, "upstream said no")
	}))
	defer up.Close()

	e, tr := newEgressEdge(t, up.URL)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d; want the upstream 502", rec.Code)
	}
	if got := rec.Body.String(); got != "upstream said no" {
		t.Fatalf("body = %q; want the upstream body", got)
	}
	for _, h := range []string{HeaderNotServed, HeaderEgressFailed, HeaderPoolFull} {
		if got := rec.Header().Get(h); got != "" {
			t.Fatalf("upstream forged %s reached the response", h)
		}
		if got := sawMarkers.Get(h); got != "" {
			t.Fatalf("request carried internal marker %s=%q upstream", h, got)
		}
	}
	s := tr.Snapshot()
	if !s.OK || s.ConsecutiveFailures != 0 {
		t.Fatalf("tracker = %+v; a 5xx must count as an egress success", s)
	}
	if s.LastSuccessAt.IsZero() {
		t.Fatal("the upstream response did not record a success")
	}
}

// A server that reads the request and then drops the connection is a post-write
// failure: no retry markers, an unmarked 502.
func TestPostWriteFailureIsNotMarked(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		hj, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			return
		}
		_ = conn.Close()
	}))
	defer up.Close()

	e, tr := newEgressEdge(t, up.URL)
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d; want 502 (body %q)", rec.Code, rec.Body.String())
	}
	for _, h := range []string{HeaderNotServed, HeaderEgressFailed} {
		if got := rec.Header().Get(h); got != "" {
			t.Fatalf("post-write failure carried %s=%q", h, got)
		}
	}
	if s := tr.Snapshot(); s.ConsecutiveFailures != 0 {
		t.Fatalf("tracker = %+v; a post-write failure must not count toward the cooldown", s)
	}
}

// A WroteRequest with an error still attempted a write, so it is not safely
// retryable and does not count toward the cooldown.
func TestWriteErrorIsNotRetryable(t *testing.T) {
	e, tr := newEgressEdge(t, "http://unused.example")
	var calls int
	e.client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		if trace := httptrace.ContextClientTrace(req.Context()); trace != nil && trace.WroteRequest != nil {
			trace.WroteRequest(httptrace.WroteRequestInfo{Err: errors.New("write failed")})
		}
		return nil, errors.New("connection reset after write")
	})}
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())

	if calls != 1 {
		t.Fatalf("upstream calls = %d; a post-write failure must not be retried", calls)
	}
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d; want 502 (body %q)", rec.Code, rec.Body.String())
	}
	for _, h := range []string{HeaderNotServed, HeaderEgressFailed} {
		if got := rec.Header().Get(h); got != "" {
			t.Fatalf("write failure carried %s=%q", h, got)
		}
	}
	if s := tr.Snapshot(); s.ConsecutiveFailures != 0 {
		t.Fatalf("tracker = %+v; a write failure must not count toward the cooldown", s)
	}
}

func TestRetryableEgressClassification(t *testing.T) {
	if !retryableEgress(false) {
		t.Fatal("a dial/DNS failure before the request was written must be retryable")
	}
	if retryableEgress(true) {
		t.Fatal("a failure after the request was written must not be retryable")
	}
}

// While the tracker is cooling the edge attempts exactly one half-open probe.
// A failed probe is marked so the relay can move the session; a success clears
// the cooldown without waiting for its expiry.
func TestCooldownSkipsTheUpstream(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	e, tr := newEgressEdge(t, "http://"+closedLoopback(t))
	tr.Now = func() time.Time { return now }
	for i := 0; i < 3; i++ {
		tr.Failure()
	}

	var calls int
	e.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("dial tcp: network is unreachable")
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}

	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 after a failed half-open probe", rec.Code)
	}
	if calls != 1 {
		t.Fatalf("upstream was dialed %d times during cooldown; want one half-open probe", calls)
	}
	if rec.Header().Get(HeaderEgressFailed) != "1" || rec.Header().Get(HeaderNotServed) != "1" {
		t.Fatalf("cooldown failure was not marked: %v", rec.Header())
	}

	// Once the re-entered cooldown expires, a success clears the count and the
	// account is usable again.
	now = now.Add(2 * time.Minute)
	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("half-open status = %d; want 200", rec.Code)
	}
	if calls != 2 {
		t.Fatalf("upstream calls = %d; want the one half-open attempt", calls)
	}
	if s := tr.Snapshot(); !s.OK || s.ConsecutiveFailures != 0 {
		t.Fatalf("tracker after a successful half-open attempt = %+v", s)
	}
}

// A caller that cancels does not make the upstream path look broken: many
// aborts must not cool a healthy account, while a real dial failure still does.
func TestCanceledCallerIsNotAnEgressFailure(t *testing.T) {
	e, tr := newEgressEdge(t, "http://"+closedLoopback(t))

	for i := 0; i < 3; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req = req.WithContext(tunnel.WithRelayed(ctx))
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("attempt %d status = %d; want an unmarked 502", i+1, rec.Code)
		}
		for _, h := range []string{HeaderNotServed, HeaderEgressFailed} {
			if got := rec.Header().Get(h); got != "" {
				t.Fatalf("attempt %d carried %s=%q", i+1, h, got)
			}
		}
	}
	if s := tr.Snapshot(); s.ConsecutiveFailures != 0 || !s.OK {
		t.Fatalf("tracker after canceled callers = %+v; want healthy", s)
	}

	// A genuine pre-connect failure on the same tracker still counts.
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("real dial status = %d; want 503", rec.Code)
	}
	if rec.Header().Get(HeaderEgressFailed) != "1" || rec.Header().Get(HeaderNotServed) != "1" {
		t.Fatalf("real dial markers missing: %v", rec.Header())
	}
	if s := tr.Snapshot(); s.ConsecutiveFailures != 1 {
		t.Fatalf("tracker after a real dial failure = %+v; want one failure", s)
	}
}

// A pre-connect failure is retried on the same account, so a short blip is
// served without a summary and without moving the session to another account.
func TestEgressFailureRetriesTheSameAccount(t *testing.T) {
	e, tr := newEgressEdge(t, "http://unused.example")
	e.retryWindow = 200 * time.Millisecond
	e.retryBackoff = 5 * time.Millisecond
	var calls int
	e.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		if calls < 3 {
			return nil, errors.New("dial tcp: network is unreachable")
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})}

	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 (body %q)", rec.Code, rec.Body.String())
	}
	if calls != 3 {
		t.Fatalf("upstream calls = %d; want 3 (two failures, then the retry)", calls)
	}
	if s := tr.Snapshot(); !s.OK || s.ConsecutiveFailures != 0 {
		t.Fatalf("tracker = %+v; a recovered retry must not fail the account", s)
	}
}

// After the window the edge stops retrying and marks the failure not served,
// so the relay moves the session only once the same account had its time.
func TestEgressRetryWindowExhaustedMarksNotServed(t *testing.T) {
	e, tr := newEgressEdge(t, "http://unused.example")
	e.retryWindow = 80 * time.Millisecond
	e.retryBackoff = 10 * time.Millisecond
	var calls int
	e.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("dial tcp: network is unreachable")
	})}

	start := time.Now()
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d; want 503 (body %q)", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(HeaderEgressFailed) != "1" || rec.Header().Get(HeaderNotServed) != "1" {
		t.Fatalf("window exhaustion was not marked: %v", rec.Header())
	}
	if calls < 2 {
		t.Fatalf("upstream calls = %d; the window must retry the same account", calls)
	}
	if elapsed < 60*time.Millisecond {
		t.Fatalf("elapsed = %s; the retry window was not honoured", elapsed)
	}
	if s := tr.Snapshot(); s.ConsecutiveFailures != 1 {
		t.Fatalf("tracker = %+v; the whole window must count as one failure", s)
	}
}

// A caller that goes away during the window stops the retries and is not an
// egress failure of the account.
func TestEgressRetryStopsWhenTheCallerCancels(t *testing.T) {
	e, tr := newEgressEdge(t, "http://unused.example")
	e.retryWindow = time.Second
	e.retryBackoff = 10 * time.Millisecond
	var calls int
	e.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("dial tcp: network is unreachable")
	})}

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req = req.WithContext(tunnel.WithRelayed(ctx))
	rec := httptest.NewRecorder()

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	e.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d; want an unmarked 502 (body %q)", rec.Code, rec.Body.String())
	}
	for _, h := range []string{HeaderNotServed, HeaderEgressFailed} {
		if got := rec.Header().Get(h); got != "" {
			t.Fatalf("canceled retry carried %s=%q", h, got)
		}
	}
	if calls < 2 || calls > 20 {
		t.Fatalf("upstream calls = %d; the retries should stop at the cancel", calls)
	}
	if s := tr.Snapshot(); s.ConsecutiveFailures != 0 || !s.OK {
		t.Fatalf("tracker after a canceled retry = %+v; want healthy", s)
	}
}

// A pre-connect egress failure followed by a retained 429 pass-through still
// counts toward the tracker, so the cooldown and /status reflect the failure.
func TestPending429PassThroughRecordsEgressFailure(t *testing.T) {
	const p1Body = `{"error":{"type":"quota_exceeded","message":"spent"}}`

	t.Run("pending pass-through after loop", func(t *testing.T) {
		p1 := newFakeUpstream(t, http.StatusTooManyRequests, p1Body)
		e := newMultiProviderEdge(t, p1.srv.URL, "http://"+closedLoopback(t), multiEdgeOptions{})
		e.retryWindow = 40 * time.Millisecond
		e.retryBackoff = 5 * time.Millisecond
		tr := egress.New(3, time.Minute)
		e.SetEgress(tr)

		rec := serveChat(e, chatRequest("sess-pending-egress", `{"model":"m"}`))
		if rec.Code != http.StatusTooManyRequests || rec.Body.String() != p1Body {
			t.Fatalf("response = %d %q, want 429 %q", rec.Code, rec.Body.String(), p1Body)
		}
		for _, h := range []string{HeaderNotServed, HeaderEgressFailed} {
			if got := rec.Header().Get(h); got != "" {
				t.Fatalf("429 pass-through carried egress marker %s=%q", h, got)
			}
		}
		s := tr.Snapshot()
		if s.ConsecutiveFailures != 1 || s.LastFailureAt.IsZero() {
			t.Fatalf("tracker = %+v; want one recorded failure with a timestamp", s)
		}
	})

	t.Run("pending pass-through when selection runs out", func(t *testing.T) {
		base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
		dir := t.TempDir()
		keyPath := writeTestKey(t, dir, "key", "sk-test-dummy")
		provider := func(name, baseURL string) config.Provider {
			return config.Provider{
				Name:            name,
				BaseURL:         baseURL,
				SessionHeader:   "X-Session-Id",
				RequestEncoding: "none",
				AuthHeader:      "Authorization",
				AuthScheme:      "Bearer",
				KeyFile:         keyPath,
				CooldownSeconds: 60,
			}
		}
		p1 := newFakeUpstream(t, http.StatusTooManyRequests, p1Body)
		p3 := newFakeUpstream(t, http.StatusOK, `{"provider":"p3"}`)
		e, err := New(&config.Config{
			ID:          "node-1",
			KeyID:       "node-1",
			SessionSalt: testSalt,
			Providers: []config.Provider{
				provider("p1", p1.srv.URL),
				provider("p2", "http://"+closedLoopback(t)),
				provider("p3", p3.srv.URL),
			},
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		e.retryWindow = 40 * time.Millisecond
		e.retryBackoff = 5 * time.Millisecond
		e.SetNow(fixedNow(base))
		e.SetProviderUsage("p3", meter.Snapshot{Weekly: meter.Window{Percent: 100}, FetchedAt: base}, nil)
		tr := egress.New(3, time.Minute)
		e.SetEgress(tr)

		rec := serveChat(e, chatRequest("sess-pending-egress-midloop", `{"model":"m"}`))
		if rec.Code != http.StatusTooManyRequests || rec.Body.String() != p1Body {
			t.Fatalf("response = %d %q, want 429 %q", rec.Code, rec.Body.String(), p1Body)
		}
		if p3.count() != 0 {
			t.Fatalf("weekly-full provider p3 was dialed %d times", p3.count())
		}
		s := tr.Snapshot()
		if s.ConsecutiveFailures != 1 || s.LastFailureAt.IsZero() {
			t.Fatalf("tracker = %+v; want one recorded failure with a timestamp", s)
		}
	})

	t.Run("non-pending egress failure still records", func(t *testing.T) {
		e := newMultiProviderEdge(t, "http://"+closedLoopback(t), "http://"+closedLoopback(t), multiEdgeOptions{})
		e.retryWindow = 40 * time.Millisecond
		e.retryBackoff = 5 * time.Millisecond
		tr := egress.New(3, time.Minute)
		e.SetEgress(tr)

		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, relayedRequest())
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503 (body %q)", rec.Code, rec.Body.String())
		}
		if rec.Header().Get(HeaderEgressFailed) != "1" || rec.Header().Get(HeaderNotServed) != "1" {
			t.Fatalf("egress failure markers missing: %v", rec.Header())
		}
		s := tr.Snapshot()
		if s.ConsecutiveFailures != 1 || s.LastFailureAt.IsZero() {
			t.Fatalf("tracker = %+v; want one recorded failure with a timestamp", s)
		}
	})
}

// A process-wide egress cooldown must not turn every provider on the node into
// an immediate 503. Each request gets one half-open probe: success clears the
// cooldown and serves the request normally.
func TestEgressCooldownHalfOpenProbeRecovers(t *testing.T) {
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.retryWindow = 40 * time.Millisecond
	e.retryBackoff = 5 * time.Millisecond
	tr := egress.New(2, time.Minute)
	e.SetEgress(tr)
	tr.Failure()
	tr.Failure()
	if tr.ServeLocal() {
		t.Fatal("tracker did not cool down")
	}

	rec := serveChat(e, chatRequest("sess-half-open-ok", `{"model":"m"}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("half-open probe status = %d %q; want 200", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 0 {
		t.Fatalf("requests = p1:%d p2:%d; want one half-open probe", p1.count(), p2.count())
	}
	if !tr.ServeLocal() {
		t.Fatal("a successful half-open probe did not clear the cooldown")
	}
}

// If the half-open probe still fails, do not retry for the full 45s window and
// do not hammer the other provider: report the marked 503 immediately so the
// relay can move this session to another node.
func TestEgressCooldownHalfOpenProbeFailsFast(t *testing.T) {
	e, tr := newEgressEdge(t, "http://"+closedLoopback(t))
	for i := 0; i < 3; i++ {
		tr.Failure()
	}
	if tr.ServeLocal() {
		t.Fatal("tracker did not cool down")
	}
	var calls int
	e.client = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("dial tcp: network is unreachable")
	})}

	start := time.Now()
	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, relayedRequest())
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d %q; want 503", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(HeaderEgressFailed) != "1" || rec.Header().Get(HeaderNotServed) != "1" {
		t.Fatalf("half-open failure markers missing: %v", rec.Header())
	}
	if calls != 1 {
		t.Fatalf("upstream calls = %d; want a single half-open probe", calls)
	}
	if elapsed > 30*time.Millisecond {
		t.Fatalf("half-open probe took %s; must fail fast during cooldown", elapsed)
	}
}

// Production retries the same account for the documented window; the test
// helper above shortens it only for tests.
func TestDefaultEgressRetryWindow(t *testing.T) {
	e, err := New(&config.Config{
		ID:          "node",
		KeyID:       "node",
		Provider:    config.Provider{BaseURL: "http://unused.example"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	if got := e.retryWindowValue(); got != 45*time.Second {
		t.Fatalf("default retry window = %s; want 45s", got)
	}
}
