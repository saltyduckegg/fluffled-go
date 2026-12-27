package edge

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
)

// gzipBest compresses a body with the best level so a scanner cannot find its
// plaintext markers in the raw bytes by accident (a stored block would).
func gzipBest(t *testing.T, s string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := zw.Write([]byte(s)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// newGzipResponseUpstream serves one gzip-compressed response body for every
// request and counts the hits.
func newGzipResponseUpstream(t *testing.T, code int, plain, retryAfter string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	gz := gzipBest(t, plain)
	hits := &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		w.WriteHeader(code)
		_, _ = w.Write(gz)
	}))
	t.Cleanup(srv.Close)
	return srv, hits
}

func newSingleOpenDesignEdge(t *testing.T, upstreamURL string, edit func(*config.Provider)) *Edge {
	t.Helper()
	dir := t.TempDir()
	keyPath := writeTestKey(t, dir, "open-design.key", testKeyOne)
	p := config.Provider{
		Name:            "open-design",
		BaseURL:         upstreamURL,
		SessionHeader:   "X-Session-Id",
		RequestEncoding: "none",
		AuthHeader:      "Authorization",
		AuthScheme:      "Bearer",
		KeyFile:         keyPath,
		Model:           "deepseek-v4.1-flash-eco",
		CooldownSeconds: 60,
	}
	if edit != nil {
		edit(&p)
	}
	cfg := &config.Config{
		ID:          "node-1",
		KeyID:       "node-1",
		SessionSalt: testSalt,
		Providers:   []config.Provider{p},
	}
	e, err := New(cfg, "")
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestOpenDesignShortTerm429DoesNotBlockAndFallsBack(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"rate_limit_error","message":"concurrency burst"}}`)
	p1.setRetryAfter("2")
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(func() time.Time { return now })
	logs := captureLogs(t)
	var reported int32
	e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })

	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	rec := serveChat(e, chatRequest("sess-short", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("short 429 fallback = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d; want 1/1", p1.count(), p2.count())
	}
	if got := atomic.LoadInt32(&reported); got != 0 {
		t.Fatalf("block reporter calls = %d; want 0", got)
	}
	od := statusMap(t, e)["open-design"]
	if od["blocked"] != false || od["usable"] != false || od["reason"] != "rate_limited" ||
		od["cooling"] != true || od["cooldownUntil"] != base.Add(2*time.Second).Format(time.RFC3339) ||
		od["blockedUntil"] != nil || od["nextProbeAt"] != nil {
		t.Fatalf("open-design short 429 status = %v", od)
	}
	logText := logs.String()
	for _, want := range []string{
		"provider=open-design", "status=429", "branch=short_term_rate_limit",
		"rate_limit_error", `retry_after="2"`, "retry_after_state=valid",
		"cooldown=2s", "block=0s",
	} {
		if !strings.Contains(logText, want) {
			t.Fatalf("short 429 logs missing %q: %s", want, logText)
		}
	}

	// After the short cooldown a new session selects OpenDesign again.
	now = base.Add(3 * time.Second)
	p1.set(http.StatusOK, `{"provider":"open-design"}`)
	rec = serveChat(e, chatRequest("sess-after-short", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"open-design"}` {
		t.Fatalf("after cooldown = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 2 {
		t.Fatalf("open-design requests after cooldown = %d; want 2", p1.count())
	}
}

func TestOpenDesignShortTerm429LastProviderPassesThrough(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const body = `{"error":{"type":"rate_limit_error","message":"short burst"}}`
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, body)
	p1.setRetryAfter("2")
	e := newSingleOpenDesignEdge(t, p1.srv.URL, nil)
	e.SetNow(fixedNow(base))
	var reported int32
	e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })

	rec := serveChat(e, chatRequest("sess-last-short", `{"model":"m"}`))
	if rec.Code != http.StatusTooManyRequests || rec.Body.String() != body {
		t.Fatalf("last short 429 = %d %q; want 429 %q", rec.Code, rec.Body.String(), body)
	}
	if rec.Header().Get("Retry-After") != "2" {
		t.Fatalf("Retry-After = %q; want 2", rec.Header().Get("Retry-After"))
	}
	if got := atomic.LoadInt32(&reported); got != 0 {
		t.Fatalf("block reporter calls = %d; want 0", got)
	}
	od := statusMap(t, e)["open-design"]
	if od["blocked"] != false || od["cooling"] != true || od["reason"] != "rate_limited" ||
		od["cooldownUntil"] != base.Add(2*time.Second).Format(time.RFC3339) ||
		od["blockedUntil"] != nil {
		t.Fatalf("last short 429 status = %v", od)
	}
}

func TestOpenDesignWindow429BlocksAndFallsBack(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, `{"error":{"type":"model_window_limit"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(func() time.Time { return now })
	logs := captureLogs(t)
	var reported int32
	var reportedUntil time.Time
	e.SetOpenDesignBlockDeadlineReporter(func(_ string, _ time.Time, until time.Time) {
		atomic.AddInt32(&reported, 1)
		reportedUntil = until
	})

	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`
	rec := serveChat(e, chatRequest("sess-window", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("window 429 fallback = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d; want 1/1", p1.count(), p2.count())
	}
	if atomic.LoadInt32(&reported) != 1 || !reportedUntil.Equal(base.Add(5*time.Hour)) {
		t.Fatalf("reported=%d until=%s; want 1 call at %s", reported, reportedUntil, base.Add(5*time.Hour))
	}
	od := statusMap(t, e)["open-design"]
	wantUntil := base.Add(5 * time.Hour).UTC().Format(time.RFC3339)
	if od["blocked"] != true || od["usable"] != false ||
		od["blockedUntil"] != wantUntil || od["nextProbeAt"] != wantUntil {
		t.Fatalf("open-design window 429 status = %v; want block until %s", od, wantUntil)
	}
	if !strings.Contains(logs.String(), "branch=window_exhausted") ||
		!strings.Contains(logs.String(), "model_window_limit") {
		t.Fatalf("window 429 logs missing classification: %s", logs.String())
	}

	// After the short cooldown expires the long block still keeps OpenDesign
	// off the wire until its deadline.
	now = base.Add(61 * time.Second)
	rec = serveChat(e, chatRequest("sess-during-block", body))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("new session during block = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 {
		t.Fatalf("OpenDesign was contacted during its block: %d requests", p1.count())
	}
	if got := statusMap(t, e)["open-design"]["reason"]; got != "open_design_blocked" {
		t.Fatalf("open-design reason during block = %v", got)
	}
}

func TestOpenDesignWindowRetryAfterDurations(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		setHeader  bool
		header     string
		want       time.Duration
		huge       bool
		windowBody string
	}{
		{"delta seconds", true, "7200", 2 * time.Hour, false, `{"error":{"type":"model_window_limit"}}`},
		{"http date", true, base.Add(45 * time.Minute).Format(http.TimeFormat), 45 * time.Minute, false, `{"error":{"type":"model_window_limit"}}`},
		{"shorter than default", true, "300", 5 * time.Minute, false, `{"error":{"type":"model_window_limit"}}`},
		{"absent", false, "", 5 * time.Hour, false, `{"error":{"type":"model_window_limit"}}`},
		{"zero invalid", true, "0", 5 * time.Hour, false, `{"error":{"type":"model_window_limit"}}`},
		{"negative invalid", true, "-5", 5 * time.Hour, false, `{"error":{"type":"model_window_limit"}}`},
		{"malformed invalid", true, "soon", 5 * time.Hour, false, `{"error":{"type":"model_window_limit"}}`},
		{"past date invalid", true, base.Add(-time.Minute).Format(http.TimeFormat), 5 * time.Hour, false, `{"error":{"type":"model_window_limit"}}`},
		{"huge saturates", true, "999999999999999999999999", 0, true, `{"error":{"type":"model_window_limit"}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.windowBody)
			if tc.setHeader {
				p1.setRetryAfter(tc.header)
			}
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			rec := serveChat(e, chatRequest("sess-ra", `{"model":"m"}`))
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("fallback = %d %q", rec.Code, rec.Body.String())
			}
			od := statusMap(t, e)["open-design"]
			if od["blocked"] != true || od["blockedUntil"] == nil || od["nextProbeAt"] == nil {
				t.Fatalf("window block status = %v", od)
			}
			if od["blockedUntil"] != od["nextProbeAt"] {
				t.Fatalf("blockedUntil/nextProbeAt = %v/%v; want equal", od["blockedUntil"], od["nextProbeAt"])
			}
			got, err := time.Parse(time.RFC3339, od["blockedUntil"].(string))
			if err != nil {
				t.Fatalf("parse blockedUntil %v: %v", od["blockedUntil"], err)
			}
			if tc.huge {
				if !got.After(base) {
					t.Fatalf("huge Retry-After blockedUntil = %s; want after %s", got, base)
				}
				return
			}
			want := base.Add(tc.want).UTC().Format(time.RFC3339)
			if od["blockedUntil"] != want {
				t.Fatalf("blockedUntil = %v; want %s", od["blockedUntil"], want)
			}
		})
	}
}

func TestOpenDesignWindowRetryAtBodyAndPrecedence(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name         string
		header       string
		body         string
		configured   time.Duration
		want         time.Duration
		wantAfterNow bool
	}{
		{
			name: "error object retryAt",
			body: `{"error":{"type":"model_window_limit","retryAt":"` + base.Add(30*time.Minute).Format(time.RFC3339) + `"}}`,
			want: 30 * time.Minute,
		},
		{
			name: "top level retry_at",
			body: `{"retry_at":"` + base.Add(45*time.Minute).Format(time.RFC3339) + `","error":{"type":"model_limit_exceeded"}}`,
			want: 45 * time.Minute,
		},
		{
			name:   "header preferred over body retryAt",
			header: "7200",
			body:   `{"error":{"type":"model_window_limit","retryAt":"` + base.Add(30*time.Minute).Format(time.RFC3339) + `"}}`,
			want:   2 * time.Hour,
		},
		{
			name: "past retryAt falls back to default",
			body: `{"error":{"type":"model_window_limit","retryAt":"` + base.Add(-time.Minute).Format(time.RFC3339) + `"}}`,
			want: 5 * time.Hour,
		},
		{
			name: "malformed retryAt falls back to default",
			body: `{"error":{"type":"model_window_limit","retryAt":"not-a-time"}}`,
			want: 5 * time.Hour,
		},
		{
			name:       "missing retryAt falls back to configured default",
			body:       `{"error":{"type":"model_window_limit"}}`,
			configured: 120 * time.Second,
			want:       120 * time.Second,
		},
		{
			name:         "huge retryAt saturates",
			body:         `{"error":{"type":"model_window_limit","retryAt":"9999-12-31T23:59:59Z"}}`,
			wantAfterNow: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			if tc.header != "" {
				p1.setRetryAfter(tc.header)
			}
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			if tc.configured > 0 {
				e.openDesignBlock = tc.configured
			}
			serveChat(e, chatRequest("sess-retryat", `{"model":"m"}`))
			od := statusMap(t, e)["open-design"]
			if od["blocked"] != true {
				t.Fatalf("window block status = %v", od)
			}
			got, err := time.Parse(time.RFC3339, od["blockedUntil"].(string))
			if err != nil {
				t.Fatalf("parse blockedUntil: %v", err)
			}
			if tc.wantAfterNow {
				if !got.After(base) {
					t.Fatalf("huge retryAt deadline = %s; want after %s", got, base)
				}
				return
			}
			want := base.Add(tc.want).UTC().Format(time.RFC3339)
			if od["blockedUntil"] != want || od["nextProbeAt"] != want {
				t.Fatalf("blockedUntil/nextProbeAt = %v/%v; want %s", od["blockedUntil"], od["nextProbeAt"], want)
			}
		})
	}
}

func TestOpenDesign400WindowWithFallback(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusBadRequest, `{"error":{"type":"model_limit_exceeded","message":"Not charged"}}`)
	p1.setRetryAfter("300")
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))
	logs := captureLogs(t)
	var reported int32
	e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })

	rec := serveChat(e, chatRequest("sess-400-window", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("400 window fallback = %d %q", rec.Code, rec.Body.String())
	}
	if p1.count() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d; want 1/1", p1.count(), p2.count())
	}
	if atomic.LoadInt32(&reported) != 1 {
		t.Fatalf("block reporter calls = %d; want 1", atomic.LoadInt32(&reported))
	}
	od := statusMap(t, e)["open-design"]
	wantUntil := base.Add(300 * time.Second).UTC().Format(time.RFC3339)
	if od["blocked"] != true || od["blockedUntil"] != wantUntil || od["nextProbeAt"] != wantUntil ||
		od["cooling"] != true || od["cooldownUntil"] != wantUntil {
		t.Fatalf("400 window status = %v; want block+cooldown until %s", od, wantUntil)
	}
	logText := logs.String()
	for _, want := range []string{
		"provider=open-design", "status=400", "branch=window_exhausted",
		"model_limit_exceeded", "Not charged", `retry_after="300"`, "block=5m0s", "cooldown=5m0s",
	} {
		if !strings.Contains(logText, want) {
			t.Fatalf("400 window logs missing %q: %s", want, logText)
		}
	}
}

func TestOpenDesign400WindowCodeModelWindowLimitFallback(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	p1 := newFakeUpstream(t, http.StatusBadRequest, `{"error":{"code":"model_window_limit","message":"window exhausted"}}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))
	rec := serveChat(e, chatRequest("sess-400-window2", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("400 model_window_limit fallback = %d %q", rec.Code, rec.Body.String())
	}
	od := statusMap(t, e)["open-design"]
	wantUntil := base.Add(5 * time.Hour).UTC().Format(time.RFC3339)
	if od["blocked"] != true || od["blockedUntil"] != wantUntil {
		t.Fatalf("400 window status = %v; want blocked until %s", od, wantUntil)
	}
}

func TestOpenDesign400WindowLastProviderPassesThrough(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const body = `{"error":{"type":"model_window_limit","message":"Not charged"}}`
	p1 := newFakeUpstream(t, http.StatusBadRequest, body)
	p1.setRetryAfter("300")
	e := newSingleOpenDesignEdge(t, p1.srv.URL, nil)
	e.SetNow(fixedNow(base))
	var reported int32
	e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })

	rec := serveChat(e, chatRequest("sess-400-last", `{"model":"m"}`))
	if rec.Code != http.StatusBadRequest || rec.Body.String() != body {
		t.Fatalf("last 400 window = %d %q; want 400 %q", rec.Code, rec.Body.String(), body)
	}
	if rec.Header().Get("Retry-After") != "300" {
		t.Fatalf("Retry-After = %q; want 300", rec.Header().Get("Retry-After"))
	}
	if atomic.LoadInt32(&reported) != 1 {
		t.Fatalf("block reporter calls = %d; want 1", atomic.LoadInt32(&reported))
	}
	od := statusMap(t, e)["open-design"]
	wantUntil := base.Add(300 * time.Second).UTC().Format(time.RFC3339)
	if od["blocked"] != true || od["blockedUntil"] != wantUntil ||
		od["cooling"] != true || od["cooldownUntil"] != wantUntil {
		t.Fatalf("last 400 window status = %v; want block+cooldown until %s", od, wantUntil)
	}
}

func TestOpenDesignOrdinary400KeepsExistingBehavior(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	t.Run("generic 400 passes through without block", func(t *testing.T) {
		const body = `{"error":{"type":"invalid_request_error","message":"bad payload"}}`
		p1 := newFakeUpstream(t, http.StatusBadRequest, body)
		p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(base))
		logs := captureLogs(t)
		var reported int32
		e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })
		rec := serveChat(e, chatRequest("sess-400-generic", `{"model":"m"}`))
		if rec.Code != http.StatusBadRequest || rec.Body.String() != body {
			t.Fatalf("generic 400 = %d %q; want passthrough", rec.Code, rec.Body.String())
		}
		if p1.count() != 1 || p2.count() != 0 {
			t.Fatalf("requests = p1:%d p2:%d; want 1/0", p1.count(), p2.count())
		}
		if atomic.LoadInt32(&reported) != 0 {
			t.Fatalf("block reporter calls = %d; want 0", atomic.LoadInt32(&reported))
		}
		od := statusMap(t, e)["open-design"]
		if od["blocked"] != false || od["cooling"] != false || od["usable"] != true {
			t.Fatalf("generic 400 status = %v", od)
		}
		if !strings.Contains(logs.String(), "branch=bad_request") || !strings.Contains(logs.String(), "status=400") {
			t.Fatalf("generic 400 logs missing diagnostic: %s", logs.String())
		}
	})

	t.Run("400 plus Retry-After without window code stays normal 400", func(t *testing.T) {
		const body = `{"error":{"type":"invalid_request_error","message":"bad payload"}}`
		p1 := newFakeUpstream(t, http.StatusBadRequest, body)
		p1.setRetryAfter("300")
		p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(base))
		var reported int32
		e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })
		rec := serveChat(e, chatRequest("sess-400-ra", `{"model":"m"}`))
		if rec.Code != http.StatusBadRequest || rec.Body.String() != body {
			t.Fatalf("400+Retry-After = %d %q; want passthrough", rec.Code, rec.Body.String())
		}
		if p1.count() != 1 || p2.count() != 0 || atomic.LoadInt32(&reported) != 0 {
			t.Fatalf("400+Retry-After requests/reported = p1:%d p2:%d reported:%d", p1.count(), p2.count(), reported)
		}
		od := statusMap(t, e)["open-design"]
		if od["blocked"] != false || od["cooling"] != false {
			t.Fatalf("400+Retry-After status = %v", od)
		}
	})

	t.Run("provider invalid-request wrapper still falls back once without block", func(t *testing.T) {
		p1 := newFakeUpstream(t, http.StatusBadRequest, `{"code":"upstream_error","message":"The request could not be completed"}`)
		p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(base))
		var reported int32
		e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })
		rec := serveChat(e, chatRequest("sess-400-invalid", `{"model":"m"}`))
		if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
			t.Fatalf("invalid-request fallback = %d %q", rec.Code, rec.Body.String())
		}
		if p1.count() != 1 || p2.count() != 1 || atomic.LoadInt32(&reported) != 0 {
			t.Fatalf("invalid-request requests/reported = p1:%d p2:%d reported:%d", p1.count(), p2.count(), reported)
		}
		if statusMap(t, e)["open-design"]["blocked"] != false {
			t.Fatalf("invalid-request 400 set a block: %v", statusMap(t, e)["open-design"])
		}
	})
}

func TestOpenDesignLimitAbnormalBodiesConservative(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	bodies := []struct {
		name string
		body string
	}{
		{"empty", ""},
		{"non-json", "not json"},
		{"truncated json", `{"error":`},
		{"empty object", `{}`},
		{"null error", `{"error":{"type":null}}`},
		{"unknown type", `{"error":{"type":"something_unknown"}}`},
		{"oversized", `{"error":{"type":"rate_limit_error","message":"` + strings.Repeat("x", 2<<20) + `"}}`},
	}
	for _, tc := range bodies {
		t.Run("429 "+tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			var reported int32
			e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })
			start := time.Now()
			rec := serveChat(e, chatRequest("sess-abnormal-429", `{"model":"m"}`))
			if time.Since(start) > 2*time.Second {
				t.Fatalf("abnormal 429 took %s", time.Since(start))
			}
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("abnormal 429 fallback = %d %q", rec.Code, rec.Body.String())
			}
			if atomic.LoadInt32(&reported) != 0 {
				t.Fatalf("abnormal 429 reporter calls = %d; want 0", reported)
			}
			od := statusMap(t, e)["open-design"]
			if od["blocked"] != false || od["cooling"] != true || od["reason"] != "rate_limited" {
				t.Fatalf("abnormal 429 status = %v", od)
			}
		})
	}
	bodies400 := []struct {
		name string
		body string
	}{
		{"empty", ""},
		{"non-json", "not json"},
		{"truncated json", `{"error":`},
		{"empty object", `{}`},
		{"null error", `{"error":{"type":null}}`},
		{"oversized", strings.Repeat("y", 2<<20)},
	}
	for _, tc := range bodies400 {
		t.Run("400 "+tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusBadRequest, tc.body)
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			var reported int32
			e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })
			start := time.Now()
			rec := serveChat(e, chatRequest("sess-abnormal-400", `{"model":"m"}`))
			if time.Since(start) > 2*time.Second {
				t.Fatalf("abnormal 400 took %s", time.Since(start))
			}
			if rec.Code != http.StatusBadRequest || rec.Body.String() != tc.body {
				t.Fatalf("abnormal 400 = %d bodylen=%d; want 400 len %d", rec.Code, rec.Body.Len(), len(tc.body))
			}
			if atomic.LoadInt32(&reported) != 0 {
				t.Fatalf("abnormal 400 reporter calls = %d; want 0", reported)
			}
			od := statusMap(t, e)["open-design"]
			if od["blocked"] != false || od["cooling"] != false {
				t.Fatalf("abnormal 400 status = %v", od)
			}
		})
	}
}

func TestSlowOpenDesign400WindowFallsBackPromptly(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	hits := atomic.Int32{}
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "300")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"type":"model_limit_exceeded","message":"Not charged"}}`)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		unblock()
		slow.Close()
	})
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, slow.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))
	var reported int32
	e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		done <- serveChat(e, chatRequest("sess-slow-400", `{"model":"m"}`))
	}()
	var rec *httptest.ResponseRecorder
	select {
	case rec = <-done:
	case <-time.After(2 * time.Second):
		unblock()
		t.Fatal("request blocked on slow 400 window body instead of falling back")
	}
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("slow 400 window fallback = %d %q", rec.Code, rec.Body.String())
	}
	if hits.Load() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d; want 1/1", hits.Load(), p2.count())
	}
	if atomic.LoadInt32(&reported) != 1 {
		t.Fatalf("block reporter calls = %d; want 1", atomic.LoadInt32(&reported))
	}
	od := statusMap(t, e)["open-design"]
	wantUntil := base.Add(300 * time.Second).UTC().Format(time.RFC3339)
	if od["blocked"] != true || od["blockedUntil"] != wantUntil {
		t.Fatalf("slow 400 window status = %v; want block until %s", od, wantUntil)
	}
}

func TestOpenDesignLimitLogSanitizationAndTruncation(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	now := base
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, "")
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(func() time.Time { return now })
	logs := captureLogs(t)

	secretBody := `{"error":{"type":"rate_limit_error","message":"diagnostic-keep ` + testKeyOne + ` ` + testKeyTwo + ` Bearer sk-secret-token Cookie: session=topsecret base=` + p1.srv.URL + `"}}`
	p1.set(http.StatusTooManyRequests, secretBody)
	rec := serveChat(e, chatRequest("sess-redact", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("redact fallback = %d %q", rec.Code, rec.Body.String())
	}
	logText := logs.String()
	for _, leaked := range []string{testKeyOne, testKeyTwo, "sk-secret-token", "topsecret", p1.srv.URL} {
		if strings.Contains(logText, leaked) {
			t.Fatalf("logs leaked %q: %s", leaked, logText)
		}
	}
	if strings.Contains(providerStatusesJSON(t, e), testKeyOne) || strings.Contains(providerStatusesJSON(t, e), testKeyTwo) {
		t.Fatal("status leaked a configured key")
	}
	if !strings.Contains(logText, "[redacted]") || !strings.Contains(logText, "diagnostic-keep") {
		t.Fatalf("logs missing redaction marker or diagnostic text: %s", logText)
	}

	// A body much larger than the log cap is truncated with a marker.
	logs = captureLogs(t)
	now = base.Add(2 * time.Minute)
	p1.set(http.StatusTooManyRequests, `{"error":{"type":"rate_limit_error","message":"`+strings.Repeat("z", 20000)+`"}}`)
	rec = serveChat(e, chatRequest("sess-trunc-log", `{"model":"m"}`))
	if rec.Code != http.StatusOK {
		t.Fatalf("truncated log fallback = %d", rec.Code)
	}
	logText = logs.String()
	if !strings.Contains(logText, "...") || strings.Contains(logText, strings.Repeat("z", 600)) {
		t.Fatalf("oversized error body not truncated in logs: %s", logText)
	}
}

func TestInFlightOpenDesignSuccessDoesNotClearBlockAfter400Window(t *testing.T) {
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
		w.Header().Set("Retry-After", "300")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"type":"model_limit_exceeded","message":"Not charged"}}`)
	}))
	t.Cleanup(odSrv.Close)
	oc := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, odSrv.URL, oc.srv.URL, multiEdgeOptions{})
	fwd := &recordingLocalBlockFwd{}
	e.SetForwarder(fwd)
	body := `{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		firstDone <- serveChat(e, chatRequest("sess-inflight-400", body))
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight OpenDesign request never reached the upstream")
	}

	second := serveChat(e, chatRequest("sess-400-window-race", body))
	if second.Code != http.StatusOK || second.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("400 window fallback = %d %q", second.Code, second.Body.String())
	}
	e.provMu.Lock()
	blocked := e.providers[0].odBlocked
	e.provMu.Unlock()
	if !blocked {
		t.Fatal("OpenDesign 400 window exhaustion did not set the block")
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

func TestParseRetryAfterTable(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		val  string
		want time.Duration
		ok   bool
	}{
		{"seconds", "5", 5 * time.Second, true},
		{"plus seconds", "+5", 5 * time.Second, true},
		{"http date", base.Add(45 * time.Second).Format(http.TimeFormat), 45 * time.Second, true},
		{"empty", "", 0, false},
		{"zero", "0", 0, false},
		{"negative", "-1", 0, false},
		{"malformed", "soon", 0, false},
		{"past date", base.Add(-time.Minute).Format(http.TimeFormat), 0, false},
		{"overflow saturates", "999999999999999999999999", time.Duration(1<<63 - 1), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseRetryAfter(tc.val, base)
			if ok != tc.ok || got != tc.want {
				t.Fatalf("parseRetryAfter(%q) = %s,%v; want %s,%v", tc.val, got, ok, tc.want, tc.ok)
			}
		})
	}
}

func TestClassifyOpenDesignLimitSignals(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	future := base.Add(20 * time.Minute).Format(time.RFC3339)
	cases := []struct {
		name   string
		status int
		body   string
		window bool
	}{
		{"429 rate_limit_error with long wait stays short", 429, `{"error":{"type":"rate_limit_error","message":"burst"}}`, false},
		{"429 rate_limit_error even with window word in message", 429, `{"error":{"type":"rate_limit_error","message":"model_window_limit"}}`, false},
		{
			"429 nested rate_limit_error under a generic top-level type stays short",
			429,
			`{"type":"error","error":{"type":"rate_limit_error","message":"model_window_limit"}}`,
			false,
		},
		{
			"429 nested rate_limit_error under a generic top-level code stays short",
			429,
			`{"code":"error","error":{"type":"rate_limit_error","message":"quota_exceeded"}}`,
			false,
		},
		{"429 nested window code under a generic top-level type", 429, `{"type":"error","error":{"type":"model_window_limit"}}`, true},
		{"429 model_window_limit", 429, `{"error":{"type":"model_window_limit"}}`, true},
		{"429 model_limit_exceeded", 429, `{"error":{"code":"model_limit_exceeded"}}`, true},
		{"429 quota_exceeded", 429, `{"error":{"type":"quota_exceeded"}}`, true},
		{"429 window wording", 429, `{"error":{"message":"weekly window exhausted"}}`, true},
		{"429 concurrency wording", 429, `{"error":{"message":"too many concurrent requests"}}`, false},
		{"429 chinese concurrency wording", 429, `{"error":{"message":"并发请求过多"}}`, false},
		{"429 unknown", 429, `{"error":{"type":"something_else"}}`, false},
		{"429 empty", 429, ``, false},
		{"400 model_limit_exceeded", 400, `{"error":{"type":"model_limit_exceeded"}}`, true},
		{"400 model_window_limit in code", 400, `{"error":{"code":"model_window_limit"}}`, true},
		{"400 rate_limit_error is not window", 400, `{"error":{"type":"rate_limit_error"}}`, false},
		{"400 with retryAt but no window code", 400, `{"retryAt":"` + future + `","error":{"type":"invalid_request_error"}}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyOpenDesignLimit(tc.status, []byte(tc.body), base)
			if got.Window != tc.window {
				t.Fatalf("window = %v; want %v (%+v)", got.Window, tc.window, got)
			}
		})
	}

	decision := classifyOpenDesignLimit(429, []byte(`{"error":{"type":"model_window_limit","retryAt":"`+future+`"}}`), base)
	if !decision.Window || !decision.RetryAt.Equal(base.Add(20*time.Minute)) {
		t.Fatalf("retryAt decision = %+v", decision)
	}
	past := classifyOpenDesignLimit(429, []byte(`{"error":{"type":"model_window_limit","retryAt":"`+base.Add(-time.Minute).Format(time.RFC3339)+`"}}`), base)
	if !past.RetryAt.IsZero() {
		t.Fatalf("past retryAt accepted: %+v", past)
	}
}

// F1 regression: a top-level generic "error" wrapper field must not shadow the
// nested error.type, so a rate_limit_error body keeps the short-term cooldown
// even when its message names a window code.
func TestOpenDesignTopLevelErrorTypeDoesNotShadowNestedRateLimit(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const body = `{"type":"error","error":{"type":"rate_limit_error","message":"model_window_limit"}}`
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, body)
	p1.setRetryAfter("7200")
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))
	logs := captureLogs(t)
	var reported int32
	e.SetOpenDesignBlockDeadlineReporter(func(string, time.Time, time.Time) { atomic.AddInt32(&reported, 1) })

	rec := serveChat(e, chatRequest("sess-top-type", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("top-level type fallback = %d %q", rec.Code, rec.Body.String())
	}
	if got := atomic.LoadInt32(&reported); got != 0 {
		t.Fatalf("block deadline reporter calls = %d; want 0", got)
	}
	od := statusMap(t, e)["open-design"]
	wantCooldown := base.Add(2 * time.Hour).UTC().Format(time.RFC3339)
	if od["blocked"] != false || od["cooling"] != true || od["cooldownUntil"] != wantCooldown ||
		od["blockedUntil"] != nil || od["nextProbeAt"] != nil {
		t.Fatalf("top-level type status = %v; want short cooldown until %s without a block", od, wantCooldown)
	}
	logText := logs.String()
	if !strings.Contains(logText, "branch=short_term_rate_limit") || !strings.Contains(logText, "signal=rate_limit_error") {
		t.Fatalf("top-level type logs missing short-term classification: %s", logText)
	}
	if strings.Contains(logText, "branch=window_exhausted") {
		t.Fatalf("top-level type logged a window block: %s", logText)
	}
	decision := classifyOpenDesignLimit(http.StatusTooManyRequests, []byte(body), base)
	if decision.Window || decision.Branch != openDesignBranchShortTerm || decision.Signal != "rate_limit_error" {
		t.Fatalf("decision = %+v; want short-term rate_limit_error", decision)
	}
}

// F2 regression: an Authorization value with a scheme word and multiple
// whitespace-separated Cookie pairs must be fully redacted while non-secret
// diagnostic text stays.
func TestOpenDesignLimitSanitizerRedactsMultiWordCredentials(t *testing.T) {
	e := &Edge{}
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "basic authorization and multi-pair cookie",
			body:    `{"error":{"message":"Authorization: Basic dXNlcjpwYXNz; Cookie: session=firstsecret; token=secondsecret"}}`,
			secrets: []string{"dXNlcjpwYXNz", "firstsecret", "secondsecret"},
			keep:    []string{"Authorization=[redacted]", "Cookie=[redacted]"},
		},
		{
			name:    "token scheme keeps diagnostic text",
			body:    `{"error":{"type":"rate_limit_error","message":"diagnostic-keep Authorization: Token tokensecret123; Cookie: a=1; b=2; c=3"}}`,
			secrets: []string{"tokensecret123", "a=1", "b=2", "c=3"},
			keep:    []string{"diagnostic-keep", "rate_limit_error", "Authorization=[redacted]", "Cookie=[redacted]"},
		},
		{
			name:    "cookie pairs only",
			body:    `{"error":{"message":"Cookie: session=topsecret; refresh=refreshsecret"}}`,
			secrets: []string{"topsecret", "refreshsecret"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "x-api-key value",
			body:    `{"error":{"message":"diagnostic-keep X-Api-Key: supersecretkey"}}`,
			secrets: []string{"supersecretkey"},
			keep:    []string{"diagnostic-keep", "X-Api-Key=[redacted]"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(got, keep) {
					t.Fatalf("sanitized body lost %q: %s", keep, got)
				}
			}
			if !strings.Contains(got, "[redacted]") {
				t.Fatalf("sanitized body has no redaction marker: %s", got)
			}
		})
	}
}

// F2 regression end to end: the logged 429 body never contains the Basic
// credential payload or a later Cookie pair's value.
func TestOpenDesignLimitLogsNeverContainMultiWordCredentials(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const body = `{"error":{"type":"rate_limit_error","message":"Authorization: Basic dXNlcjpwYXNz; Cookie: session=firstsecret; token=secondsecret"}}`
	p1 := newFakeUpstream(t, http.StatusTooManyRequests, body)
	p1.setRetryAfter("2")
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))
	logs := captureLogs(t)

	rec := serveChat(e, chatRequest("sess-multi-word-redact", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("redact fallback = %d %q", rec.Code, rec.Body.String())
	}
	logText := logs.String()
	for _, leaked := range []string{"dXNlcjpwYXNz", "firstsecret", "secondsecret"} {
		if strings.Contains(logText, leaked) {
			t.Fatalf("logs leaked %q: %s", leaked, logText)
		}
	}
	if !strings.Contains(logText, "[redacted]") {
		t.Fatalf("logs missing redaction marker: %s", logText)
	}
}

// Quoted Bearer, Digest/AWS4 parameterized Authorization and quoted Cookie
// values must be redacted completely in both JSON-escaped and raw plain-text
// bodies, while diagnostic text and header names stay.
func TestOpenDesignLimitSanitizerRedactsQuotedAndParameterizedCredentials(t *testing.T) {
	e := &Edge{}
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "json quoted bearer",
			body:    `{"error":{"type":"rate_limit_error","message":"Authorization: Bearer \"bearertokensecret\""}}`,
			secrets: []string{"bearertokensecret"},
			keep:    []string{"rate_limit_error", "Authorization=[redacted]", "[redacted]"},
		},
		{
			name:    "json quoted bearer bracket values",
			body:    `{"error":{"type":"rate_limit_error","message":"Authorization: Bearer \"bearer}token]secret\"","detail":"diagnostic-keep"}}`,
			secrets: []string{"bearer}token]secret", "token]secret"},
			keep:    []string{"rate_limit_error", "Authorization=[redacted]", "diagnostic-keep"},
		},
		{
			name:    "raw quoted bearer",
			body:    `Authorization: Bearer "bearertokensecret"`,
			secrets: []string{"bearertokensecret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "raw bearer bracket value",
			body:    `Authorization: Bearer bearer}token]secret`,
			secrets: []string{"bearer}token]secret", "token]secret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "json digest authorization",
			body:    `{"error":{"type":"rate_limit_error","message":"Authorization: Digest username=\"alice\", response=\"deadbeefsecret\", nonce=\"abc123\""}}`,
			secrets: []string{"alice", "deadbeefsecret", "abc123"},
			keep:    []string{"rate_limit_error", "Authorization=[redacted]"},
		},
		{
			name:    "json digest authorization bracket values",
			body:    `{"error":{"type":"rate_limit_error","message":"Authorization: Digest username=\"alice}\", response=\"dead}beef]secret\", nonce=\"abc]123\"","detail":"diagnostic-keep"}}`,
			secrets: []string{"alice}", "dead}beef]secret", "abc]123"},
			keep:    []string{"rate_limit_error", "Authorization=[redacted]", "diagnostic-keep"},
		},
		{
			name:    "raw digest authorization",
			body:    `Authorization: Digest username="alice", response="deadbeefsecret", nonce="abc123"`,
			secrets: []string{"alice", "deadbeefsecret", "abc123"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "raw digest authorization bracket values",
			body:    `Authorization: Digest username=alice}, response=dead}beef]secret, nonce=abc]123`,
			secrets: []string{"alice}", "dead}beef]secret", "abc]123"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "json aws4 authorization signature",
			body:    `{"error":{"message":"Authorization: AWS4-HMAC-SHA256 Credential=AKID/20261226/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=signaturesecret"}}`,
			secrets: []string{"AKID/20261226", "signaturesecret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "json aws4 authorization signature bracket values",
			body:    `{"error":{"message":"Authorization: AWS4-HMAC-SHA256 Credential=AKID/20261226/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=sig}nature]secret","detail":"diagnostic-keep"}}`,
			secrets: []string{"AKID/20261226", "sig}nature]secret", "nature]secret"},
			keep:    []string{"Authorization=[redacted]", "diagnostic-keep"},
		},
		{
			name:    "raw aws4 authorization signature",
			body:    `Authorization: AWS4-HMAC-SHA256 Credential=AKID/20261226/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=signaturesecret`,
			secrets: []string{"AKID/20261226", "signaturesecret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "raw aws4 authorization signature bracket values",
			body:    `Authorization: AWS4-HMAC-SHA256 Credential=AKID/20261226/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=sig}nature]secret`,
			secrets: []string{"AKID/20261226", "sig}nature]secret", "nature]secret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "json quoted cookie pairs",
			body:    `{"error":{"type":"rate_limit_error","message":"Cookie: session=\"firstsecret\"; token=\"secondsecret\""}}`,
			secrets: []string{"firstsecret", "secondsecret"},
			keep:    []string{"rate_limit_error", "Cookie=[redacted]"},
		},
		{
			name:    "json quoted cookie pairs bracket values",
			body:    `{"error":{"type":"rate_limit_error","message":"Cookie: session=\"abc}def\"; token=\"second]tail\"","detail":"diagnostic-keep"}}`,
			secrets: []string{"abc}def", "second]tail"},
			keep:    []string{"rate_limit_error", "Cookie=[redacted]", "diagnostic-keep"},
		},
		{
			name:    "raw quoted cookie pairs",
			body:    `Cookie: session="firstsecret"; token="secondsecret"`,
			secrets: []string{"firstsecret", "secondsecret"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "raw cookie value with quoted semicolon",
			body:    `Cookie: a=1; session="x;y"; z=2`,
			secrets: []string{"a=1", "x;y", "z=2"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "raw cookie bracket values",
			body:    `Cookie: a=1; session="x}y]z"; token=tail}secret]end`,
			secrets: []string{"a=1", "x}y]z", "tail}secret]end", "secret]end"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "json diagnostic fields after credential stay",
			body:    `{"error":{"type":"rate_limit_error","message":"Authorization: Bearer \"bearertokensecret\"","detail":"diagnostic-keep"}}`,
			secrets: []string{"bearertokensecret"},
			keep:    []string{"rate_limit_error", "Authorization=[redacted]", "diagnostic-keep"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(got, keep) {
					t.Fatalf("sanitized body lost %q: %s", keep, got)
				}
			}
			if !strings.Contains(got, "[redacted]") {
				t.Fatalf("sanitized body has no redaction marker: %s", got)
			}
		})
	}
}

// End-to-end log regression: a 429 body carrying a quoted Bearer, Digest
// Authorization or quoted Cookie value is logged only redacted.
func TestOpenDesignLimitLogsRedactQuotedAndParameterizedCredentials(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "quoted bearer",
			body:    `{"error":{"type":"rate_limit_error","message":"Authorization: Bearer \"bearertokensecret\""}}`,
			secrets: []string{"bearertokensecret"},
			keep:    []string{"branch=short_term_rate_limit", "Authorization=[redacted]"},
		},
		{
			name:    "digest authorization",
			body:    `{"error":{"type":"rate_limit_error","message":"Authorization: Digest username=\"alice\", response=\"deadbeefsecret\", nonce=\"abc123\""}}`,
			secrets: []string{"deadbeefsecret", "alice", "abc123"},
			keep:    []string{"branch=short_term_rate_limit", "Authorization=[redacted]"},
		},
		{
			name:    "quoted cookie pairs",
			body:    `{"error":{"type":"rate_limit_error","message":"Cookie: session=\"firstsecret\"; token=\"secondsecret\""}}`,
			secrets: []string{"firstsecret", "secondsecret"},
			keep:    []string{"branch=short_term_rate_limit", "Cookie=[redacted]"},
		},
		{
			name:    "quoted bearer bracket characters",
			body:    `{"error":{"type":"rate_limit_error","message":"Authorization: Bearer \"bearer}token]secret\""}}`,
			secrets: []string{"bearer}token]secret", "token]secret"},
			keep:    []string{"branch=short_term_rate_limit", "Authorization=[redacted]"},
		},
		{
			name:    "quoted cookie pairs bracket characters",
			body:    `{"error":{"type":"rate_limit_error","message":"Cookie: session=\"abc}def\"; token=\"second]tail\""}}`,
			secrets: []string{"abc}def", "second]tail"},
			keep:    []string{"branch=short_term_rate_limit", "Cookie=[redacted]"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			p1.setRetryAfter("2")
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			logs := captureLogs(t)

			rec := serveChat(e, chatRequest("sess-quoted-redact", `{"model":"m"}`))
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("credential fallback = %d %q", rec.Code, rec.Body.String())
			}
			logText := logs.String()
			for _, secret := range tc.secrets {
				if strings.Contains(logText, secret) {
					t.Fatalf("logs leaked %q: %s", secret, logText)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(logText, keep) {
					t.Fatalf("logs missing %q: %s", keep, logText)
				}
			}
		})
	}
}

// Credentials whose value is folded onto the next line, in plain text or
// pretty-printed JSON, must be redacted while diagnostic text stays.
func TestOpenDesignLimitSanitizerRedactsNextLineCredentials(t *testing.T) {
	e := &Edge{}
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "folded plain text authorization and cookie",
			body:    "gateway rejected the request\nAuthorization:\n Basic dXNlcjpwYXNzd29yZA==\nCookie:\n session=sessioncookievalue123\n",
			secrets: []string{"dXNlcjpwYXNzd29yZA==", "sessioncookievalue123"},
			keep:    []string{"gateway rejected the request", "Authorization=[redacted]", "Cookie=[redacted]"},
		},
		{
			name:    "folded plain text digest authorization",
			body:    "Authorization:\n Digest username=\"alice\", response=\"deadbeefsecret\"\n",
			secrets: []string{"deadbeefsecret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "pretty printed json authorization value on next line",
			body:    "{\n  \"request\": {\n    \"headers\": {\n      \"Authorization\":\n        \"Basic dXNlcjpwYXNzd29yZA==\"\n    }\n  }\n}",
			secrets: []string{"dXNlcjpwYXNzd29yZA=="},
			keep:    []string{"Authorization=[redacted]", "request", "headers"},
		},
		{
			name:    "pretty printed json cookie value on next line",
			body:    "{\n  \"Cookie\":\n    \"session=sessioncookievalue123\",\n  \"type\": \"model_window_limit\",\n  \"message\": \"diagnostic-keep\"\n}",
			secrets: []string{"sessioncookievalue123"},
			keep:    []string{"Cookie=[redacted]", "model_window_limit", "diagnostic-keep"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(got, keep) {
					t.Fatalf("sanitized body lost %q: %s", keep, got)
				}
			}
			if !strings.Contains(got, "[redacted]") {
				t.Fatalf("sanitized body has no redaction marker: %s", got)
			}
		})
	}
}

// A credential header with no value at all must not be matched, including
// across a line break or before a JSON closing bracket.
func TestOpenDesignLimitSanitizerLeavesMissingCredentialValues(t *testing.T) {
	e := &Edge{}
	for _, body := range []string{
		"Authorization:",
		"Authorization: ",
		"Authorization:\n",
		"Authorization:\n  \n",
		"Authorization:\n}",
		"Authorization: \"",
		`{"Authorization": ""}`,
		"Cookie=",
		"api_key=;",
	} {
		got := e.sanitizeLimitBody([]byte(body))
		if strings.Contains(got, "[redacted]") {
			t.Fatalf("missing credential value %q was redacted: %s", body, got)
		}
	}
}

// Round-4 regressions: bracket/brace plain-text prefixes, leading-separator
// values, diagnostic lines after empty headers, unescaped quotes in malformed
// JSON-like bodies, empty headers before another credential header, and quoted
// values starting on the next line are all redacted or preserved correctly.
func TestOpenDesignLimitSanitizerRound4Regressions(t *testing.T) {
	e := &Edge{}
	cases := []struct {
		name       string
		body       string
		secrets    []string
		keep       []string
		noRedacted bool
	}{
		{
			name:    "C1 bracket plain digest",
			body:    `[open-design] request rejected: Authorization: Digest username="alice", response="deadbeefsecret", nonce="abc123"`,
			secrets: []string{"deadbeefsecret", "alice", "abc123"},
			keep:    []string{"[open-design] request rejected:", "Authorization=[redacted]"},
		},
		{
			name:    "C1 brace plain bearer",
			body:    `{gateway} rejected: Authorization: Bearer "bearertokensecret"`,
			secrets: []string{"bearertokensecret"},
			keep:    []string{"{gateway} rejected:", "Authorization=[redacted]"},
		},
		{
			name:    "C1 bracket plain quoted cookie",
			body:    `[warn] Cookie: session="firstsecret"; token="secondsecret"`,
			secrets: []string{"firstsecret", "secondsecret"},
			keep:    []string{"[warn]", "Cookie=[redacted]"},
		},
		{
			name:    "C1 redacted prefix plain digest",
			body:    "[redacted]/v1/inference rejected\nAuthorization: Digest username=\"alice\", response=\"deadbeefsecret\"",
			secrets: []string{"deadbeefsecret", "alice"},
			keep:    []string{"[redacted]/v1/inference rejected", "Authorization=[redacted]"},
		},
		{
			name:    "C2 leading semicolon cookie",
			body:    `Cookie: ; session=sessioncookievalue123`,
			secrets: []string{"sessioncookievalue123"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "C2 leading semicolon set-cookie",
			body:    `Set-Cookie: ; session=sessioncookievalue123`,
			secrets: []string{"sessioncookievalue123"},
			keep:    []string{"Set-Cookie=[redacted]"},
		},
		{
			name:    "C2 leading semicolon authorization",
			body:    `Authorization: ; Basic dXNlcjpwYXNz`,
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:       "C3 empty authorization preserves prose",
			body:       "upstream status=429\nAuthorization:\nmissing entitlement on this plan\nRetry-After: 2",
			keep:       []string{"Authorization:", "missing entitlement on this plan", "Retry-After: 2"},
			noRedacted: true,
		},
		{
			name:       "C3 empty cookie across blank line preserves diagnostic",
			body:       "Cookie:\n\nquota exceeded: model_window_limit",
			keep:       []string{"Cookie:", "quota exceeded: model_window_limit"},
			noRedacted: true,
		},
		{
			name:       "C3 empty authorization across blank line preserves diagnostic",
			body:       "Authorization:\n\nwindow exhausted: diagnostic-keep",
			keep:       []string{"Authorization:", "window exhausted: diagnostic-keep"},
			noRedacted: true,
		},
		{
			name:       "C3 empty json authorization does not consume next key",
			body:       "{\"Authorization\":\n  \"message\": \"diagnostic-keep\"}",
			keep:       []string{"\"message\": \"diagnostic-keep\""},
			noRedacted: true,
		},
		{
			name:    "C4 doubled quote in malformed json message",
			body:    `{"error":{"message":"Authorization: Bearer ""ZZSECRETZZ""}}`,
			secrets: []string{"ZZSECRETZZ"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "C4 unescaped digest in malformed json message",
			body:    `{"error":{"message":"Authorization: Digest username="alice", response="deadbeefsecret"}}`,
			secrets: []string{"deadbeefsecret", "alice"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "C4 doubled quote in malformed json field",
			body:    `{"Authorization": "Bearer ""ZZSECRETZZ""", "detail":"diagnostic-keep"}`,
			secrets: []string{"ZZSECRETZZ"},
			keep:    []string{"Authorization=[redacted]", "diagnostic-keep"},
		},
		{
			name:    "C5 empty authorization before folded cookie",
			body:    "Authorization:\nCookie:\n session=sessioncookievalue123",
			secrets: []string{"sessioncookievalue123"},
			keep:    []string{"Authorization:", "Cookie=[redacted]"},
		},
		{
			name:    "C5 empty cookie before folded authorization",
			body:    "Cookie:\nAuthorization:\n Digest username=\"alice\", response=\"deadbeefsecret\"",
			secrets: []string{"deadbeefsecret"},
			keep:    []string{"Cookie:", "Authorization=[redacted]"},
		},
		{
			name:    "C5 empty json authorization before folded cookie",
			body:    "{\"Authorization\":\n\"Cookie\":\n\"session=sessioncookievalue123\"}",
			secrets: []string{"sessioncookievalue123"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "C6 quote then newline plain authorization",
			body:    "Authorization: \"\nBasic dXNlcjpwYXNz\"",
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "C6 quote then newline json-like authorization",
			body:    "{\"Authorization\": \"\nBasic dXNlcjpwYXNz\"}",
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "C6 quote then newline unclosed authorization",
			body:    "Authorization: \"\nBasic dXNlcjpwYXNz",
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(got, keep) {
					t.Fatalf("sanitized body lost %q: %s", keep, got)
				}
			}
			if tc.noRedacted && strings.Contains(got, "[redacted]") {
				t.Fatalf("sanitized body unexpectedly redacted: %s", got)
			}
			if !tc.noRedacted && !strings.Contains(got, "[redacted]") {
				t.Fatalf("sanitized body missing redaction marker: %s", got)
			}
		})
	}
	for _, body := range []string{"Authorization: ;", "Authorization: ;}", "Cookie: ,", `{"Authorization": ""}`} {
		got := e.sanitizeLimitBody([]byte(body))
		if strings.Contains(got, "[redacted]") {
			t.Fatalf("truly empty credential value %q was redacted: %s", body, got)
		}
	}
}

// Plain-text credential values whose opening quote is followed by inner
// quoted tokens must redact to the real closing quote, not stop at the first
// inner quote and expose the rest of the value.
func TestOpenDesignLimitSanitizerRedactsPlainQuotedInnerQuotes(t *testing.T) {
	e := &Edge{}
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "bearer inner quote",
			body:    `Authorization: "Bearer "secret""`,
			secrets: []string{"secret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "digest inner quoted parameters",
			body:    `Authorization: "Digest username="alice", response="secret""`,
			secrets: []string{"alice", "secret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "cookie inner quote",
			body:    `Cookie: "session="cookieinnerquotes""`,
			secrets: []string{"cookieinnerquotes", "session="},
			keep:    []string{"Cookie=[redacted]"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(got, keep) {
					t.Fatalf("sanitized body lost %q: %s", keep, got)
				}
			}
		})
	}
}

// End-to-end log regression: plain-text quoted credentials with inner quotes
// never leak their tails to the real body=%q log line.
func TestOpenDesignLimitLogsRedactPlainQuotedInnerQuotes(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    string
	}{
		{
			name:    "bearer inner quote",
			body:    `Authorization: "Bearer "secret""`,
			secrets: []string{"secret"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "digest inner quoted parameters",
			body:    `Authorization: "Digest username="alice", response="secret""`,
			secrets: []string{"alice", "secret"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "cookie inner quote",
			body:    `Cookie: "session="cookieinnerquotes""`,
			secrets: []string{"cookieinnerquotes"},
			keep:    "Cookie=[redacted]",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			p1.setRetryAfter("2")
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			logs := captureLogs(t)

			rec := serveChat(e, chatRequest("sess-plain-quoted-inner", `{"model":"m"}`))
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("plain quoted inner fallback = %d %q", rec.Code, rec.Body.String())
			}
			logText := logs.String()
			for _, secret := range tc.secrets {
				if strings.Contains(logText, secret) {
					t.Fatalf("logs leaked %q: %s", secret, logText)
				}
			}
			if !strings.Contains(logText, tc.keep) {
				t.Fatalf("logs missing %q: %s", tc.keep, logText)
			}
		})
	}
}

// Round-6 regression: a plain-text quoted credential value never ends at an
// inner quote, separator or whitespace when its tail continues, whether the
// value closes on the same line, never closes, or spans lines. Digest
// parameters, later Cookie pairs and multiline tails stay redacted.
func TestOpenDesignLimitSanitizerRedactsPlainQuotedTailLeaks(t *testing.T) {
	e := &Edge{}
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "bracket digest unclosed inner quote",
			body:    `[open-design] rejected: Authorization: "Digest username="alice", response=deadbeefsecret`,
			secrets: []string{"alice", "response=", "deadbeefsecret"},
			keep:    []string{"[open-design] rejected:", "Authorization=[redacted]"},
		},
		{
			name:    "bracket cookie separator tail",
			body:    `[open-design] rejected: Cookie: "session=abc123"; token=deadbeefsecret`,
			secrets: []string{"abc123", "deadbeefsecret"},
			keep:    []string{"[open-design] rejected:", "Cookie=[redacted]"},
		},
		{
			name:    "digest inner quotes before separator",
			body:    `Authorization: "Digest username="alice" nonce="abc", response="SECRETDIGESTVAL""`,
			secrets: []string{"alice", "abc", "SECRETDIGESTVAL"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "cookie inner quote before whitespace",
			body:    `Cookie: "session="abc" token="SECRETCOOKIEVAL""`,
			secrets: []string{"abc", "SECRETCOOKIEVAL"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "cookie second pair with no closing quote",
			body:    `Cookie: "session=abc123"; token=SECRETCONTROL`,
			secrets: []string{"abc123", "SECRETCONTROL"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "cookie inner quote with no closing quote",
			body:    `Cookie: "session="abc token=SECRETCONTROL`,
			secrets: []string{"abc", "SECRETCONTROL"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "multiline digest inner quote at line end",
			body:    "Authorization: \"Digest username=\"alice\"\n , response=\"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "multiline cookie inner quote at line end",
			body:    "Cookie: \"session=abc123\"\n , token=\"SECRETCOOKIEVAL\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "folded next-line quoted value keeps following line",
			body:    "Authorization: \"\nBasic dXNlcjpwYXNz\"\nquota exceeded: model_window_limit",
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]", "quota exceeded: model_window_limit"},
		},
		{
			name:    "folded multiline quoted cookie",
			body:    "Cookie: \"\nsession=abc123\n token=SECRETCOOKIEVAL\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "folded next-line quoted value before cookie",
			body:    "Authorization: \"\nBasic dXNlcjpwYXNz\"\nCookie: session=sessioncookievalue123",
			secrets: []string{"dXNlcjpwYXNz", "sessioncookievalue123"},
			keep:    []string{"Authorization=[redacted]", "Cookie=[redacted]"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(got, keep) {
					t.Fatalf("sanitized body lost %q: %s", keep, got)
				}
			}
		})
	}
}

// End-to-end log regression: the round-6 plain quoted tail shapes reach the
// real body=%q log line only redacted.
func TestOpenDesignLimitLogsRedactPlainQuotedTailLeaks(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    string
	}{
		{
			name:    "bracket cookie separator tail",
			body:    `[open-design] rejected: Cookie: "session=abc123"; token=deadbeefsecret`,
			secrets: []string{"abc123", "deadbeefsecret"},
			keep:    "Cookie=[redacted]",
		},
		{
			name:    "digest unclosed inner quote",
			body:    `[open-design] rejected: Authorization: "Digest username="alice", response=deadbeefsecret`,
			secrets: []string{"alice", "deadbeefsecret"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "digest inner quotes before separator",
			body:    `Authorization: "Digest username="alice" nonce="abc", response="SECRETDIGESTVAL""`,
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "cookie inner quote before whitespace",
			body:    `Cookie: "session="abc" token="SECRETCOOKIEVAL""`,
			secrets: []string{"abc", "SECRETCOOKIEVAL"},
			keep:    "Cookie=[redacted]",
		},
		{
			name:    "cookie second pair with no closing quote",
			body:    `Cookie: "session=abc123"; token=SECRETCONTROL`,
			secrets: []string{"abc123", "SECRETCONTROL"},
			keep:    "Cookie=[redacted]",
		},
		{
			name:    "multiline digest inner quote at line end",
			body:    "Authorization: \"Digest username=\"alice\"\n , response=\"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "folded multiline quoted cookie",
			body:    "Cookie: \"\nsession=abc123\n token=SECRETCOOKIEVAL\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    "Cookie=[redacted]",
		},
		{
			name:    "folded next-line quoted value before cookie",
			body:    "Authorization: \"\nBasic dXNlcjpwYXNz\"\nCookie: session=sessioncookievalue123",
			secrets: []string{"dXNlcjpwYXNz", "sessioncookievalue123"},
			keep:    "Authorization=[redacted]",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			p1.setRetryAfter("2")
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			logs := captureLogs(t)

			rec := serveChat(e, chatRequest("sess-plain-quoted-tail", `{"model":"m"}`))
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("plain quoted tail fallback = %d %q", rec.Code, rec.Body.String())
			}
			logText := logs.String()
			for _, secret := range tc.secrets {
				if strings.Contains(logText, secret) {
					t.Fatalf("logs leaked %q: %s", secret, logText)
				}
			}
			if !strings.Contains(logText, tc.keep) {
				t.Fatalf("logs missing %q: %s", tc.keep, logText)
			}
		})
	}
}

// Round-7 regression (round-6 C2): a closed plain-text quoted credential value
// ends at its own closing quote, so a following diagnostic line or header that
// ends with a quote stays intact instead of being swallowed by the redaction.
func TestOpenDesignLimitSanitizerKeepsLinesAfterQuotedValue(t *testing.T) {
	e := &Edge{}
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "bearer value keeps quoted note line",
			body:    "Authorization: \"Bearer bearertokensecret\"\nnote: window limit reached \"model_window_limit\"",
			secrets: []string{"bearertokensecret"},
			keep:    []string{"Authorization=[redacted]", "note: window limit reached \"model_window_limit\""},
		},
		{
			name:    "basic value keeps quoted quota line",
			body:    "Authorization: \"Basic dXNlcjpwYXNz\"\nquota exceeded: \"model_window_limit\"",
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]", "quota exceeded: \"model_window_limit\""},
		},
		{
			name:    "following quoted cookie header keeps its own redaction",
			body:    "Authorization: \"Basic abc\"\nCookie: \"session=xyz\"",
			secrets: []string{"abc", "session=xyz"},
			keep:    []string{"Authorization=[redacted]", "Cookie=[redacted]"},
		},
		{
			name:    "cookie value keeps quoted reason line",
			body:    "Cookie: \"session=abc123\"\nreason: \"quota_exceeded\"\nmodel_window_limit diagnostic-keep",
			secrets: []string{"abc123"},
			keep:    []string{"Cookie=[redacted]", "reason: \"quota_exceeded\"", "model_window_limit diagnostic-keep"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(got, keep) {
					t.Fatalf("sanitized body lost %q: %s", keep, got)
				}
			}
		})
	}
}

// End-to-end log regression for the round-6 C2 shapes: the following diagnostic
// lines survive in the real body=%q log line while the credential stays redacted.
func TestOpenDesignLimitLogsKeepLinesAfterQuotedValue(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "bearer value keeps quoted note line",
			body:    "Authorization: \"Bearer bearertokensecret\"\nnote: window limit reached \"model_window_limit\"",
			secrets: []string{"bearertokensecret"},
			keep:    []string{"Authorization=[redacted]", "note: window limit reached", "model_window_limit"},
		},
		{
			name:    "basic value keeps quoted quota line",
			body:    "Authorization: \"Basic dXNlcjpwYXNz\"\nquota exceeded: \"model_window_limit\"",
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]", "quota exceeded:", "model_window_limit"},
		},
		{
			name:    "following quoted cookie header keeps its own redaction",
			body:    "Authorization: \"Basic abc\"\nCookie: \"session=xyz\"",
			secrets: []string{"abc", "session=xyz"},
			keep:    []string{"Authorization=[redacted]", "Cookie=[redacted]"},
		},
		{
			name:    "cookie value keeps quoted reason line",
			body:    "Cookie: \"session=abc123\"\nreason: \"quota_exceeded\"\nmodel_window_limit diagnostic-keep",
			secrets: []string{"abc123"},
			keep:    []string{"Cookie=[redacted]", "reason:", "model_window_limit diagnostic-keep"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			p1.setRetryAfter("2")
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			logs := captureLogs(t)

			rec := serveChat(e, chatRequest("sess-kept-lines-after-quoted", `{"model":"m"}`))
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("kept lines fallback = %d %q", rec.Code, rec.Body.String())
			}
			logText := logs.String()
			for _, secret := range tc.secrets {
				if strings.Contains(logText, secret) {
					t.Fatalf("logs leaked %q: %s", secret, logText)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(logText, keep) {
					t.Fatalf("logs missing %q: %s", keep, logText)
				}
			}
		})
	}
}

// Round-8 regression (C1): a folded plain quoted Digest/Cookie value whose
// continuation line uses whitespace around '=', puts its value on the next
// line, or starts at column 0 is still part of the value, so no tail leaks.
// Round-9 extends the same shapes to a value that starts after one or more
// blank lines (spaces, tabs, CRLF, trailing whitespace after '=').
func TestOpenDesignLimitSanitizerRedactsFoldedContinuationTailLeaks(t *testing.T) {
	e := &Edge{}
	type shape struct {
		name    string
		body    string
		secrets []string
		keep    string
	}
	shapes := []shape{
		{
			name:    "space around equals digest",
			body:    "Authorization: \"Digest username=\"alice\"\n nonce = \"abc\", response = \"SECRETDIGESTVAL\"",
			secrets: []string{"alice", "abc", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "value on next line digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n \"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "column zero continuation digest",
			body:    "Authorization: \"Digest username=\"alice\"\nresponse=\"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "full column zero fold digest",
			body:    "Authorization: \"Digest username=\"alice\"\nresponse=\"deadbeefsecret\", nonce=\"abc123\"\"",
			secrets: []string{"alice", "deadbeefsecret", "abc123"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "column zero continuation cookie",
			body:    "Cookie: \"session=abc123\"\ntoken=SECRETCOOKIEVAL\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    "Cookie=[redacted]",
		},
		{
			name:    "column zero quoted continuation cookie",
			body:    "Cookie: \"session=abc123\"\ntoken=\"SECRETCOOKIEVAL\"\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    "Cookie=[redacted]",
		},
		{
			name:    "blank line before quoted value digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\n \"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "blank line before unquoted value digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\n SECRETDIGESTVAL\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "blank line with tabs digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\t\n\t\t\n\t \"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "multiple blank lines digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\n\n\n\"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "trailing spaces and blank line digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response= \t \n\n \t \"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "blank line then further folded parameter digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\n \"SECRETDIGESTVAL\",\n nonce = \"abc123\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL", "abc123"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "blank line before quoted cookie value",
			body:    "Cookie: \"session=abc123\"\ntoken=\n\n \"SECRETCOOKIEVAL\"\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    "Cookie=[redacted]",
		},
	}
	var cases []shape
	for _, tc := range shapes {
		cases = append(cases, tc)
		crlf := tc
		crlf.name = tc.name + " crlf"
		crlf.body = strings.ReplaceAll(tc.body, "\n", "\r\n")
		cases = append(cases, crlf)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			if !strings.Contains(got, tc.keep) {
				t.Fatalf("sanitized body lost %q: %s", tc.keep, got)
			}
		})
	}
}

// End-to-end log regression for the round-8 folded continuation shapes: the
// real body=%q line shows the credential redacted with no secret tail.
// Round-9 covers the same shapes when the value follows a blank line.
func TestOpenDesignLimitLogsRedactFoldedContinuationTailLeaks(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	type shape struct {
		name    string
		body    string
		secrets []string
		keep    string
	}
	shapes := []shape{
		{
			name:    "space around equals digest",
			body:    "Authorization: \"Digest username=\"alice\"\n nonce = \"abc\", response = \"SECRETDIGESTVAL\"",
			secrets: []string{"alice", "abc", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "value on next line digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n \"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "column zero continuation digest",
			body:    "Authorization: \"Digest username=\"alice\"\nresponse=\"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "full column zero fold digest",
			body:    "Authorization: \"Digest username=\"alice\"\nresponse=\"deadbeefsecret\", nonce=\"abc123\"\"",
			secrets: []string{"alice", "deadbeefsecret", "abc123"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "column zero continuation cookie",
			body:    "Cookie: \"session=abc123\"\ntoken=SECRETCOOKIEVAL\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    "Cookie=[redacted]",
		},
		{
			name:    "column zero quoted continuation cookie",
			body:    "Cookie: \"session=abc123\"\ntoken=\"SECRETCOOKIEVAL\"\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    "Cookie=[redacted]",
		},
		{
			name:    "blank line before quoted value digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\n \"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "blank line before unquoted value digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\n SECRETDIGESTVAL\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "blank line with tabs digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\t\n\t\t\n\t \"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "multiple blank lines digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\n\n\n\"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "trailing spaces and blank line digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response= \t \n\n \t \"SECRETDIGESTVAL\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "blank line then further folded parameter digest",
			body:    "Authorization: \"Digest username=\"alice\"\n response=\n\n \"SECRETDIGESTVAL\",\n nonce = \"abc123\"\"",
			secrets: []string{"alice", "SECRETDIGESTVAL", "abc123"},
			keep:    "Authorization=[redacted]",
		},
		{
			name:    "blank line before quoted cookie value",
			body:    "Cookie: \"session=abc123\"\ntoken=\n\n \"SECRETCOOKIEVAL\"\"",
			secrets: []string{"abc123", "SECRETCOOKIEVAL"},
			keep:    "Cookie=[redacted]",
		},
	}
	var cases []shape
	for _, tc := range shapes {
		cases = append(cases, tc)
		crlf := tc
		crlf.name = tc.name + " crlf"
		crlf.body = strings.ReplaceAll(tc.body, "\n", "\r\n")
		cases = append(cases, crlf)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			p1.setRetryAfter("2")
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			logs := captureLogs(t)

			rec := serveChat(e, chatRequest("sess-folded-continuation", `{"model":"m"}`))
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("folded continuation fallback = %d %q", rec.Code, rec.Body.String())
			}
			logText := logs.String()
			for _, secret := range tc.secrets {
				if strings.Contains(logText, secret) {
					t.Fatalf("logs leaked %q: %s", secret, logText)
				}
			}
			if !strings.Contains(logText, tc.keep) {
				t.Fatalf("logs missing %q: %s", tc.keep, logText)
			}
		})
	}
}

// End-to-end log regression: round-4 body shapes never leak a credential to
// the real body=%q log line, and the C3 diagnostic line stays in the log.
func TestOpenDesignLimitLogsRound4Regressions(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		body    string
		secrets []string
		keep    []string
	}{
		{
			name:    "C1 bracket plain digest",
			body:    `[open-design] request rejected: Authorization: Digest username="alice", response="deadbeefsecret", nonce="abc123"`,
			secrets: []string{"deadbeefsecret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "C1 brace plain bearer",
			body:    `{gateway} rejected: Authorization: Bearer "bearertokensecret"`,
			secrets: []string{"bearertokensecret"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "C1 bracket plain quoted cookie",
			body:    `[warn] Cookie: session="firstsecret"; token="secondsecret"`,
			secrets: []string{"firstsecret", "secondsecret"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "C2 leading semicolon cookie",
			body:    `Cookie: ; session=sessioncookievalue123`,
			secrets: []string{"sessioncookievalue123"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name: "C3 empty authorization preserves prose",
			body: "upstream status=429\nAuthorization:\nmissing entitlement on this plan\nRetry-After: 2",
			keep: []string{"missing entitlement on this plan"},
		},
		{
			name:    "C4 doubled quote in malformed json message",
			body:    `{"error":{"message":"Authorization: Bearer ""ZZSECRETZZ""}}`,
			secrets: []string{"ZZSECRETZZ"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "C5 empty authorization before folded cookie",
			body:    "Authorization:\nCookie:\n session=sessioncookievalue123",
			secrets: []string{"sessioncookievalue123"},
			keep:    []string{"Cookie=[redacted]"},
		},
		{
			name:    "C6 quote then newline plain authorization",
			body:    "Authorization: \"\nBasic dXNlcjpwYXNz\"",
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]"},
		},
		{
			name:    "C6 quote then newline json-like authorization",
			body:    "{\"Authorization\": \"\nBasic dXNlcjpwYXNz\"}",
			secrets: []string{"dXNlcjpwYXNz"},
			keep:    []string{"Authorization=[redacted]"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			p1.setRetryAfter("2")
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			logs := captureLogs(t)

			rec := serveChat(e, chatRequest("sess-round4-redact", `{"model":"m"}`))
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("round4 fallback = %d %q", rec.Code, rec.Body.String())
			}
			logText := logs.String()
			for _, secret := range tc.secrets {
				if strings.Contains(logText, secret) {
					t.Fatalf("logs leaked %q: %s", secret, logText)
				}
			}
			for _, keep := range tc.keep {
				if !strings.Contains(logText, keep) {
					t.Fatalf("logs missing %q: %s", keep, logText)
				}
			}
		})
	}

	t.Run("C1 configured base url replacement prefix", func(t *testing.T) {
		p1 := newFakeUpstream(t, http.StatusTooManyRequests, "")
		p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(base))
		body := p1.srv.URL + "/v1/inference rejected\nAuthorization: Digest username=\"alice\", response=\"deadbeefsecret\""
		p1.set(http.StatusTooManyRequests, body)
		logs := captureLogs(t)
		rec := serveChat(e, chatRequest("sess-round4-base", `{"model":"m"}`))
		if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
			t.Fatalf("base-url prefix fallback = %d %q", rec.Code, rec.Body.String())
		}
		logText := logs.String()
		for _, leaked := range []string{"deadbeefsecret", p1.srv.URL} {
			if strings.Contains(logText, leaked) {
				t.Fatalf("logs leaked %q: %s", leaked, logText)
			}
		}
		if !strings.Contains(logText, "Authorization=[redacted]") {
			t.Fatalf("logs missing redaction marker: %s", logText)
		}
	})
}

// End-to-end log regression: folded plain-text and pretty-printed JSON
// credentials in a 429 body never reach the body=%q log line.
func TestOpenDesignLimitLogsRedactNextLineCredentials(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name    string
		body    string
		secrets []string
	}{
		{
			name:    "folded plain text authorization and cookie",
			body:    "gateway rejected: missing entitlement\nAuthorization:\n Basic dXNlcjpwYXNzd29yZA==\nCookie:\n session=sessioncookievalue123",
			secrets: []string{"dXNlcjpwYXNzd29yZA==", "sessioncookievalue123"},
		},
		{
			name:    "pretty printed json authorization and cookie",
			body:    "{\n  \"request\": {\n    \"headers\": {\n      \"Authorization\":\n        \"Basic dXNlcjpwYXNzd29yZA==\",\n      \"Cookie\":\n        \"session=sessioncookievalue123\"\n    }\n  }\n}",
			secrets: []string{"dXNlcjpwYXNzd29yZA==", "sessioncookievalue123"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p1 := newFakeUpstream(t, http.StatusTooManyRequests, tc.body)
			p1.setRetryAfter("2")
			p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
			e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
			e.SetNow(fixedNow(base))
			logs := captureLogs(t)

			rec := serveChat(e, chatRequest("sess-next-line-redact", `{"model":"m"}`))
			if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
				t.Fatalf("next-line credential fallback = %d %q", rec.Code, rec.Body.String())
			}
			logText := logs.String()
			for _, secret := range tc.secrets {
				if strings.Contains(logText, secret) {
					t.Fatalf("logs leaked %q: %s", secret, logText)
				}
			}
			for _, want := range []string{"branch=short_term_rate_limit", "[redacted]"} {
				if !strings.Contains(logText, want) {
					t.Fatalf("logs missing %q: %s", want, logText)
				}
			}
		})
	}
}

// A JSON body over the 4 KiB log cap is truncated before sanitizing, so it is
// no longer valid JSON; its credential values must still end at the JSON
// string quote so later diagnostic fields survive in the excerpt.
func TestOpenDesignLimitSanitizerKeepsJSONFieldsPastCap(t *testing.T) {
	e := &Edge{}
	authSecret := "cappedauthorizationsecret"
	cookieSecret := "cappedcookiesecret"
	compact := `{"request":{"headers":{"Authorization":"Bearer ` + authSecret +
		`","Cookie":"session=` + cookieSecret +
		`"}},"error":{"type":"model_window_limit","message":"diagnostic-keep"},"pad":"` +
		strings.Repeat("p", 5000) + `"}`
	pretty := "{\n  \"request\": {\n    \"headers\": {\n      \"Authorization\":\n        \"Basic " + authSecret +
		"\",\n      \"Cookie\":\n        \"session=" + cookieSecret +
		"\"\n    }\n  },\n  \"error\": {\n    \"type\": \"model_window_limit\",\n    \"message\": \"diagnostic-keep\"\n  },\n  \"pad\": \"" +
		strings.Repeat("p", 5000) + "\"\n}"
	for _, tc := range []struct {
		name string
		body string
	}{
		{"compact json over cap", compact},
		{"pretty json over cap", pretty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if len(tc.body) <= openDesignLimitBodyCap {
				t.Fatalf("test body length = %d; want over the %d cap", len(tc.body), openDesignLimitBodyCap)
			}
			if !json.Valid([]byte(tc.body)) {
				t.Fatal("test body is not valid JSON")
			}
			got := e.sanitizeLimitBody([]byte(tc.body))
			for _, secret := range []string{authSecret, cookieSecret} {
				if strings.Contains(got, secret) {
					t.Fatalf("sanitized body leaked %q: %s", secret, got)
				}
			}
			for _, keep := range []string{"Authorization=[redacted]", "Cookie=[redacted]", "model_window_limit", "diagnostic-keep"} {
				if !strings.Contains(got, keep) {
					t.Fatalf("sanitized body lost %q: %s", keep, got)
				}
			}
			if len(got) > 515 {
				t.Fatalf("sanitized body length = %d; want bounded excerpt", len(got))
			}
		})
	}
}

// A truncated JSON excerpt whose credential closing quote falls past the cap
// must redact the value to the end of the excerpt without leaking any part.
func TestOpenDesignLimitSanitizerRedactsTruncatedJSONCredential(t *testing.T) {
	e := &Edge{}
	const prefix = `{"Authorization":"Bearer `
	secret := "truncatedcredentialsecret"
	body := prefix + secret + " " + strings.Repeat("x", 5000) + `","error":{"type":"model_window_limit","message":"diagnostic-keep"}}`
	closingQuote := len(prefix) + len("Bearer ") + len(secret) + 1 + 5000
	if closingQuote <= openDesignLimitBodyCap {
		t.Fatalf("closing quote at %d is inside the %d cap; test does not truncate the value", closingQuote, openDesignLimitBodyCap)
	}
	got := e.sanitizeLimitBody([]byte(body))
	for _, leaked := range []string{secret, "Bearer", strings.Repeat("x", 32)} {
		if strings.Contains(got, leaked) {
			t.Fatalf("sanitized truncated body leaked %q: %s", leaked, got)
		}
	}
	if !strings.Contains(got, "Authorization=[redacted]") {
		t.Fatalf("sanitized truncated body missing redaction marker: %s", got)
	}
}

// A malformed body that starts like a JSON object still uses JSON value
// boundaries: escaped quotes stay inside the credential value and the fields
// after it remain visible.
func TestOpenDesignLimitSanitizerKeepsFieldsInMalformedJSONLikeBody(t *testing.T) {
	e := &Edge{}
	body := `{"Authorization":"Bearer malformedsecret\"tailsecret","detail":"diagnostic-keep",}`
	if json.Valid([]byte(body)) {
		t.Fatal("test body is valid JSON; want malformed JSON-like body")
	}
	got := e.sanitizeLimitBody([]byte(body))
	for _, leaked := range []string{"malformedsecret", "tailsecret"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("sanitized body leaked %q: %s", leaked, got)
		}
	}
	for _, keep := range []string{"Authorization=[redacted]", "diagnostic-keep"} {
		if !strings.Contains(got, keep) {
			t.Fatalf("sanitized body lost %q: %s", keep, got)
		}
	}
}

// F3 regression: the edge forwards the client's Accept-Encoding, so an upstream
// gzip-compressed window-exhaustion 429 must still classify as a window block
// and report the effective deadline.
func TestOpenDesignGzipWindow429BlocksAndFallsBack(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	limitBody := `{"error":{"type":"model_window_limit","message":"window exhausted: ` +
		strings.Repeat("quota window limit reached; ", 80) + `"}}`
	gz := gzipBest(t, limitBody)
	if strings.Contains(string(gz), "model_window_limit") {
		t.Fatal("gzip test body still contains the plaintext marker")
	}
	var sawAcceptEncoding atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
			sawAcceptEncoding.Store(1)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Retry-After", "7200")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write(gz)
	}))
	t.Cleanup(up.Close)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, up.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))
	logs := captureLogs(t)
	var reported int32
	var reportedUntil time.Time
	e.SetOpenDesignBlockDeadlineReporter(func(_ string, _ time.Time, until time.Time) {
		atomic.AddInt32(&reported, 1)
		reportedUntil = until
	})

	req := chatRequest("sess-gzip-429", `{"model":"m"}`)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := serveChat(e, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("gzip window 429 fallback = %d %q", rec.Code, rec.Body.String())
	}
	if sawAcceptEncoding.Load() != 1 {
		t.Fatal("upstream never saw the forwarded Accept-Encoding: gzip")
	}
	if p2.count() != 1 {
		t.Fatalf("fallback requests = %d; want 1", p2.count())
	}
	wantUntil := base.Add(2 * time.Hour)
	if atomic.LoadInt32(&reported) != 1 || !reportedUntil.Equal(wantUntil) {
		t.Fatalf("reported=%d until=%s; want 1 call at %s", reported, reportedUntil, wantUntil)
	}
	od := statusMap(t, e)["open-design"]
	if od["blocked"] != true || od["blockedUntil"] != wantUntil.UTC().Format(time.RFC3339) ||
		od["nextProbeAt"] != wantUntil.UTC().Format(time.RFC3339) {
		t.Fatalf("gzip window 429 status = %v; want block until %s", od, wantUntil)
	}
	logText := logs.String()
	for _, want := range []string{"branch=window_exhausted", "signal=model_window_limit", "window exhausted"} {
		if !strings.Contains(logText, want) {
			t.Fatalf("gzip window 429 logs missing %q: %s", want, logText)
		}
	}
}

// F3 regression: a gzip-compressed window-exhaustion 400 also blocks and falls
// back to the next provider.
func TestOpenDesignGzipWindow400BlocksAndFallsBack(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const plain = `{"error":{"type":"model_window_limit","message":"window exhausted"}}`
	up, hits := newGzipResponseUpstream(t, http.StatusBadRequest, plain, "300")
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, up.URL, p2.srv.URL, multiEdgeOptions{})
	e.SetNow(fixedNow(base))
	logs := captureLogs(t)
	var reported int32
	e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })

	rec := serveChat(e, chatRequest("sess-gzip-400-window", `{"model":"m"}`))
	if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
		t.Fatalf("gzip window 400 fallback = %d %q", rec.Code, rec.Body.String())
	}
	if hits.Load() != 1 || p2.count() != 1 {
		t.Fatalf("requests = p1:%d p2:%d; want 1/1", hits.Load(), p2.count())
	}
	if atomic.LoadInt32(&reported) != 1 {
		t.Fatalf("block reporter calls = %d; want 1", atomic.LoadInt32(&reported))
	}
	od := statusMap(t, e)["open-design"]
	wantUntil := base.Add(300 * time.Second).UTC().Format(time.RFC3339)
	if od["blocked"] != true || od["blockedUntil"] != wantUntil || od["cooldownUntil"] != wantUntil {
		t.Fatalf("gzip window 400 status = %v; want block+cooldown until %s", od, wantUntil)
	}
	logText := logs.String()
	if !strings.Contains(logText, "branch=window_exhausted") || !strings.Contains(logText, "model_window_limit") {
		t.Fatalf("gzip window 400 logs missing classification: %s", logText)
	}
}

// F3 regression: decoding for classification must not rewrite the body passed
// through to the client, which stays the upstream's raw gzip representation.
func TestOpenDesignGzipWindow429LastProviderPassesThroughRawBody(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const plain = `{"error":{"type":"model_window_limit","message":"window exhausted"}}`
	up, hits := newGzipResponseUpstream(t, http.StatusTooManyRequests, plain, "300")
	e := newSingleOpenDesignEdge(t, up.URL, nil)
	e.SetNow(fixedNow(base))
	logs := captureLogs(t)
	var reported int32
	e.SetOpenDesignBlockDeadlineReporter(func(string, time.Time, time.Time) { atomic.AddInt32(&reported, 1) })

	req := chatRequest("sess-gzip-last", `{"model":"m"}`)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := serveChat(e, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("last gzip window 429 = %d; want 429", rec.Code)
	}
	raw := rec.Body.Bytes()
	if strings.Contains(string(raw), "model_window_limit") {
		t.Fatalf("pass-through body was decoded instead of kept raw: %q", raw)
	}
	if got := ungzipTest(t, raw); got != plain {
		t.Fatalf("pass-through gunzip = %q; want %q", got, plain)
	}
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("Content-Encoding = %q; want gzip", rec.Header().Get("Content-Encoding"))
	}
	if hits.Load() != 1 {
		t.Fatalf("upstream requests = %d; want 1", hits.Load())
	}
	if atomic.LoadInt32(&reported) != 1 {
		t.Fatalf("block deadline reporter calls = %d; want 1", atomic.LoadInt32(&reported))
	}
	od := statusMap(t, e)["open-design"]
	wantUntil := base.Add(300 * time.Second).UTC().Format(time.RFC3339)
	if od["blocked"] != true || od["blockedUntil"] != wantUntil {
		t.Fatalf("last gzip window 429 status = %v; want block until %s", od, wantUntil)
	}
	if !strings.Contains(logs.String(), "branch=window_exhausted") {
		t.Fatalf("last gzip window 429 logs missing window branch: %s", logs.String())
	}
}

// F4 regression: an OpenDesign 400 invalid-request wrapper whose marker sits
// past the 4 KiB classification peek still falls back once, within the larger
// bounded invalid-request prefix, and its complete body passes through when it
// is the last provider.
func TestOpenDesignInvalidRequestMarkerBeyondClassificationPeek(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	bigBody := `{"error":{"type":"bad_payload","message":"` + strings.Repeat("x", 6000) + ` The request could not be completed"}}`
	if idx := strings.Index(strings.ToLower(bigBody), "the request could not be completed"); idx <= openDesignLimitBodyCap || idx >= openDesignInvalidRequestBodyCap {
		t.Fatalf("test marker offset %d is not between the peek cap %d and the invalid-request cap %d",
			idx, openDesignLimitBodyCap, openDesignInvalidRequestBodyCap)
	}

	t.Run("falls back once to the next provider", func(t *testing.T) {
		p1 := newFakeUpstream(t, http.StatusBadRequest, bigBody)
		p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(base))
		logs := captureLogs(t)
		var reported int32
		e.SetOpenDesignBlockReporter(func(string, time.Time) { atomic.AddInt32(&reported, 1) })
		rec := serveChat(e, chatRequest("sess-invalid-late", `{"model":"m"}`))
		if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
			t.Fatalf("late invalid-request fallback = %d %q", rec.Code, rec.Body.String())
		}
		if p1.count() != 1 || p2.count() != 1 || atomic.LoadInt32(&reported) != 0 {
			t.Fatalf("late invalid-request requests/reported = p1:%d p2:%d reported:%d",
				p1.count(), p2.count(), atomic.LoadInt32(&reported))
		}
		if statusMap(t, e)["open-design"]["blocked"] != false {
			t.Fatalf("late invalid-request set a block: %v", statusMap(t, e)["open-design"])
		}
		if !strings.Contains(logs.String(), "returned invalid request") {
			t.Fatalf("late invalid-request logs missing diagnostic: %s", logs.String())
		}
	})

	t.Run("last provider passes the complete body through", func(t *testing.T) {
		p1 := newFakeUpstream(t, http.StatusBadRequest, bigBody)
		e := newSingleOpenDesignEdge(t, p1.srv.URL, nil)
		e.SetNow(fixedNow(base))
		rec := serveChat(e, chatRequest("sess-invalid-late-last", `{"model":"m"}`))
		if rec.Code != http.StatusBadRequest || rec.Body.String() != bigBody {
			t.Fatalf("last late invalid-request = %d bodylen=%d; want 400 len %d",
				rec.Code, rec.Body.Len(), len(bigBody))
		}
	})

	t.Run("marker beyond the invalid-request cap stays passthrough", func(t *testing.T) {
		oversized := `{"error":{"message":"` + strings.Repeat("x", 70<<10) + ` The request could not be completed"}}`
		p1 := newFakeUpstream(t, http.StatusBadRequest, oversized)
		p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(base))
		rec := serveChat(e, chatRequest("sess-invalid-capped", `{"model":"m"}`))
		if rec.Code != http.StatusBadRequest || rec.Body.String() != oversized || p2.count() != 0 {
			t.Fatalf("capped invalid-request = %d bodylen=%d p2=%d; want bounded 400 passthrough",
				rec.Code, rec.Body.Len(), p2.count())
		}
	})

	t.Run("gzip-compressed wrapper past the peek still falls back", func(t *testing.T) {
		up, hits := newGzipResponseUpstream(t, http.StatusBadRequest, bigBody, "")
		p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := newMultiProviderEdge(t, up.URL, p2.srv.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(base))
		rec := serveChat(e, chatRequest("sess-invalid-gzip-late", `{"model":"m"}`))
		if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` || hits.Load() != 1 {
			t.Fatalf("gzip late invalid-request = %d %q hits=%d; want fallback 200",
				rec.Code, rec.Body.String(), hits.Load())
		}
	})
}

// The larger invalid-request scan must not replace a slow non-window 400 body
// with only the prefix received before its timeout: a last/only provider's
// complete body still streams through, and with another provider usable the
// edge falls back instead of forwarding a truncated 400.
func TestOpenDesignSlowLarge400NotTruncatedByInvalidRequestScan(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	const total = 20045
	head := `{"error":{"type":"invalid_request_error","message":"`
	tail := `"}}`
	if len(head)+len(tail) >= total {
		t.Fatal("slow body head/tail exceed the test total")
	}
	body := head + strings.Repeat("s", total-len(head)-len(tail)) + tail
	if len(body) != total || len(body) <= openDesignLimitBodyCap {
		t.Fatalf("slow body length = %d; want %d over the %d classification peek",
			len(body), total, openDesignLimitBodyCap)
	}
	newSlow400 := func(t *testing.T) (*httptest.Server, *atomic.Int32) {
		t.Helper()
		hits := &atomic.Int32{}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, body[:openDesignLimitBodyCap])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-time.After(300 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, body[openDesignLimitBodyCap:])
		}))
		t.Cleanup(srv.Close)
		return srv, hits
	}

	t.Run("last or only provider passes complete slow 400 through", func(t *testing.T) {
		srv, hits := newSlow400(t)
		e := newSingleOpenDesignEdge(t, srv.URL, nil)
		e.SetNow(fixedNow(base))
		rec := serveChat(e, chatRequest("sess-slow-400-last", `{"model":"m"}`))
		if rec.Code != http.StatusBadRequest || rec.Body.String() != body {
			t.Fatalf("slow last 400 = %d bodylen=%d; want 400 complete %d",
				rec.Code, rec.Body.Len(), len(body))
		}
		if hits.Load() != 1 {
			t.Fatalf("slow last 400 upstream hits = %d; want 1", hits.Load())
		}
	})

	t.Run("another usable provider serves the retry instead of a truncated 400", func(t *testing.T) {
		srv, hits := newSlow400(t)
		p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
		e := newMultiProviderEdge(t, srv.URL, p2.srv.URL, multiEdgeOptions{})
		e.SetNow(fixedNow(base))
		rec := serveChat(e, chatRequest("sess-slow-400-fallback", `{"model":"m"}`))
		if rec.Code != http.StatusOK || rec.Body.String() != `{"provider":"opencode-go"}` {
			t.Fatalf("slow 400 fallback = %d bodylen=%d; want 200 from next provider",
				rec.Code, rec.Body.Len())
		}
		if hits.Load() != 1 || p2.count() != 1 {
			t.Fatalf("slow 400 requests = p1:%d p2:%d; want 1/1", hits.Load(), p2.count())
		}
	})
}
