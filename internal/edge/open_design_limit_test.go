package edge

import (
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
