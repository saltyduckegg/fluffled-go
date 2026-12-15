package compact

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// shippedChain is the ordered chain the hub ships: MiniMax DeepSeek-Flash
// behind its quota probe, then OpenDesign's deepseek-v4.1-flash-1214 with no
// probe, then the OpenCode Go fallback model.
type shippedChain struct {
	minimax *chainProvider
	od      *chainProvider
	goSrv   *httptest.Server
	goCalls atomic.Int32
	goAuth  atomic.Value
	goModel atomic.Value
	goPath  atomic.Value
}

func newShippedChain(t *testing.T) *shippedChain {
	t.Helper()
	minimax := newChainProvider(t, "minimax", 90, "ok")
	minimax.model = "DeepSeek-Flash"
	od := newChainProvider(t, "open-design", 90, "ok")
	od.model = "deepseek-v4.1-flash-1214"
	c := &shippedChain{minimax: minimax, od: od}
	c.goSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var v struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(body, &v)
		c.goCalls.Add(1)
		c.goAuth.Store(r.Header.Get("Authorization"))
		c.goModel.Store(v.Model)
		c.goPath.Store(r.URL.Path)
		fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"content":"GO SUMMARY"}}]}`)
	}))
	t.Cleanup(c.goSrv.Close)
	return c
}

func (c *shippedChain) providers(minimaxFloor, odFloor float64) []Provider {
	// These bases match the shipped configuration: the MiniMax and OpenDesign
	// chat endpoints live under /v1, and the compact client appends
	// /chat/completions.
	return []Provider{
		{Name: "minimax", Client: NewClient(c.minimax.srv.URL+"/v1", "key-minimax", "DeepSeek-Flash"), QuotaFloor: minimaxFloor, MaxInputTokens: 1_000_000},
		{Name: "open-design", Client: NewClient(c.od.srv.URL+"/v1", "key-open-design", "deepseek-v4.1-flash-1214"), QuotaFloor: odFloor, MaxInputTokens: 1_000_000},
	}
}

func (c *shippedChain) fallback(model string) *Fallback {
	return NewFallback(c.goSrv.URL, "/inference/go/openai", model, "Authorization", "Bearer go-key", "X-Opencode-Session", nil, 1_000_000)
}

// AC6/AC7: the shipped chain sends its first summary through MiniMax behind its
// quota probe, with no OpenDesign call and no fallback.
func TestShippedChainMiniMaxFirstWithProbe(t *testing.T) {
	captureLogs(t)
	c := newShippedChain(t)
	m := NewManager(Config{KeepRecent: 2}, c.providers(0.2, 0), c.fallback(""))
	out, err := m.Prepare(context.Background(), "conv", longBody(), true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "SUMMARY-minimax-1") {
		t.Fatalf("result lacks MiniMax's summary: %s", out)
	}
	if got := c.minimax.quotaCalls.Load(); got != 1 || c.minimax.summaryCalls.Load() != 1 {
		t.Fatalf("minimax probe/summary = %d/%d; want 1/1", got, c.minimax.summaryCalls.Load())
	}
	if got := c.od.quotaCalls.Load() + c.od.summaryCalls.Load(); got != 0 {
		t.Fatalf("open-design calls = %d; want 0", got)
	}
	if got := c.goCalls.Load(); got != 0 {
		t.Fatalf("Go fallback calls = %d; want 0", got)
	}
	st := m.Status()
	if st.LastProvider != "minimax" || st.Fallback || st.LastAt.IsZero() {
		t.Fatalf("status = %+v; want MiniMax without fallback", st)
	}
	if body := c.minimax.requests(); len(body) != 1 || !strings.Contains(body[0], `"model":"DeepSeek-Flash"`) {
		t.Fatalf("minimax summary body = %v", body)
	} else if strings.Contains(body[0], `"thinking"`) {
		t.Fatalf("the DeepSeek-Flash summary carried the MiniMax thinking field: %s", body[0])
	}
}

// AC8: a failing MiniMax demotes to OpenDesign, which has quota_floor 0 and
// therefore probes nothing and posts the exact 1214 model with its own key.
func TestShippedChainDemotesToOpenDesignWithoutProbe(t *testing.T) {
	for _, mode := range []string{"http500", "below-floor"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureLogs(t)
			c := newShippedChain(t)
			if mode == "http500" {
				c.minimax.mode = "http500"
			} else {
				c.minimax.percent = 10
			}
			m := NewManager(Config{KeepRecent: 2}, c.providers(0.2, 0), c.fallback(""))
			out, err := m.Prepare(context.Background(), "conv", longBody(), true)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(out), "SUMMARY-open-design-1") {
				t.Fatalf("result lacks OpenDesign's summary: %s", out)
			}
			if got := c.od.quotaCalls.Load(); got != 0 {
				t.Fatalf("open-design quota probes = %d; a zero floor must skip the probe", got)
			}
			if got := c.od.summaryCalls.Load(); got != 1 {
				t.Fatalf("open-design summaries = %d; want 1", got)
			}
			if body := c.od.requests(); len(body) != 1 || !strings.Contains(body[0], `"model":"deepseek-v4.1-flash-1214"`) {
				t.Fatalf("open-design summary body = %v", body)
			}
			st := m.Status()
			if st.LastProvider != "open-design" || st.Fallback {
				t.Fatalf("status = %+v; want open-design without fallback", st)
			}
			if !strings.Contains(logs.String(), "minimax") {
				t.Fatalf("log does not name the MiniMax demotion: %s", logs.String())
			}
		})
	}
}

// AC9/AC10: when both non-OpenCode providers fail, the fallback posts the
// OpenCode default model deepseek-v4.1-flash and reports the exact status label;
// an explicit legacy model is still honoured.
func TestShippedChainFallsBackToDeepseekAndHonoursLegacy(t *testing.T) {
	captureLogs(t)
	c := newShippedChain(t)
	c.minimax.mode = "http500"
	c.od.mode = "http500"
	m := NewManager(Config{KeepRecent: 2}, c.providers(0.2, 0), c.fallback(""))
	out, err := m.Prepare(context.Background(), "conv", longBody(), true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "GO SUMMARY") {
		t.Fatalf("result lacks the Go summary: %s", out)
	}
	if got := c.goCalls.Load(); got != 1 {
		t.Fatalf("Go fallback calls = %d; want 1", got)
	}
	if got, _ := c.goModel.Load().(string); got != "deepseek-v4.1-flash" {
		t.Fatalf("fallback model = %q; want deepseek-v4.1-flash", got)
	}
	if got, _ := c.goAuth.Load().(string); got != "Bearer go-key" {
		t.Fatalf("fallback auth = %q", got)
	}
	if got, _ := c.goPath.Load().(string); got != "/inference/go/openai/v1/chat/completions" {
		t.Fatalf("fallback path = %q", got)
	}
	st := m.Status()
	if st.LastProvider != "go:deepseek-v4.1-flash" || !st.Fallback || st.LastError != "" {
		t.Fatalf("status = %+v", st)
	}

	t.Run("legacy model honoured", func(t *testing.T) {
		c2 := newShippedChain(t)
		c2.minimax.mode = "http500"
		c2.od.mode = "http500"
		m := NewManager(Config{KeepRecent: 2}, c2.providers(0.2, 0), c2.fallback("hy4-flash"))
		if _, err := m.Prepare(context.Background(), "conv-legacy", longBody(), true); err != nil {
			t.Fatal(err)
		}
		if got, _ := c2.goModel.Load().(string); got != "hy4-flash" {
			t.Fatalf("explicit legacy fallback model = %q; want hy4-flash", got)
		}
		if st := m.Status(); st.LastProvider != "go:hy4-flash" {
			t.Fatalf("legacy status = %+v", st)
		}
	})
}

// AC24: a failure body that echoes every configured key and base leaves only
// redacted text in status and logs.
func TestShippedChainRedactsEveryProviderSecret(t *testing.T) {
	logs := captureLogs(t)
	const (
		key1  = "MINIMAX-KEY-SENTINEL-11"
		key2  = "OD-KEY-SENTINEL-22"
		base1 = "/minimax-base-sentinel"
		base2 = "/open-design-base-sentinel"
	)
	var srv1, srv2 *httptest.Server
	srv1 = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "first", http.StatusInternalServerError)
	}))
	t.Cleanup(srv1.Close)
	srv2 = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, fmt.Sprintf("boom %s %s %s %s", key1, key2, srv1.URL+base1, srv2.URL+base2), http.StatusInternalServerError)
	}))
	t.Cleanup(srv2.Close)

	m := NewManager(Config{KeepRecent: 2}, []Provider{
		{Name: "minimax", Client: NewClient(srv1.URL+base1, key1, "m"), QuotaFloor: 0},
		{Name: "open-design", Client: NewClient(srv2.URL+base2, key2, "m"), QuotaFloor: 0},
	}, nil)
	if _, err := m.Prepare(context.Background(), "conv", longBody(), true); err == nil {
		t.Fatal("expected ErrUnavailable")
	}
	st := m.Status()
	if st.LastError == "" {
		t.Fatal("a total failure recorded no error")
	}
	for _, secret := range []string{key1, key2, base1, base2, srv1.URL, srv2.URL} {
		if strings.Contains(st.LastError, secret) || strings.Contains(logs.String(), secret) {
			t.Fatalf("status or logs leaked %q; status=%q", secret, st.LastError)
		}
	}
	// A failure string that echoes every configured key and base is bounded and
	// redacted before it can reach status or a log line.
	clean := m.sanitize(fmt.Sprintf("boom %s %s %s %s", key1, key2, srv1.URL+base1, srv2.URL+base2))
	if !strings.Contains(clean, "[redacted]") {
		t.Fatalf("sanitize = %q; want a redacted marker", clean)
	}
	for _, secret := range []string{key1, key2, base1, base2, srv1.URL, srv2.URL} {
		if strings.Contains(clean, secret) {
			t.Fatalf("sanitize leaked %q: %q", secret, clean)
		}
	}
	if len(m.sanitize(strings.Repeat("x", 1000))) != 200 {
		t.Fatal("sanitize did not bound the error length")
	}
}
