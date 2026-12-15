package compact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// chainProvider is a fake OpenAI-compatible summariser with a MiniMax-shaped
// quota probe. Each test can set its quota percentage and summary behaviour.
type chainProvider struct {
	name    string
	percent int
	mode    string
	// model, when set, is the summariser model name this provider's client
	// sends. It defaults to "model-<name>".
	model string

	srv          *httptest.Server
	quotaCalls   atomic.Int32
	summaryCalls atomic.Int32

	mu     sync.Mutex
	bodies []string
}

func newChainProvider(t *testing.T, name string, percent int, mode string) *chainProvider {
	t.Helper()
	p := &chainProvider{name: name, percent: percent, mode: mode}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/token_plan/remains"):
			p.quotaCalls.Add(1)
			fmt.Fprintf(w, `{"model_remains":[{"model_name":"general","current_interval_remaining_percent":%d}]}`, p.percent)
		case strings.HasSuffix(r.URL.Path, "/chat/completions"):
			n := p.summaryCalls.Add(1)
			body, _ := io.ReadAll(r.Body)
			p.mu.Lock()
			p.bodies = append(p.bodies, string(body))
			p.mu.Unlock()
			switch p.mode {
			case "http500":
				http.Error(w, "boom", http.StatusInternalServerError)
			case "empty":
				fmt.Fprint(w, `{"choices":[{"message":{"content":""}}]}`)
			case "malformed":
				fmt.Fprint(w, `{"choices":`)
			case "slow":
				time.Sleep(200 * time.Millisecond)
				fmt.Fprintf(w, `{"choices":[{"message":{"content":"SUMMARY-%s-%d"}}]}`, p.name, n)
			default:
				fmt.Fprintf(w, `{"choices":[{"message":{"content":"SUMMARY-%s-%d"}}]}`, p.name, n)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *chainProvider) client() *Client {
	model := p.model
	if model == "" {
		model = "model-" + p.name
	}
	return NewClient(p.srv.URL, "key-"+p.name, model)
}

func (p *chainProvider) provider(floor float64, maxInput int) Provider {
	return Provider{Name: p.name, Client: p.client(), QuotaFloor: floor, MaxInputTokens: maxInput}
}

func (p *chainProvider) requests() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.bodies))
	copy(out, p.bodies)
	return out
}

func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(old) })
	return &buf
}

func longBody() []byte {
	return body("PREFIX-1", "PREFIX-2", "PREFIX-3", "PREFIX-4", "tail-1", "tail-2")
}

// AC1: the first provider whose quota passes and whose summary succeeds ends
// the chain; later providers are never contacted.
func TestChainStopsAtFirstProvider(t *testing.T) {
	captureLogs(t)
	p1 := newChainProvider(t, "p1", 100, "ok")
	p2 := newChainProvider(t, "p2", 100, "ok")
	m := NewManager(Config{KeepRecent: 2}, []Provider{
		p1.provider(0.2, 1_000_000),
		p2.provider(0.2, 1_000_000),
	}, nil)

	out, err := m.Prepare(context.Background(), "conv", longBody(), true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "SUMMARY-p1-1") {
		t.Fatalf("result lacks p1's summary: %s", out)
	}
	if got := p1.quotaCalls.Load(); got != 1 {
		t.Fatalf("p1 quota probes = %d, want 1", got)
	}
	if got := p1.summaryCalls.Load(); got != 1 {
		t.Fatalf("p1 summaries = %d, want 1", got)
	}
	if got := p2.quotaCalls.Load(); got != 0 {
		t.Fatalf("p2 quota probes = %d, want 0", got)
	}
	if got := p2.summaryCalls.Load(); got != 0 {
		t.Fatalf("p2 summaries = %d, want 0", got)
	}
	st := m.Status()
	if st.LastProvider != "p1" || st.Fallback || st.LastError != "" || st.LastAt.IsZero() {
		t.Fatalf("status = %+v", st)
	}
}

// AC2: a low quota demotes to the next provider, and a zero floor skips the
// probe entirely.
func TestChainSkipsProviderBelowQuota(t *testing.T) {
	logs := captureLogs(t)
	p1 := newChainProvider(t, "p1", 10, "ok")
	p2 := newChainProvider(t, "p2", 90, "ok")
	m := NewManager(Config{KeepRecent: 2}, []Provider{
		p1.provider(0.2, 1_000_000),
		p2.provider(0.2, 1_000_000),
	}, nil)

	out, err := m.Prepare(context.Background(), "conv", longBody(), true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "SUMMARY-p2-1") {
		t.Fatalf("result lacks p2's summary: %s", out)
	}
	if got := p1.summaryCalls.Load(); got != 0 {
		t.Fatalf("p1 summaries = %d, want 0", got)
	}
	if got := p2.quotaCalls.Load(); got != 1 || p2.summaryCalls.Load() != 1 {
		t.Fatalf("p2 quota/summary = %d/%d", p2.quotaCalls.Load(), p2.summaryCalls.Load())
	}
	if !strings.Contains(logs.String(), "p1") || !strings.Contains(logs.String(), "quota") {
		t.Fatalf("log does not name p1's quota demotion: %s", logs.String())
	}
	if !strings.Contains(logs.String(), "falling back to p2") {
		t.Fatalf("log does not name the next provider: %s", logs.String())
	}
	st := m.Status()
	if st.LastProvider != "p2" || st.LastError != "" {
		t.Fatalf("status = %+v", st)
	}

	t.Run("zero floor skips the probe", func(t *testing.T) {
		p := newChainProvider(t, "noprobe", 0, "ok")
		m := NewManager(Config{KeepRecent: 2}, []Provider{p.provider(0, 1_000_000)}, nil)
		if _, err := m.Prepare(context.Background(), "conv", longBody(), true); err != nil {
			t.Fatal(err)
		}
		if got := p.quotaCalls.Load(); got != 0 {
			t.Fatalf("quota probes = %d, want 0", got)
		}
		if got := p.summaryCalls.Load(); got != 1 {
			t.Fatalf("summaries = %d, want 1", got)
		}
	})
}

// AC3: an HTTP error, empty content, malformed JSON or a timeout demotes to
// the next provider.
func TestChainSkipsFailingProvider(t *testing.T) {
	cases := []struct {
		name string
		mode string
		want string
		slow bool
	}{
		{"http 500", "http500", "http 500", false},
		{"empty content", "empty", "empty content", false},
		{"malformed json", "malformed", "malformed response", false},
		{"timeout", "slow", "timeout", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLogs(t)
			p1 := newChainProvider(t, "p1", 90, tc.mode)
			p2 := newChainProvider(t, "p2", 90, "ok")
			p1Client := p1.client()
			if tc.slow {
				p1Client.HTTP.Timeout = 20 * time.Millisecond
			}
			m := NewManager(Config{KeepRecent: 2}, []Provider{
				{Name: "p1", Client: p1Client, QuotaFloor: 0, MaxInputTokens: 1_000_000},
				p2.provider(0, 1_000_000),
			}, nil)

			out, err := m.Prepare(context.Background(), "conv", longBody(), true)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(out), "SUMMARY-p2-1") {
				t.Fatalf("result lacks p2's summary: %s", out)
			}
			if got := p1.summaryCalls.Load(); got != 1 {
				t.Fatalf("p1 summaries = %d, want 1", got)
			}
			if got := p2.summaryCalls.Load(); got != 1 {
				t.Fatalf("p2 summaries = %d, want 1", got)
			}
			if !strings.Contains(logs.String(), "p1") || !strings.Contains(logs.String(), tc.want) {
				t.Fatalf("log = %q; want p1 and %q", logs.String(), tc.want)
			}
			if !strings.Contains(logs.String(), "falling back to p2") {
				t.Fatalf("log does not name the next provider: %q", logs.String())
			}
			st := m.Status()
			if st.LastProvider != "p2" || st.LastError != "" {
				t.Fatalf("status = %+v", st)
			}
		})
	}
}

// AC5/R5: with no provider and no fallback, Prepare is unavailable and returns
// no body; a failing fallback is unavailable too.
func TestManagerNoProviderOrFallbackIsUnavailable(t *testing.T) {
	m := NewManager(Config{KeepRecent: 2}, nil, nil)
	out, err := m.Prepare(context.Background(), "conv", longBody(), true)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	if out != nil {
		t.Fatalf("returned a body with no provider: %s", out)
	}
	st := m.Status()
	if st.LastProvider != "" || st.Fallback || st.LastError == "" || st.LastAt.IsZero() {
		t.Fatalf("status = %+v", st)
	}

	t.Run("failing fallback", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "go down", http.StatusInternalServerError)
		}))
		defer srv.Close()
		fb := NewFallback(srv.URL, "", "hy4-flash", "Authorization", "Bearer go", "", nil, 500_000)
		m := NewManager(Config{KeepRecent: 2}, nil, fb)
		out, err := m.Prepare(context.Background(), "conv", longBody(), true)
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("err = %v, want ErrUnavailable", err)
		}
		if out != nil {
			t.Fatalf("returned a body: %s", out)
		}
		st := m.Status()
		if st.LastProvider != "" || st.Fallback {
			t.Fatalf("status = %+v", st)
		}
		if !strings.Contains(st.LastError, "go:") {
			t.Fatalf("lastError = %q", st.LastError)
		}
	})
}

// AC6: only a move runs the chain. First placements and short conversations
// return before any provider call.
func TestChainOnlyOnMove(t *testing.T) {
	captureLogs(t)
	p := newChainProvider(t, "p1", 90, "ok")
	m := NewManager(Config{KeepRecent: 2}, []Provider{p.provider(0.2, 1_000_000)}, nil)

	in := longBody()
	out, err := m.Prepare(context.Background(), "conv", in, false)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out, in) {
		t.Fatal("first placement was rewritten")
	}
	if got := p.quotaCalls.Load() + p.summaryCalls.Load(); got != 0 {
		t.Fatalf("first placement made %d provider calls", got)
	}
	if !m.Status().LastAt.IsZero() {
		t.Fatal("first placement updated the chain status")
	}

	out, err = m.Prepare(context.Background(), "short", body("a", "b"), false)
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != string(body("a", "b")) {
		t.Fatal("short conversation was rewritten")
	}
	if _, err := m.Prepare(context.Background(), "short", body("a", "b"), true); !errors.Is(err, ErrNothingToSummarize) {
		t.Fatalf("short moved err = %v, want ErrNothingToSummarize", err)
	}
	if got := p.summaryCalls.Load(); got != 0 {
		t.Fatalf("summaries for a short conversation = %d, want 0", got)
	}

	if _, err := m.Prepare(context.Background(), "conv", in, true); err != nil {
		t.Fatal(err)
	}
	if got := p.summaryCalls.Load(); got != 1 {
		t.Fatalf("move summaries = %d, want 1", got)
	}
}

// AC8/R10-R13: status follows success, fallback and total failure; cache reuse
// changes nothing.
func TestStatusAfterChain(t *testing.T) {
	t.Run("success then cache reuse", func(t *testing.T) {
		p := newChainProvider(t, "p1", 90, "ok")
		m := NewManager(Config{KeepRecent: 2}, []Provider{p.provider(0.2, 1_000_000)}, nil)
		in := longBody()
		if _, err := m.Prepare(context.Background(), "conv", in, true); err != nil {
			t.Fatal(err)
		}
		st := m.Status()
		if st.LastProvider != "p1" || st.Fallback || st.LastError != "" || st.LastAt.IsZero() {
			t.Fatalf("status after success = %+v", st)
		}
		before := p.summaryCalls.Load()
		if _, err := m.Prepare(context.Background(), "conv", in, true); err != nil {
			t.Fatal(err)
		}
		if got := p.summaryCalls.Load(); got != before {
			t.Fatalf("cache reuse made %d extra summaries", got-before)
		}
		if got := m.Status(); got.LastProvider != "p1" || !got.LastAt.Equal(st.LastAt) {
			t.Fatalf("cache reuse changed status: %+v -> %+v", st, got)
		}
	})

	t.Run("fallback", func(t *testing.T) {
		p := newChainProvider(t, "p1", 90, "http500")
		fbSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"choices":[{"message":{"content":"GO SUMMARY"}}]}`)
		}))
		defer fbSrv.Close()
		fb := NewFallback(fbSrv.URL, "", "hy4-flash", "Authorization", "Bearer go", "", nil, 500_000)
		m := NewManager(Config{KeepRecent: 2}, []Provider{p.provider(0, 1_000_000)}, fb)
		if _, err := m.Prepare(context.Background(), "conv", longBody(), true); err != nil {
			t.Fatal(err)
		}
		st := m.Status()
		if st.LastProvider != "go:hy4-flash" || !st.Fallback || st.LastError != "" || st.LastAt.IsZero() {
			t.Fatalf("status after fallback = %+v", st)
		}
	})

	t.Run("total failure", func(t *testing.T) {
		p := newChainProvider(t, "p1", 90, "http500")
		m := NewManager(Config{KeepRecent: 2}, []Provider{p.provider(0, 1_000_000)}, nil)
		if _, err := m.Prepare(context.Background(), "conv", longBody(), true); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("err = %v, want ErrUnavailable", err)
		}
		st := m.Status()
		if st.LastProvider != "" || st.Fallback || st.LastError == "" || st.LastAt.IsZero() {
			t.Fatalf("status after failure = %+v", st)
		}
	})
}

// AC15: status and logs never carry a key or a provider base.
func TestCompactStatusRedactsSecrets(t *testing.T) {
	logs := captureLogs(t)
	const key = "KEY-SENTINEL-1e2f3a"
	const baseSuffix = "/BASE-SENTINEL"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom "+key+" at "+r.Host+baseSuffix, http.StatusInternalServerError)
	}))
	defer srv.Close()
	base := srv.URL + baseSuffix
	p := Provider{Name: "p1", Client: NewClient(base, key, "m"), QuotaFloor: 0}
	m := NewManager(Config{KeepRecent: 2}, []Provider{p}, nil)

	out, err := m.Prepare(context.Background(), "conv", longBody(), true)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	if out != nil {
		t.Fatal("returned a body after total failure")
	}
	st := m.Status()
	if st.LastError == "" || len(st.LastError) > 200 {
		t.Fatalf("lastError = %q", st.LastError)
	}
	if strings.Contains(st.LastError, key) || strings.Contains(st.LastError, baseSuffix) {
		t.Fatalf("lastError leaked a secret or base: %q", st.LastError)
	}
	if strings.Contains(logs.String(), key) || strings.Contains(logs.String(), baseSuffix) {
		t.Fatalf("logs leaked a secret or base: %s", logs.String())
	}
	clean := m.sanitize("failure " + key + " via " + base)
	if strings.Contains(clean, key) || strings.Contains(clean, base) {
		t.Fatalf("sanitize left a secret: %q", clean)
	}
	if len(m.sanitize(strings.Repeat("x", 1000))) != 200 {
		t.Fatal("sanitize did not truncate to 200 characters")
	}
}

// AC7: each provider's max_input_tokens decides how many calls a long text
// takes, and every part carries the existing framing.
func TestSummarizeSplitUsesProviderLimit(t *testing.T) {
	var messages []string
	for i := 0; i < 12; i++ {
		messages = append(messages, strings.Repeat(fmt.Sprintf("%02d", i), 150))
	}
	in := body(messages...)
	parsed, err := Parse(in)
	if err != nil {
		t.Fatal(err)
	}
	cut := parsed.PlanCut(2)
	text := parsed.TextFor(cut)

	for _, maxInput := range []int{50, 400} {
		t.Run(fmt.Sprintf("max %d", maxInput), func(t *testing.T) {
			p := newChainProvider(t, "p1", 90, "ok")
			m := NewManager(Config{KeepRecent: 2}, []Provider{p.provider(0, maxInput)}, nil)
			out, err := m.Prepare(context.Background(), "conv", in, true)
			if err != nil {
				t.Fatal(err)
			}
			want := len(splitEven(text, maxInput))
			if got := int(p.summaryCalls.Load()); got != want {
				t.Fatalf("summary calls = %d, want %d", got, want)
			}
			if want > 1 {
				for i, raw := range p.requests() {
					var req struct {
						Messages []struct {
							Content string `json:"content"`
						} `json:"messages"`
					}
					if err := json.Unmarshal([]byte(raw), &req); err != nil {
						t.Fatal(err)
					}
					prefix := fmt.Sprintf("Part %d of %d.", i+1, want)
					if !strings.HasPrefix(req.Messages[0].Content, prefix) {
						t.Fatalf("call %d content starts %q, want %q", i+1, req.Messages[0].Content[:min(30, len(req.Messages[0].Content))], prefix)
					}
				}
			}
			for i := 1; i <= want; i++ {
				if !strings.Contains(string(out), fmt.Sprintf("SUMMARY-p1-%d", i)) {
					t.Fatalf("joined summary lacks part %d: %s", i, out)
				}
			}
		})
	}
}
