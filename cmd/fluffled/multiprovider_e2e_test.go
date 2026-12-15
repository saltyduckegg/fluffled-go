package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	e2eKeyOne = "sk-e2e-open-design-key-one"
	e2eKeyTwo = "sk-e2e-opencode-go-key-two"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type e2eRequest struct {
	path string
	auth string
	hdr  http.Header
	body []byte
}

type e2eFake struct {
	srv       *httptest.Server
	mu        sync.Mutex
	chatReqs  []e2eRequest
	usageReqs []e2eRequest
	chatCode  int32
	chatBody  string
	usagePct  int64
	usageFail atomic.Bool
	usageBad  atomic.Bool
}

func newE2EFake(t *testing.T, chatPath, usagePath, wantAuth string, wantExtra string) *e2eFake {
	t.Helper()
	f := &e2eFake{chatCode: http.StatusOK, chatBody: "{}"}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req := e2eRequest{path: r.URL.Path, auth: r.Header.Get("Authorization"), hdr: r.Header.Clone(), body: body}
		if r.URL.Path == usagePath {
			f.mu.Lock()
			f.usageReqs = append(f.usageReqs, req)
			f.mu.Unlock()
			if r.Header.Get("Authorization") != "Bearer "+wantAuth || r.Header.Get(wantExtra) == "" {
				f.usageBad.Store(true)
				http.Error(w, "bad usage auth/header", http.StatusUnauthorized)
				return
			}
			if f.usageFail.Load() {
				http.Error(w, "usage endpoint temporarily unavailable", http.StatusInternalServerError)
				return
			}
			pct := atomic.LoadInt64(&f.usagePct)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"usage":{"rolling":{"percent":0},"weekly":{"percent":%d},"monthly":{"percent":20}}}`, pct)
			return
		}
		f.mu.Lock()
		f.chatReqs = append(f.chatReqs, req)
		code := int(atomic.LoadInt32(&f.chatCode))
		respBody := f.chatBody
		f.mu.Unlock()
		if r.URL.Path != chatPath {
			http.Error(w, "wrong chat path: "+r.URL.Path, http.StatusNotFound)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+wantAuth {
			http.Error(w, "wrong auth", http.StatusUnauthorized)
			return
		}
		if r.Header.Get(wantExtra) == "" {
			http.Error(w, "missing extra header", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if code == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		w.WriteHeader(code)
		_, _ = io.WriteString(w, respBody)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *e2eFake) setChat(code int, body string) {
	atomic.StoreInt32(&f.chatCode, int32(code))
	f.mu.Lock()
	f.chatBody = body
	f.mu.Unlock()
}

func (f *e2eFake) setWeekly(pct int)      { atomic.StoreInt64(&f.usagePct, int64(pct)) }
func (f *e2eFake) setUsageFail(fail bool) { f.usageFail.Store(fail) }

func (f *e2eFake) chat() []e2eRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]e2eRequest, len(f.chatReqs))
	copy(out, f.chatReqs)
	return out
}

func (f *e2eFake) usage() []e2eRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]e2eRequest, len(f.usageReqs))
	copy(out, f.usageReqs)
	return out
}

func freeLoopbackAddr(t *testing.T) (string, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr, "http://" + addr
}

func makeE2EBinary(t *testing.T) string {
	t.Helper()
	name := "fluffled-e2e"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	bin := filepath.Join(t.TempDir(), name)
	cmd := exec.Command("go", "build", "-o", bin, ".")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build daemon: %v\n%s", err, out)
	}
	return bin
}

func getStatus(base string) (string, map[string]any, error) {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(base + "/status")
	if err != nil {
		return "", nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", nil, err
	}
	var v map[string]any
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", nil, err
	}
	return string(raw), v, nil
}

func waitStatus(t *testing.T, base string, timeout time.Duration, what string, cond func(map[string]any) bool) (string, map[string]any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	var lastV map[string]any
	var lastErr error
	for time.Now().Before(deadline) {
		last, lastV, lastErr = getStatus(base)
		if lastErr == nil && cond(lastV) {
			return last, lastV
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("status never satisfied %s (last err %v, body %s)", what, lastErr, last)
	return last, lastV
}

func providerEntry(t *testing.T, v map[string]any, name string) map[string]any {
	t.Helper()
	list, ok := v["providers"].([]any)
	if !ok {
		t.Fatalf("status providers = %v", v["providers"])
	}
	for _, raw := range list {
		p, _ := raw.(map[string]any)
		if p["name"] == name {
			return p
		}
	}
	t.Fatalf("provider %q not in status: %v", name, list)
	return nil
}

func postChat(t *testing.T, base, session string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions",
		strings.NewReader(`{"model":"client-model","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Opencode-Session", session)
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("chat request: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// AC18: end-to-end daemon with local fake upstreams and usage endpoints. The
// node starts from a multi-provider config, serves via provider 1, falls over
// to provider 2 on 429 (transparent retry of the same request) and on weekly
// full usage, and exposes the active provider, fallback reason and per-provider
// state in /status. Everything runs on loopback with dummy keys.
func TestDaemonMultiProviderEndToEnd(t *testing.T) {
	bin := makeE2EBinary(t)
	p1 := newE2EFake(t, "/v1/chat/completions", "/usage", e2eKeyOne, "X-Usage-P1")
	p2 := newE2EFake(t, "/inference/go/openai/v1/chat/completions", "/inference/go/v1/usage", e2eKeyTwo, "X-Usage-P2")
	p1.setWeekly(0)
	p2.setWeekly(10)
	p1.setChat(http.StatusOK, `{"provider":"open-design"}`)
	p2.setChat(http.StatusOK, `{"provider":"opencode-go"}`)

	dir := t.TempDir()
	key1 := filepath.Join(dir, "open-design.key")
	key2 := filepath.Join(dir, "opencode-go.key")
	if err := os.WriteFile(key1, []byte(e2eKeyOne+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key2, []byte(e2eKeyTwo+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	listen, base := freeLoopbackAddr(t)
	cfg := map[string]any{
		"id":                     "node-e2e",
		"role":                   "node",
		"listen":                 listen,
		"key_id":                 "node-e2e",
		"session_salt":           "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"session_state_file":     filepath.Join(dir, "session-state.jsonl"),
		"status_refresh_seconds": 1,
		"status_max_age_seconds": 60,
		"client_identity":        map[string]any{"mode": "off"},
		"network":                map[string]any{"family": "auto"},
		"providers": []map[string]any{
			{
				"name":             "provider-one",
				"base_url":         p1.srv.URL,
				"path_prefix":      "",
				"session_header":   "X-Opencode-Session",
				"request_encoding": "auto",
				"usage_url":        "/usage",
				"usage_key":        "",
				"auth_header":      "Authorization",
				"auth_scheme":      "Bearer",
				"extra_headers":    map[string]string{"X-Usage-P1": "yes"},
				"key_file":         key1,
				"model":            "deepseek-v4.1-flash-eco",
				"cooldown_seconds": 1,
			},
			{
				"name":             "opencode-go",
				"base_url":         p2.srv.URL,
				"path_prefix":      "/inference/go/openai",
				"session_header":   "X-Opencode-Session",
				"request_encoding": "auto",
				"usage_url":        "/inference/go/v1/usage",
				"usage_key":        "opencode",
				"auth_header":      "Authorization",
				"auth_scheme":      "Bearer",
				"extra_headers":    map[string]string{"X-Usage-P2": "yes"},
				"key_file":         key2,
				"cooldown_seconds": 1,
			},
		},
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	logs := &lockedBuffer{}
	cmd := exec.Command(bin, "-config", cfgPath)
	cmd.Stdout = logs
	cmd.Stderr = logs
	cmd.Env = append(os.Environ(), "NO_PROXY=127.0.0.1,localhost", "no_proxy=127.0.0.1,localhost")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start daemon: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})

	// Wait until the daemon answers /status and both usage snapshots warmed up.
	statusRaw, statusV := waitStatus(t, base, 10*time.Second, "daemon ready with usage snapshots", func(v map[string]any) bool {
		if v["role"] != "node" {
			return false
		}
		list, ok := v["providers"].([]any)
		if !ok || len(list) != 2 {
			return false
		}
		ok0, _ := list[0].(map[string]any)
		ok1, _ := list[1].(map[string]any)
		return ok0["ok"] == true && ok1["ok"] == true
	})
	_ = statusRaw
	if p1.usageBad.Load() || p2.usageBad.Load() {
		t.Fatalf("usage endpoints saw wrong auth/headers: p1=%v p2=%v", p1.usageBad.Load(), p2.usageBad.Load())
	}
	if len(p1.usage()) == 0 || len(p2.usage()) == 0 {
		t.Fatalf("usage polling did not reach both providers: p1=%d p2=%d", len(p1.usage()), len(p2.usage()))
	}
	if got := p1.usage()[0]; got.auth != "Bearer "+e2eKeyOne || got.path != "/usage" {
		t.Fatalf("provider 1 usage request = %+v", got)
	}
	if got := p2.usage()[0]; got.auth != "Bearer "+e2eKeyTwo || got.path != "/inference/go/v1/usage" {
		t.Fatalf("provider 2 usage request = %+v", got)
	}
	for _, key := range []string{"key", "ok", "fresh", "headroom", "windows", "spend", "egress", "serveLocal", "draining", "id", "role", "binding"} {
		if _, ok := statusV[key]; !ok {
			t.Fatalf("/status missing legacy field %q: %v", key, statusV)
		}
	}

	// Phase A: new session is served by provider 1 with its own key and model.
	code, body := postChat(t, base, "e2e-sess-a")
	if code != http.StatusOK || body != `{"provider":"open-design"}` {
		t.Fatalf("phase A response = %d %q", code, body)
	}
	if len(p1.chat()) != 1 || len(p2.chat()) != 0 {
		t.Fatalf("phase A provider requests = p1:%d p2:%d", len(p1.chat()), len(p2.chat()))
	}
	r1 := p1.chat()[0]
	if r1.auth != "Bearer "+e2eKeyOne || r1.path != "/v1/chat/completions" {
		t.Fatalf("phase A provider 1 request = %+v", r1)
	}
	if !strings.Contains(string(r1.body), `"model":"deepseek-v4.1-flash-eco"`) {
		t.Fatalf("phase A model rewrite missing: %s", r1.body)
	}
	if strings.Contains(string(r1.body), e2eKeyTwo) {
		t.Fatal("phase A request contained fallback key")
	}

	// Phase B: provider 1 answers 429; the same buffered request is retried on
	// provider 2 and returns 200 from it.
	p1.setChat(http.StatusTooManyRequests, `{"error":{"type":"rate_limit_error","message":"rate limit exceeded"}}`)
	code, body = postChat(t, base, "e2e-sess-a")
	if code != http.StatusOK || body != `{"provider":"opencode-go"}` {
		t.Fatalf("phase B response = %d %q", code, body)
	}
	if len(p1.chat()) != 2 || len(p2.chat()) != 1 {
		t.Fatalf("phase B provider requests = p1:%d p2:%d", len(p1.chat()), len(p2.chat()))
	}
	r2 := p2.chat()[0]
	if r2.auth != "Bearer "+e2eKeyTwo || r2.path != "/inference/go/openai/v1/chat/completions" {
		t.Fatalf("phase B provider 2 request = %+v", r2)
	}
	if !strings.Contains(string(r2.body), `"model":"client-model"`) {
		t.Fatalf("phase B fallback model = %s", r2.body)
	}
	if got := r2.hdr.Get("X-Opencode-Session"); got != "e2e-sess-a" {
		t.Fatalf("phase B fallback session header = %q", got)
	}
	statusRaw, statusV = waitStatus(t, base, 3*time.Second, "active fallback rate_limited", func(v map[string]any) bool {
		if v["activeProvider"] != "opencode-go" || v["fallbackReason"] != "rate_limited" {
			return false
		}
		pp := providerEntry(t, v, "provider-one")
		fb := providerEntry(t, v, "opencode-go")
		return pp["cooling"] == true && pp["reason"] == "rate_limited" && fb["active"] == true
	})
	_ = statusRaw
	pp := providerEntry(t, statusV, "provider-one")
	fb := providerEntry(t, statusV, "opencode-go")
	if pp["usable"] != false || pp["cooldownUntil"] == nil || pp["cooldownUntil"] == "" {
		t.Fatalf("phase B provider 1 state = %v", pp)
	}
	if fb["usable"] != true || fb["fallbackReason"] != "rate_limited" {
		t.Fatalf("phase B provider 2 state = %v", fb)
	}
	weekly2 := fb["windows"].(map[string]any)["weekly"].(map[string]any)["percent"]
	if weekly2 != float64(10) {
		t.Fatalf("phase B p2 weekly = %v, want independent snapshot 10", weekly2)
	}
	if strings.Contains(statusRaw, e2eKeyOne) || strings.Contains(statusRaw, e2eKeyTwo) {
		t.Fatalf("/status leaked a provider key")
	}

	// Phase C: provider 1 recovers transport-wise, and its usage endpoint now
	// reports weekly-full. A new session skips provider 1 and is served by 2
	// without contacting provider 1.
	p1.setChat(http.StatusOK, `{"provider":"open-design"}`)
	p1.setWeekly(100)
	waitStatus(t, base, 5*time.Second, "provider 1 weekly full", func(v map[string]any) bool {
		pp := providerEntry(t, v, "provider-one")
		return pp["weeklyFull"] == true && pp["usable"] == false && pp["reason"] == "weekly_full"
	})
	beforeP1 := len(p1.chat())
	code, body = postChat(t, base, "e2e-sess-b")
	if code != http.StatusOK || body != `{"provider":"opencode-go"}` {
		t.Fatalf("phase C response = %d %q", code, body)
	}
	if len(p1.chat()) != beforeP1 || len(p2.chat()) != 2 {
		t.Fatalf("phase C provider requests = p1:%d p2:%d", len(p1.chat()), len(p2.chat()))
	}
	_, statusV = waitStatus(t, base, 3*time.Second, "weekly full fallback status", func(v map[string]any) bool {
		if v["activeProvider"] != "opencode-go" || v["fallbackReason"] != "weekly_full" {
			return false
		}
		pp := providerEntry(t, v, "provider-one")
		return pp["weeklyFull"] == true && pp["usable"] == false && pp["reason"] == "weekly_full"
	})
	pp = providerEntry(t, statusV, "provider-one")
	if pp["windows"].(map[string]any)["weekly"].(map[string]any)["percent"] != float64(100) {
		t.Fatalf("phase C provider 1 windows = %v", pp["windows"])
	}
	fb = providerEntry(t, statusV, "opencode-go")
	if fb["ok"] != true || fb["fresh"] != true || fb["active"] != true || fb["fallbackReason"] != "weekly_full" {
		t.Fatalf("phase C provider 2 status = %v", fb)
	}
	if fb["windows"].(map[string]any)["weekly"].(map[string]any)["percent"] != float64(10) {
		t.Fatalf("phase C provider 2 snapshot changed when provider 1 became full: %v", fb["windows"])
	}
	if p1.usageBad.Load() || p2.usageBad.Load() {
		t.Fatalf("usage endpoints saw wrong auth/headers during refresh")
	}

	// Phase D: provider 1's cooldown expires and its weekly window resets to 5%.
	// A new session selects provider 1 again.
	p1.setWeekly(5)
	waitStatus(t, base, 5*time.Second, "provider 1 usable after reset and cooldown", func(v map[string]any) bool {
		pp := providerEntry(t, v, "provider-one")
		return pp["weeklyFull"] == false && pp["usable"] == true && pp["cooling"] == false
	})
	code, body = postChat(t, base, "e2e-sess-c")
	if code != http.StatusOK || body != `{"provider":"open-design"}` {
		t.Fatalf("phase D response = %d %q", code, body)
	}
	if len(p1.chat()) != beforeP1+1 {
		t.Fatalf("phase D provider 1 requests = %d, want %d", len(p1.chat()), beforeP1+1)
	}
	_, statusV = waitStatus(t, base, 3*time.Second, "active provider back to open-design", func(v map[string]any) bool {
		if v["activeProvider"] != "provider-one" {
			return false
		}
		pp := providerEntry(t, v, "provider-one")
		return pp["usable"] == true && pp["active"] == true && pp["weeklyFull"] == false
	})
	if fb := providerEntry(t, statusV, "opencode-go"); fb["active"] != false {
		t.Fatalf("phase D provider 2 still active: %v", fb)
	}
	if f := statusV["fallbackReason"]; f != nil && f != "" {
		t.Fatalf("phase D fallbackReason = %v, want empty after returning to primary", f)
	}

	// Phase E: provider 1's usage endpoint starts failing while provider 2's
	// keeps succeeding. Provider 1 keeps its last snapshot and records the
	// error; provider 2's snapshot is untouched.
	p1.setUsageFail(true)
	_, statusV = waitStatus(t, base, 5*time.Second, "provider 1 usage error with old snapshot", func(v map[string]any) bool {
		pp := providerEntry(t, v, "provider-one")
		errText, _ := pp["error"].(string)
		if !strings.Contains(errText, "500") {
			return false
		}
		weekly, _ := pp["windows"].(map[string]any)["weekly"].(map[string]any)["percent"].(float64)
		return weekly == 5 && pp["ok"] == true
	})
	pp = providerEntry(t, statusV, "provider-one")
	if pp["usable"] != true || pp["weeklyFull"] != false {
		t.Fatalf("phase E provider 1 status = %v", pp)
	}
	fb = providerEntry(t, statusV, "opencode-go")
	if fb["windows"].(map[string]any)["weekly"].(map[string]any)["percent"] != float64(10) ||
		fb["error"] != nil || fb["usable"] != true {
		t.Fatalf("phase E provider 2 corrupted by provider 1 usage failure: %v", fb)
	}

	logText := logs.String()
	for _, secret := range []string{e2eKeyOne, e2eKeyTwo} {
		if strings.Contains(logText, secret) {
			t.Fatalf("daemon logs leaked key %q", secret)
		}
	}
	for _, want := range []string{"provider-one", "opencode-go", "rate_limited", "weekly_full"} {
		if !strings.Contains(logText, want) {
			t.Fatalf("daemon logs missing %q: %s", want, logText)
		}
	}
}

// A preferred provider without a usage endpoint (OpenDesign) must not leave
// the legacy top-level status empty: hub placement reads that status and would
// treat the node as unavailable. The first provider that has a usage endpoint
// feeds the top-level snapshot while priority selection stays unchanged.
func TestDaemonTopLevelStatusUsesUsageProvider(t *testing.T) {
	bin := makeE2EBinary(t)
	p1 := newE2EFake(t, "/v1/chat/completions", "/usage", e2eKeyOne, "X-Usage-P1")
	p2 := newE2EFake(t, "/inference/go/openai/v1/chat/completions", "/inference/go/v1/usage", e2eKeyTwo, "X-Usage-P2")
	p2.setWeekly(20)
	p1.setChat(http.StatusOK, `{"provider":"open-design"}`)

	dir := t.TempDir()
	key1 := filepath.Join(dir, "open-design.key")
	key2 := filepath.Join(dir, "opencode-go.key")
	if err := os.WriteFile(key1, []byte(e2eKeyOne+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key2, []byte(e2eKeyTwo+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	listen, base := freeLoopbackAddr(t)
	cfg := map[string]any{
		"id":                     "node-top-status",
		"role":                   "node",
		"listen":                 listen,
		"key_id":                 "node-top-status",
		"session_salt":           "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"session_state_file":     filepath.Join(dir, "session-state.jsonl"),
		"status_refresh_seconds": 1,
		"status_max_age_seconds": 60,
		"client_identity":        map[string]any{"mode": "off"},
		"network":                map[string]any{"family": "auto"},
		"providers": []map[string]any{
			{
				"name":             "open-design",
				"base_url":         p1.srv.URL,
				"path_prefix":      "",
				"session_header":   "X-Opencode-Session",
				"request_encoding": "auto",
				"usage_url":        "",
				"usage_key":        "",
				"auth_header":      "Authorization",
				"auth_scheme":      "Bearer",
				"extra_headers":    map[string]string{"X-Usage-P1": "yes"},
				"key_file":         key1,
				"model":            "deepseek-v4.1-flash-eco",
				"cooldown_seconds": 1,
			},
			{
				"name":             "opencode-go",
				"base_url":         p2.srv.URL,
				"path_prefix":      "/inference/go/openai",
				"session_header":   "X-Opencode-Session",
				"request_encoding": "auto",
				"usage_url":        "/inference/go/v1/usage",
				"usage_key":        "opencode",
				"auth_header":      "Authorization",
				"auth_scheme":      "Bearer",
				"extra_headers":    map[string]string{"X-Usage-P2": "yes"},
				"key_file":         key2,
				"cooldown_seconds": 1,
			},
		},
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	logs := &lockedBuffer{}
	cmd := exec.Command(bin, "-config", cfgPath)
	cmd.Stdout = logs
	cmd.Stderr = logs
	cmd.Env = append(os.Environ(), "NO_PROXY=127.0.0.1,localhost", "no_proxy=127.0.0.1,localhost")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start daemon: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_, _ = cmd.Process.Wait()
	})

	_, statusV := waitStatus(t, base, 10*time.Second, "top-level status fed by provider with usage endpoint", func(v map[string]any) bool {
		if v["ok"] != true {
			return false
		}
		windows, _ := v["windows"].(map[string]any)
		weekly, _ := windows["weekly"].(map[string]any)
		return weekly["percent"] == float64(20)
	})
	if headroom, _ := statusV["headroom"].(float64); headroom <= 0 {
		t.Fatalf("top-level headroom = %v, want > 0", statusV["headroom"])
	}
	if got := providerEntry(t, statusV, "open-design"); got["usable"] != true || got["ok"] != false {
		t.Fatalf("open-design status = %v, want usable=true ok=false (no usage endpoint)", got)
	}
	if got := providerEntry(t, statusV, "opencode-go"); got["ok"] != true {
		t.Fatalf("opencode-go status = %v, want ok=true", got)
	}
	if len(p1.usage()) != 0 {
		t.Fatalf("provider without usage_url was polled %d times", len(p1.usage()))
	}
	if len(p2.usage()) == 0 {
		t.Fatalf("provider with usage_url was not polled")
	}
	if code, body := postChat(t, base, "sess-top-status"); code != http.StatusOK || body != `{"provider":"open-design"}` {
		t.Fatalf("chat through priority provider = %d %q", code, body)
	}
	for _, secret := range []string{e2eKeyOne, e2eKeyTwo} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("daemon logs leaked key %q", secret)
		}
	}
}
