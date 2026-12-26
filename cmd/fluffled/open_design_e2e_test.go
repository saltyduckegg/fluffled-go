package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/tlsutil"
)

type e2eODRecord struct {
	method string
	path   string
	query  string
	auth   string
	header http.Header
	body   []byte
}

type e2eODFake struct {
	srv            *httptest.Server
	wantAuth       string
	usagePath      string
	mu             sync.Mutex
	chatCode       int
	probeCode      int
	chatBody       string
	probeBody      string
	usageMonthly   int
	usageWeekly    int
	chatReqs       []e2eODRecord
	probeReqs      []e2eODRecord
	usageReqs      []e2eODRecord
	badAuth        atomic.Bool
	unexpectedPath atomic.Bool
}

func newE2EODFake(t *testing.T, wantAuth, usagePath string, monthly, weekly int) *e2eODFake {
	t.Helper()
	f := &e2eODFake{
		wantAuth:     wantAuth,
		usagePath:    usagePath,
		chatCode:     http.StatusOK,
		probeCode:    http.StatusOK,
		chatBody:     `{"provider":"open-design"}`,
		probeBody:    `{"choices":[{"message":{"content":"ok"}}]}`,
		usageMonthly: monthly,
		usageWeekly:  weekly,
	}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		rec := e2eODRecord{
			method: r.Method, path: r.URL.Path, query: r.URL.RawQuery,
			auth: r.Header.Get("Authorization"), header: r.Header.Clone(), body: body,
		}
		authOK := r.Header.Get("Authorization") == "Bearer "+f.wantAuth
		if !authOK {
			f.badAuth.Store(true)
		}
		if f.usagePath != "" && r.URL.Path == f.usagePath {
			f.mu.Lock()
			f.usageReqs = append(f.usageReqs, rec)
			monthly, weekly := f.usageMonthly, f.usageWeekly
			f.mu.Unlock()
			if !authOK {
				http.Error(w, "bad usage auth", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"usage":{"rolling":{"percent":0},"weekly":{"percent":%d},"monthly":{"percent":%d}}}`, weekly, monthly)
			return
		}
		isProbe := bytes.Contains(body, []byte(`"max_tokens":1`))
		f.mu.Lock()
		if isProbe {
			f.probeReqs = append(f.probeReqs, rec)
		} else {
			f.chatReqs = append(f.chatReqs, rec)
		}
		code := f.chatCode
		respBody := f.chatBody
		if isProbe {
			code = f.probeCode
			respBody = f.probeBody
		}
		if f.usagePath == "" && r.URL.Path != "/od/v1/chat/completions" && isProbe {
			f.unexpectedPath.Store(true)
		}
		f.mu.Unlock()
		if !authOK {
			http.Error(w, "bad auth", http.StatusUnauthorized)
			return
		}
		if f.usagePath != "" && r.URL.Path != "/inference/go/openai/v1/chat/completions" {
			f.unexpectedPath.Store(true)
		}
		if code == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, respBody)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *e2eODFake) setChat(code int, body string) {
	f.mu.Lock()
	f.chatCode, f.chatBody = code, body
	f.mu.Unlock()
}

func (f *e2eODFake) setProbe(code int, body string) {
	f.mu.Lock()
	f.probeCode, f.probeBody = code, body
	f.mu.Unlock()
}

func (f *e2eODFake) chats() []e2eODRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]e2eODRecord, len(f.chatReqs))
	copy(out, f.chatReqs)
	return out
}

func (f *e2eODFake) probes() []e2eODRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]e2eODRecord, len(f.probeReqs))
	copy(out, f.probeReqs)
	return out
}

type e2eDaemon struct {
	name string
	base string
	cmd  *exec.Cmd
	logs *lockedBuffer
}

func waitE2ECond(t *testing.T, timeout time.Duration, what string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		if ok, detail := cond(); ok {
			return
		} else {
			last = detail
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s: %s", what, last)
}

func waitStatusRaw(t *testing.T, base string, timeout time.Duration, what string, cond func(raw string, v map[string]any) bool) (string, map[string]any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastRaw string
	var lastV map[string]any
	var lastErr error
	for time.Now().Before(deadline) {
		raw, v, err := getStatus(base)
		if err == nil && cond(raw, v) {
			return raw, v
		}
		lastRaw, lastV, lastErr = raw, v, err
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("status %s not ready: err=%v v=%v raw=%s", what, lastErr, lastV, lastRaw)
	return lastRaw, lastV
}

func statusProvider(t *testing.T, v map[string]any, name string) map[string]any {
	t.Helper()
	list, _ := v["providers"].([]any)
	for _, raw := range list {
		p, _ := raw.(map[string]any)
		if p["name"] == name {
			return p
		}
	}
	return nil
}

func openDesignAccount(t *testing.T, v map[string]any) map[string]any {
	t.Helper()
	od, _ := v["openDesign"].(map[string]any)
	if od == nil {
		return nil
	}
	accounts, _ := od["accounts"].([]any)
	if len(accounts) == 0 {
		return nil
	}
	acct, _ := accounts[0].(map[string]any)
	return acct
}

func statusString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

func waitLogContains(t *testing.T, d *e2eDaemon, want string, timeout time.Duration) {
	t.Helper()
	waitE2ECond(t, timeout, d.name+" logs contain "+want, func() (bool, string) {
		return strings.Contains(d.logs.String(), want), "log tail: " + tailString(d.logs.String(), 800)
	})
}

func tailString(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[len(s)-n:]
}

// TestDaemonOpenDesignPlacementAndProbeEndToEnd runs two hubs, a multi-provider
// laptop node and a legacy node-c over loopback with fake upstreams. It proves
// the time-share new-session placement (both shares configured to 0.90 for a
// wall-clock-independent distribution), laptop/opencode-go as an independent hinted
// candidate, a 429 -> shared 5h-style block -> failed probe -> next probe 5h
// later (configured short) -> successful probe -> 90% resumption, probe dedup
// across hubs, and no key leakage in logs, status or control messages.
func TestDaemonOpenDesignPlacementAndProbeEndToEnd(t *testing.T) {
	bin := makeE2EBinary(t)
	dir := t.TempDir()

	// Dummy provider keys and upstream fakes.
	odKey := "sk-e2e-od-secret-aaa"
	ocKey := "sk-e2e-oc-secret-bbb"
	hubAKey := "sk-e2e-hub-a-secret-ccc"
	hubBKey := "sk-e2e-hub-b-secret-ddd"
	nodeCKey := "sk-e2e-node-c-secret-eee"
	writeKey := func(name, secret string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(secret+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	odKeyPath := writeKey("od.key", odKey)
	ocKeyPath := writeKey("oc.key", ocKey)
	hubAKeyPath := writeKey("hub-a.key", hubAKey)
	hubBKeyPath := writeKey("hub-b.key", hubBKey)
	nodeCKeyPath := writeKey("node-c.key", nodeCKey)

	odFake := newE2EODFake(t, odKey, "", 0, 0) // OpenDesign has no usage endpoint
	ocFake := newE2EODFake(t, ocKey, "/inference/go/v1/usage", 2, 5)
	hubAFake := newE2EODFake(t, hubAKey, "/inference/go/v1/usage", 80, 10)
	hubAFake.setChat(http.StatusOK, `{"provider":"hub-a"}`)
	hubBFake := newE2EODFake(t, hubBKey, "/inference/go/v1/usage", 80, 10)
	hubBFake.setChat(http.StatusOK, `{"provider":"hub-b"}`)
	nodeCFake := newE2EODFake(t, nodeCKey, "/inference/go/v1/usage", 80, 10)
	nodeCFake.setChat(http.StatusOK, `{"provider":"node-c"}`)
	// Baseline OpenDesign and OpenCode answers.
	odFake.setChat(http.StatusOK, `{"provider":"open-design"}`)
	ocFake.setChat(http.StatusOK, `{"provider":"opencode-go"}`)

	// Hub TLS certs/fingerprints and loopback addresses.
	hubADir := filepath.Join(dir, "hub-a")
	hubBDir := filepath.Join(dir, "hub-b")
	_ = os.MkdirAll(hubADir, 0o700)
	_ = os.MkdirAll(hubBDir, 0o700)
	certA, err := tlsutil.LoadOrCreate(filepath.Join(hubADir, "cert.pem"), filepath.Join(hubADir, "key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	certB, err := tlsutil.LoadOrCreate(filepath.Join(hubBDir, "cert.pem"), filepath.Join(hubBDir, "key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	fpA, fpB := tlsutil.Fingerprint(certA), tlsutil.Fingerprint(certB)
	listenA, baseA := freeLoopbackAddr(t)
	listenB, baseB := freeLoopbackAddr(t)
	listenLaptop, baseLaptop := freeLoopbackAddr(t)
	listenNodeC, baseNodeC := freeLoopbackAddr(t)
	forwardA, _ := freeLoopbackAddr(t)
	forwardB, _ := freeLoopbackAddr(t)
	saltA := strings.Repeat("0a", 32)
	saltB := strings.Repeat("0b", 32)
	saltLaptop := strings.Repeat("0c", 32)
	saltNodeC := strings.Repeat("0d", 32)

	hubProvider := func(fake *e2eODFake, keyPath, model string) map[string]any {
		return map[string]any{
			"name": "opencode-go", "base_url": fake.srv.URL,
			"path_prefix": "/inference/go/openai", "session_header": "X-Opencode-Session",
			"request_encoding": "none", "usage_url": "/inference/go/v1/usage",
			"usage_key": "opencode", "auth_header": "Authorization", "auth_scheme": "Bearer",
			"key_file": keyPath, "model": model, "cooldown_seconds": 60,
		}
	}
	hubAProvider := hubProvider(hubAFake, hubAKeyPath, "hub-a-model")
	hubBProvider := hubProvider(hubBFake, hubBKeyPath, "hub-b-model")
	hubACfg := map[string]any{
		"id": "hub-a", "role": "hub", "cluster_id": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"listen": listenA, "forward_listen": forwardA,
		"key_id": "hub-a", "session_salt": saltA,
		"tls_cert": filepath.Join(hubADir, "cert.pem"), "tls_key": filepath.Join(hubADir, "key.pem"),
		"hub_placement_state_file": filepath.Join(hubADir, "placement.jsonl"),
		"status_refresh_seconds":   1, "status_max_age_seconds": 60,
		"open_design_block_seconds": 2, "open_design_probe_timeout_seconds": 1,
		"open_design_peak_share": 0.90, "open_design_offpeak_share": 0.90,
		"client_identity": map[string]any{"mode": "off"}, "network": map[string]any{"family": "auto"},
		"providers": []map[string]any{hubAProvider},
		"peers": []map[string]any{
			{"id": "laptop", "kind": "node", "token": "la"},
			{"id": "node-c", "kind": "node", "token": "nca"},
			{"id": "hub-b", "kind": "hub", "token": "ab", "addr": forwardB, "fingerprint": fpB},
		},
	}
	hubBCfg := map[string]any{
		"id": "hub-b", "role": "hub", "cluster_id": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"listen": listenB, "forward_listen": forwardB,
		"key_id": "hub-b", "session_salt": saltB,
		"tls_cert": filepath.Join(hubBDir, "cert.pem"), "tls_key": filepath.Join(hubBDir, "key.pem"),
		"hub_placement_state_file": filepath.Join(hubBDir, "placement.jsonl"),
		"status_refresh_seconds":   1, "status_max_age_seconds": 60,
		"open_design_block_seconds": 2, "open_design_probe_timeout_seconds": 1,
		"open_design_peak_share": 0.90, "open_design_offpeak_share": 0.90,
		"client_identity": map[string]any{"mode": "off"}, "network": map[string]any{"family": "auto"},
		"providers": []map[string]any{hubBProvider},
		"peers": []map[string]any{
			{"id": "laptop", "kind": "node", "token": "lb"},
			{"id": "node-c", "kind": "node", "token": "ncb"},
			{"id": "hub-a", "kind": "hub", "token": "ab"},
		},
	}
	laptopCfg := map[string]any{
		"id": "laptop", "role": "node", "cluster_id": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"listen": listenLaptop, "key_id": "laptop", "session_salt": saltLaptop,
		"session_state_file":     filepath.Join(dir, "laptop-session-state.jsonl"),
		"status_refresh_seconds": 1, "status_max_age_seconds": 60,
		"open_design_block_seconds": 2, "open_design_probe_timeout_seconds": 1,
		"open_design_peak_share": 0.90, "open_design_offpeak_share": 0.90,
		"client_identity": map[string]any{"mode": "off"}, "network": map[string]any{"family": "auto"},
		"providers": []map[string]any{
			{
				"name": "open-design", "base_url": odFake.srv.URL, "path_prefix": "/od",
				"session_header": "X-Opencode-Session", "request_encoding": "none",
				"auth_header": "Authorization", "auth_scheme": "Bearer",
				"extra_headers": map[string]string{"X-OD-Extra": "yes"},
				"key_file":      odKeyPath, "model": "e2e-od-model", "cooldown_seconds": 60,
			},
			{
				"name": "opencode-go", "base_url": ocFake.srv.URL,
				"path_prefix": "/inference/go/openai", "session_header": "X-Opencode-Session",
				"request_encoding": "none", "usage_url": "/inference/go/v1/usage",
				"usage_key": "opencode", "auth_header": "Authorization", "auth_scheme": "Bearer",
				"key_file": ocKeyPath, "model": "e2e-oc-model", "cooldown_seconds": 60,
			},
		},
		"hubs": []map[string]any{
			{"id": "hub-a", "addr": forwardA, "token": "la", "fingerprint": fpA},
			{"id": "hub-b", "addr": forwardB, "token": "lb", "fingerprint": fpB},
		},
	}
	nodeCCfg := map[string]any{
		"id": "node-c", "role": "node", "cluster_id": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"listen": listenNodeC, "key_id": "node-c", "session_salt": saltNodeC,
		"session_state_file":     filepath.Join(dir, "node-c-session-state.jsonl"),
		"status_refresh_seconds": 1, "status_max_age_seconds": 60,
		"client_identity": map[string]any{"mode": "off"}, "network": map[string]any{"family": "auto"},
		"provider": map[string]any{
			"name": "opencode-go", "base_url": nodeCFake.srv.URL,
			"path_prefix": "/inference/go/openai", "session_header": "X-Opencode-Session",
			"request_encoding": "none", "usage_url": "/inference/go/v1/usage",
			"usage_key": "opencode", "auth_header": "Authorization", "auth_scheme": "Bearer",
			"model": "node-c-model", "cooldown_seconds": 60,
		},
		"key_file": nodeCKeyPath,
		"hubs": []map[string]any{
			{"id": "hub-a", "addr": forwardA, "token": "nca", "fingerprint": fpA},
			{"id": "hub-b", "addr": forwardB, "token": "ncb", "fingerprint": fpB},
		},
	}

	daemon := func(name, base string, cfg map[string]any) *e2eDaemon {
		raw, err := json.MarshalIndent(cfg, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		cfgPath := filepath.Join(dir, name+"-config.json")
		if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		logs := &lockedBuffer{}
		cmd := exec.Command(bin, "-config", cfgPath)
		cmd.Stdout = logs
		cmd.Stderr = logs
		cmd.Env = append(os.Environ(), "NO_PROXY=127.0.0.1,localhost", "no_proxy=127.0.0.1,localhost")
		if err := cmd.Start(); err != nil {
			t.Fatalf("start %s: %v", name, err)
		}
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		})
		return &e2eDaemon{name: name, base: base, cmd: cmd, logs: logs}
	}
	hubA := daemon("hub-a", baseA, hubACfg)
	hubB := daemon("hub-b", baseB, hubBCfg)
	laptop := daemon("laptop", baseLaptop, laptopCfg)
	nodeC := daemon("node-c", baseNodeC, nodeCCfg)

	// Wait for readiness and interconnections.
	waitStatusRaw(t, baseA, 10*time.Second, "hub-a ready", func(_ string, v map[string]any) bool {
		return v["role"] == "hub" && v["ok"] == true && statusProvider(t, v, "opencode-go") != nil
	})
	waitStatusRaw(t, baseB, 10*time.Second, "hub-b ready", func(_ string, v map[string]any) bool {
		return v["role"] == "hub" && v["ok"] == true && statusProvider(t, v, "opencode-go") != nil
	})
	waitStatusRaw(t, baseLaptop, 10*time.Second, "laptop ready", func(_ string, v map[string]any) bool {
		od, oc := statusProvider(t, v, "open-design"), statusProvider(t, v, "opencode-go")
		return v["role"] == "node" && v["ok"] == true && od != nil && oc != nil &&
			oc["ok"] == true && oc["fresh"] == true
	})
	waitStatusRaw(t, baseNodeC, 10*time.Second, "node-c ready", func(_ string, v map[string]any) bool {
		return v["role"] == "node" && v["ok"] == true
	})
	waitLogContains(t, hubA, `peer "hub-b" connected`, 5*time.Second)
	waitLogContains(t, hubA, `node "laptop" connected`, 5*time.Second)
	waitLogContains(t, hubA, `node "node-c" connected`, 5*time.Second)
	waitLogContains(t, hubB, `node "laptop" connected`, 5*time.Second)
	waitLogContains(t, hubB, `node "node-c" connected`, 5*time.Second)
	// Let the first hub status fetch populate placement caches.
	time.Sleep(100 * time.Millisecond)

	// Phase 1: time-share new-session distribution with laptop/opencode-go as an
	// independent hinted candidate (both shares configured to 0.90).
	const baselineN = 150
	for i := 0; i < baselineN; i++ {
		session := fmt.Sprintf("e2e-placement-%03d", i)
		code, body := postChat(t, baseLaptop, session)
		if code != http.StatusOK {
			t.Fatalf("baseline session %s = %d %q", session, code, body)
		}
		if !strings.Contains(body, `"provider":"`) {
			t.Fatalf("baseline session %s body = %q", session, body)
		}
	}
	odChats := odFake.chats()
	odShare := float64(len(odChats)) / baselineN
	if odShare < 0.82 || odShare > 0.98 {
		t.Fatalf("baseline OpenDesign share = %.3f (%d/%d); want ~0.90", odShare, len(odChats), baselineN)
	}
	ocChats := ocFake.chats()
	if len(ocChats) == 0 {
		t.Fatal("laptop/opencode-go was never selected as an independent candidate")
	}
	for _, req := range odChats {
		if req.auth != "Bearer "+odKey || req.path != "/od/v1/chat/completions" {
			t.Fatalf("open-design chat request = %s %s", req.path, req.auth)
		}
		if !bytes.Contains(req.body, []byte(`"model":"e2e-od-model"`)) {
			t.Fatalf("open-design chat model rewrite missing: %s", req.body)
		}
		if req.header.Get("X-Opencode-Session") == "" || strings.HasPrefix(req.header.Get("X-Opencode-Session"), "fluffle-probe-") {
			t.Fatalf("open-design chat session header = %q", req.header.Get("X-Opencode-Session"))
		}
	}
	for _, req := range ocChats {
		if req.auth != "Bearer "+ocKey || req.path != "/inference/go/openai/v1/chat/completions" {
			t.Fatalf("laptop opencode-go request = %s %s", req.path, req.auth)
		}
		if !bytes.Contains(req.body, []byte(`"model":"e2e-oc-model"`)) {
			t.Fatalf("opencode-go model rewrite missing: %s", req.body)
		}
	}
	if odFake.badAuth.Load() || ocFake.badAuth.Load() || hubAFake.badAuth.Load() || hubBFake.badAuth.Load() || nodeCFake.badAuth.Load() {
		t.Fatal("an upstream saw the wrong provider credential")
	}
	if odFake.unexpectedPath.Load() || ocFake.unexpectedPath.Load() {
		t.Fatal("an upstream saw an unexpected request path")
	}
	totalChats := len(odFake.chats()) + len(ocFake.chats()) + len(hubAFake.chats()) + len(hubBFake.chats()) + len(nodeCFake.chats())
	if totalChats != baselineN {
		t.Fatalf("baseline upstream chats = %d; want %d", totalChats, baselineN)
	}

	// Phase 2: an OpenDesign 429 transparently retries laptop OpenCode Go and
	// promptly blocks OpenDesign across both hubs.
	odFake.setChat(http.StatusTooManyRequests, `{"error":{"type":"quota_exceeded"}}`)
	triggerSession := ""
	for i := 0; i < 30; i++ {
		session := fmt.Sprintf("e2e-trigger-%02d", i)
		odBefore := len(odFake.chats())
		code, body := postChat(t, baseLaptop, session)
		if code != http.StatusOK {
			t.Fatalf("trigger session %s = %d %q; want 200", session, code, body)
		}
		if len(odFake.chats()) > odBefore {
			triggerSession = session
			if body != `{"provider":"opencode-go"}` {
				t.Fatalf("429 transparent retry body = %q; want laptop opencode-go", body)
			}
			break
		}
	}
	if triggerSession == "" {
		t.Fatal("no session was placed on OpenDesign to trigger the 429")
	}
	foundTriggerFallback := false
	for _, req := range ocFake.chats() {
		if req.header.Get("X-Opencode-Session") == triggerSession {
			foundTriggerFallback = true
		}
		if req.auth != "Bearer "+ocKey {
			t.Fatalf("opencode fallback auth = %q", req.auth)
		}
		if strings.Contains(string(req.body), odKey) || req.header.Get("X-Od-Extra") != "" {
			t.Fatal("opencode fallback request carried OpenDesign key or headers")
		}
	}
	if !foundTriggerFallback {
		t.Fatalf("laptop opencode-go did not receive the transparent retry for %s", triggerSession)
	}

	blockedAt := time.Now()
	_, hubAV := waitStatusRaw(t, baseA, 2*time.Second, "hub-a blocked", func(_ string, v map[string]any) bool {
		acct := openDesignAccount(t, v)
		return v["openDesign"] != nil && acct != nil && acct["blocked"] == true &&
			acct["blockedUntil"] != "" && acct["nextProbeAt"] != ""
	})
	if time.Since(blockedAt) > 1500*time.Millisecond {
		t.Fatalf("block propagation took %s", time.Since(blockedAt))
	}
	_, hubBV := waitStatusRaw(t, baseB, 2*time.Second, "hub-b shared block", func(_ string, v map[string]any) bool {
		acct := openDesignAccount(t, v)
		return v["openDesign"] != nil && acct != nil && acct["blocked"] == true
	})
	acctA, acctB := openDesignAccount(t, hubAV), openDesignAccount(t, hubBV)
	if acctA["account"] != "laptop/open-design" || acctB["account"] != "laptop/open-design" {
		t.Fatalf("blocked accounts = %v / %v", acctA, acctB)
	}
	if statusString(acctA, "blockedUntil") != statusString(acctB, "blockedUntil") ||
		statusString(acctA, "nextProbeAt") != statusString(acctB, "nextProbeAt") ||
		acctA["revision"] != acctB["revision"] {
		t.Fatalf("hubs did not share identical block state: a=%v b=%v", acctA, acctB)
	}
	_, laptopBlockedV := waitStatusRaw(t, baseLaptop, 2*time.Second, "laptop open-design blocked", func(_ string, v map[string]any) bool {
		od := statusProvider(t, v, "open-design")
		oc := statusProvider(t, v, "opencode-go")
		return od != nil && od["blocked"] == true && od["blockedUntil"] != nil &&
			oc != nil && oc["usable"] == true && v["ok"] == true
	})
	if statusProvider(t, laptopBlockedV, "open-design")["nextProbeAt"] == nil {
		t.Fatalf("node open-design nextProbeAt missing: %v", statusProvider(t, laptopBlockedV, "open-design"))
	}

	// During the block, new sessions never reach OpenDesign and laptop
	// OpenCode Go remains available.
	odChatBeforeBlock := len(odFake.chats())
	ocBeforeBlock := len(ocFake.chats())
	for i := 0; i < 12; i++ {
		code, body := postChat(t, baseLaptop, fmt.Sprintf("e2e-during-block-%02d", i))
		if code != http.StatusOK {
			t.Fatalf("during-block session = %d %q", code, body)
		}
		if body == `{"provider":"open-design"}` {
			t.Fatalf("during-block session was served by OpenDesign: %q", body)
		}
	}
	if got := len(odFake.chats()); got != odChatBeforeBlock {
		t.Fatalf("OpenDesign received %d chat requests during its block", got-odChatBeforeBlock)
	}
	if len(ocFake.chats()) <= ocBeforeBlock {
		t.Fatal("laptop/opencode-go was not used during the OpenDesign block")
	}

	// Phase 3: after the block expires one hub initiates exactly one probe
	// control message; the probe inference fails (503) and both hubs record
	// the same failed result and next 5h-style probe time.
	odFake.setProbe(http.StatusServiceUnavailable, `{"error":"unavailable"}`)
	waitE2ECond(t, 5*time.Second, "first probe inference at OpenDesign fake", func() (bool, string) {
		return len(odFake.probes()) >= 1, fmt.Sprintf("probes=%d", len(odFake.probes()))
	})
	_, hubAFailedV := waitStatusRaw(t, baseA, 2*time.Second, "hub-a failed probe state", func(_ string, v map[string]any) bool {
		acct := openDesignAccount(t, v)
		return acct != nil && acct["blocked"] == true && acct["lastProbeResult"] == "failed" &&
			acct["probeAttempts"] == float64(1) && acct["nextProbeAt"] != ""
	})
	_, hubBFailedV := waitStatusRaw(t, baseB, 2*time.Second, "hub-b failed probe state", func(_ string, v map[string]any) bool {
		acct := openDesignAccount(t, v)
		return acct != nil && acct["lastProbeResult"] == "failed" && acct["probeAttempts"] == float64(1)
	})
	failedA, failedB := openDesignAccount(t, hubAFailedV), openDesignAccount(t, hubBFailedV)
	if statusString(failedA, "nextProbeAt") != statusString(failedB, "nextProbeAt") ||
		statusString(failedA, "blockedUntil") != statusString(failedB, "blockedUntil") ||
		failedA["probeAttempts"] != failedB["probeAttempts"] ||
		statusString(failedA, "lastProbeError") != "http_503" {
		t.Fatalf("failed probe state mismatch: a=%v b=%v", failedA, failedB)
	}
	probes := odFake.probes()
	if len(probes) != 1 {
		t.Fatalf("first probe window reached OpenDesign %d times; want exactly 1", len(probes))
	}
	probeReq := probes[0]
	if probeReq.method != http.MethodPost || probeReq.path != "/od/v1/chat/completions" ||
		probeReq.auth != "Bearer "+odKey || probeReq.header.Get("X-OD-Extra") != "yes" {
		t.Fatalf("probe request route/auth/headers = %s %s %q extra=%q",
			probeReq.method, probeReq.path, probeReq.auth, probeReq.header.Get("X-OD-Extra"))
	}
	var probeBody map[string]any
	if err := json.Unmarshal(probeReq.body, &probeBody); err != nil {
		t.Fatalf("probe body: %v (%s)", err, probeReq.body)
	}
	if probeBody["model"] != "e2e-od-model" || probeBody["max_tokens"] != float64(1) || probeBody["stream"] != false {
		t.Fatalf("probe body = %s", probeReq.body)
	}
	probeSession := probeReq.header.Get("X-Opencode-Session")
	if !strings.HasPrefix(probeSession, "fluffle-probe-") || strings.Contains(probeSession, "e2e-") {
		t.Fatalf("probe session header = %q; want ephemeral probe id", probeSession)
	}
	if bytes.Contains(probeReq.body, []byte(triggerSession)) || bytes.Contains(probeReq.body, []byte(ocKey)) {
		t.Fatalf("probe request leaked client data/key: %s", probeReq.body)
	}
	time.Sleep(400 * time.Millisecond)
	if got := len(odFake.probes()); got != 1 {
		t.Fatalf("duplicate probe in first window: %d", got)
	}

	// Phase 4: the next probe one block interval later succeeds (2xx); the block
	// clears on both hubs and 90/10 placement resumes.
	odFake.setChat(http.StatusOK, `{"provider":"open-design"}`)
	odFake.setProbe(http.StatusOK, `{"choices":[{"message":{"content":"ok"}}]}`)
	waitE2ECond(t, 5*time.Second, "second probe inference at OpenDesign fake", func() (bool, string) {
		return len(odFake.probes()) >= 2, fmt.Sprintf("probes=%d", len(odFake.probes()))
	})
	_, hubARecoveredV := waitStatusRaw(t, baseA, 2*time.Second, "hub-a recovered", func(_ string, v map[string]any) bool {
		acct := openDesignAccount(t, v)
		return acct != nil && acct["blocked"] == false && acct["lastProbeResult"] == "success" &&
			acct["probeAttempts"] == float64(2) && acct["recoveredAt"] != ""
	})
	_, hubBRecoveredV := waitStatusRaw(t, baseB, 2*time.Second, "hub-b recovered", func(_ string, v map[string]any) bool {
		acct := openDesignAccount(t, v)
		return acct != nil && acct["blocked"] == false && acct["lastProbeResult"] == "success" &&
			acct["probeAttempts"] == float64(2) && acct["recoveredAt"] != ""
	})
	if statusString(openDesignAccount(t, hubARecoveredV), "recoveredAt") !=
		statusString(openDesignAccount(t, hubBRecoveredV), "recoveredAt") {
		t.Fatalf("recovered times differ: %v / %v", hubARecoveredV["openDesign"], hubBRecoveredV["openDesign"])
	}
	waitStatusRaw(t, baseLaptop, 2*time.Second, "laptop open-design recovered", func(_ string, v map[string]any) bool {
		od := statusProvider(t, v, "open-design")
		oc := statusProvider(t, v, "opencode-go")
		return od != nil && od["blocked"] == false && od["lastProbeResult"] == "success" &&
			od["probeAttempts"] == float64(2) && od["recoveredAt"] != "" &&
			oc != nil && oc["usable"] == true
	})
	probes = odFake.probes()
	if len(probes) != 2 {
		t.Fatalf("probes after recovery = %d; want 2", len(probes))
	}
	if probes[1].auth != "Bearer "+odKey || probes[1].path != "/od/v1/chat/completions" ||
		!bytes.Contains(probes[1].body, []byte(`"max_tokens":1`)) {
		t.Fatalf("second probe request = %s %s %s", probes[1].path, probes[1].auth, probes[1].body)
	}
	time.Sleep(400 * time.Millisecond)
	if got := len(odFake.probes()); got != 2 {
		t.Fatalf("probes kept running after recovery: %d", got)
	}

	// 90/10 resumes.
	odBeforeRecovery := len(odFake.chats())
	const recoveryN = 100
	for i := 0; i < recoveryN; i++ {
		code, body := postChat(t, baseLaptop, fmt.Sprintf("e2e-recovered-%03d", i))
		if code != http.StatusOK {
			t.Fatalf("recovered session = %d %q", code, body)
		}
	}
	odAfter := len(odFake.chats()) - odBeforeRecovery
	shareAfter := float64(odAfter) / recoveryN
	if shareAfter < 0.80 || shareAfter > 0.98 {
		t.Fatalf("OpenDesign share after recovery = %.3f (%d/%d); want ~0.90", shareAfter, odAfter, recoveryN)
	}

	// Observability and key isolation across every status endpoint and log.
	secrets := []string{odKey, ocKey, hubAKey, hubBKey, nodeCKey}
	for _, d := range []*e2eDaemon{hubA, hubB, laptop, nodeC} {
		raw, v, err := getStatus(d.base)
		if err != nil {
			t.Fatalf("%s status: %v", d.name, err)
		}
		for _, key := range []string{"id", "role", "draining", "key", "ok", "fresh", "headroom", "binding", "ageSeconds", "serveLocal", "egress", "windows", "spend"} {
			if _, ok := v[key]; !ok {
				t.Fatalf("%s status missing legacy key %q", d.name, key)
			}
		}
		if raw == "" || v["providers"] == nil {
			t.Fatalf("%s status missing providers[]", d.name)
		}
		for _, secret := range secrets {
			if strings.Contains(raw, secret) {
				t.Fatalf("%s status leaked secret %q", d.name, secret)
			}
			if strings.Contains(d.logs.String(), secret) {
				t.Fatalf("%s logs leaked secret %q", d.name, secret)
			}
		}
		if d.name == "hub-a" || d.name == "hub-b" {
			if v["openDesign"] == nil || v["placement"] == nil {
				t.Fatalf("%s status missing openDesign/placement: %v", d.name, v)
			}
			pl, _ := v["placement"].(map[string]any)
			if pl["rule"] != "time-share" || pl["providerAccount"] == "" {
				t.Fatalf("%s placement status = %v", d.name, pl)
			}
			logText := d.logs.String()
			for _, want := range []string{"rule=time-share", "open-design blocked"} {
				if !strings.Contains(logText, want) {
					t.Fatalf("%s logs missing %q", d.name, want)
				}
			}
		}
	}
	allLogs := hubA.logs.String() + hubB.logs.String() + laptop.logs.String() + nodeC.logs.String()
	for _, want := range []string{
		"rule=time-share", "provider=open-design", "hint=open-design", "hint=opencode-go",
		"open-design blocked", "open-design probe result=failed", "open-design probe result=success",
	} {
		if !strings.Contains(allLogs, want) {
			t.Fatalf("daemon logs missing %q", want)
		}
	}
	// Probe/chat requests never crossed provider keys or headers.
	for _, req := range odFake.chats() {
		for _, secret := range []string{ocKey, hubAKey, hubBKey, nodeCKey} {
			if strings.Contains(string(req.body), secret) || strings.Contains(fmt.Sprint(req.header), secret) {
				t.Fatalf("OpenDesign chat request contained another provider key %q", secret)
			}
		}
	}
	for _, req := range append(odFake.probes(), odFake.chats()...) {
		for _, secret := range []string{ocKey, hubAKey, hubBKey, nodeCKey} {
			if strings.Contains(string(req.body), secret) || strings.Contains(fmt.Sprint(req.header), secret) {
				t.Fatalf("OpenDesign request contained another provider key %q", secret)
			}
		}
	}
	for _, req := range ocFake.chats() {
		if strings.Contains(string(req.body), odKey) || strings.Contains(fmt.Sprint(req.header), odKey) {
			t.Fatal("opencode-go request contained the OpenDesign key")
		}
	}
	if odFake.badAuth.Load() || ocFake.badAuth.Load() || hubAFake.badAuth.Load() || hubBFake.badAuth.Load() || nodeCFake.badAuth.Load() {
		t.Fatal("an upstream saw the wrong credential")
	}
}
