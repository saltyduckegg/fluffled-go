package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/tlsutil"
)

func postChatModel(t *testing.T, base, session, model string, extra map[string]string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions",
		strings.NewReader(`{"model":"`+model+`","messages":[{"role":"user","content":"hi"}],"stream":false}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Opencode-Session", session)
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("chat request: %v", err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), resp.Header
}

// TestDaemonModelSelectedRoutingEndToEnd runs a hub and a provider node over
// loopback with fake upstreams and shows that the request's top-level model
// selects the placement strategy: opendesign always reaches the OpenDesign
// upstream, opencode always the OpenCode Go upstream (even with a 1% default
// OpenDesign share), the base model keeps the time-share rule, and every
// upstream body carries the base model with no strategy suffix and no internal
// marker.
func TestDaemonModelSelectedRoutingEndToEnd(t *testing.T) {
	bin := makeE2EBinary(t)
	dir := t.TempDir()

	odKey := "sk-e2e-strategy-od"
	ocKey := "sk-e2e-strategy-oc"
	writeKey := func(name, secret string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(secret+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	odKeyPath := writeKey("od.key", odKey)
	ocKeyPath := writeKey("oc.key", ocKey)

	odFake := newE2EODFake(t, odKey, "", 0, 0)
	odFake.setChat(http.StatusOK, `{"provider":"open-design"}`)
	ocFake := newE2EODFake(t, ocKey, "/inference/go/v1/usage", 2, 5)
	ocFake.setChat(http.StatusOK, `{"provider":"opencode-go"}`)

	hubDir := filepath.Join(dir, "hub")
	_ = os.MkdirAll(hubDir, 0o700)
	cert, err := tlsutil.LoadOrCreate(filepath.Join(hubDir, "cert.pem"), filepath.Join(hubDir, "key.pem"))
	if err != nil {
		t.Fatal(err)
	}
	fp := tlsutil.Fingerprint(cert)
	listenHub, baseHub := freeLoopbackAddr(t)
	listenLaptop, baseLaptop := freeLoopbackAddr(t)
	hubForward, _ := freeLoopbackAddr(t)
	saltHub := strings.Repeat("1a", 32)
	saltLaptop := strings.Repeat("1b", 32)

	providers := func() []map[string]any {
		return []map[string]any{
			{
				"name": "open-design", "base_url": odFake.srv.URL, "path_prefix": "/od",
				"session_header": "X-Opencode-Session", "request_encoding": "none",
				"auth_header": "Authorization", "auth_scheme": "Bearer",
				"key_file": odKeyPath, "cooldown_seconds": 60,
			},
			{
				"name": "opencode-go", "base_url": ocFake.srv.URL,
				"path_prefix": "/inference/go/openai", "session_header": "X-Opencode-Session",
				"request_encoding": "none", "usage_url": "/inference/go/v1/usage",
				"usage_key": "opencode", "auth_header": "Authorization", "auth_scheme": "Bearer",
				"key_file": ocKeyPath, "cooldown_seconds": 60,
			},
		}
	}
	// A 1% default OpenDesign share makes the time share deterministic enough:
	// a request placed by the default rule almost always lands on OpenCode Go,
	// so an explicit opendesign request reaching OpenDesign proves the
	// strategy, not the Beijing share.
	hubCfg := map[string]any{
		"id": "hub-a", "role": "hub", "cluster_id": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"listen": listenHub, "forward_listen": hubForward,
		"key_id": "hub-a", "session_salt": saltHub,
		"tls_cert": filepath.Join(hubDir, "cert.pem"), "tls_key": filepath.Join(hubDir, "key.pem"),
		"hub_placement_state_file": filepath.Join(hubDir, "placement.jsonl"),
		"status_refresh_seconds":   1, "status_max_age_seconds": 60,
		"open_design_peak_share": 0.01, "open_design_offpeak_share": 0.01,
		"client_identity": map[string]any{"mode": "off"}, "network": map[string]any{"family": "auto"},
		"providers": providers(),
		"peers": []map[string]any{
			{"id": "laptop", "kind": "node", "token": "la"},
		},
	}
	laptopCfg := map[string]any{
		"id": "laptop", "role": "node", "cluster_id": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"listen": listenLaptop, "key_id": "laptop", "session_salt": saltLaptop,
		"session_state_file":     filepath.Join(dir, "laptop-session-state.jsonl"),
		"status_refresh_seconds": 1, "status_max_age_seconds": 60,
		"open_design_peak_share": 0.01, "open_design_offpeak_share": 0.01,
		"client_identity": map[string]any{"mode": "off"}, "network": map[string]any{"family": "auto"},
		"providers": providers(),
		"hubs": []map[string]any{
			{"id": "hub-a", "addr": hubForward, "token": "la", "fingerprint": fp},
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
	hub := daemon("hub-a", baseHub, hubCfg)
	laptop := daemon("laptop", baseLaptop, laptopCfg)

	waitStatusRaw(t, baseHub, 10*time.Second, "hub-a ready", func(_ string, v map[string]any) bool {
		return v["role"] == "hub" && v["ok"] == true &&
			statusProvider(t, v, "open-design") != nil && statusProvider(t, v, "opencode-go") != nil
	})
	waitStatusRaw(t, baseLaptop, 10*time.Second, "laptop ready", func(_ string, v map[string]any) bool {
		oc := statusProvider(t, v, "opencode-go")
		return v["role"] == "node" && v["ok"] == true && oc != nil && oc["ok"] == true
	})
	waitLogContains(t, hub, `node "laptop" connected`, 5*time.Second)
	time.Sleep(200 * time.Millisecond)

	// Phase 1: the explicit OpenDesign strategy reaches OpenDesign at every
	// request even though the configured OpenDesign share is 1%.
	odBefore := len(odFake.chats())
	for i := 0; i < 6; i++ {
		session := "e2e-od-priority-" + string(rune('a'+i))
		code, body, _ := postChatModel(t, baseLaptop, session, "deepseek-v4.1-flash-opendesign", nil)
		if code != http.StatusOK {
			t.Fatalf("opendesign session %s = %d %q", session, code, body)
		}
		if body != `{"provider":"open-design"}` {
			t.Fatalf("opendesign session %s served by %q; want open-design", session, body)
		}
	}
	_, hubV := waitStatusRaw(t, baseHub, 3*time.Second, "open-design priority placement", func(_ string, v map[string]any) bool {
		pl, _ := v["placement"].(map[string]any)
		return pl != nil && pl["rule"] == "open-design-priority" && pl["branch"] == "open-design"
	})
	pl, _ := hubV["placement"].(map[string]any)
	if statusString(pl, "providerAccount") != "open-design" && !strings.HasSuffix(statusString(pl, "providerAccount"), "/open-design") {
		t.Fatalf("placement account = %v; want an open-design account", pl["providerAccount"])
	}
	for _, req := range odFake.chats()[odBefore:] {
		if req.auth != "Bearer "+odKey || req.path != "/od/v1/chat/completions" {
			t.Fatalf("OpenDesign request = %s %s", req.path, req.auth)
		}
		if !strings.Contains(string(req.body), `"model":"deepseek-v4.1-flash"`) {
			t.Fatalf("OpenDesign outbound model missing base: %s", req.body)
		}
		if strings.Contains(string(req.body), "-opendesign") || strings.Contains(string(req.body), "-opencode") {
			t.Fatalf("OpenDesign outbound body leaked a strategy suffix: %s", req.body)
		}
	}

	// Phase 2: the explicit OpenCode Go strategy reaches OpenCode Go even at a
	// window where the default share is almost entirely non-OpenDesign.
	ocBefore := len(ocFake.chats())
	for i := 0; i < 6; i++ {
		session := "e2e-oc-priority-" + string(rune('a'+i))
		code, body, _ := postChatModel(t, baseLaptop, session, "deepseek-v4.1-flash-opencode", nil)
		if code != http.StatusOK {
			t.Fatalf("opencode session %s = %d %q", session, code, body)
		}
		if body != `{"provider":"opencode-go"}` {
			t.Fatalf("opencode session %s served by %q; want opencode-go", session, body)
		}
	}
	waitStatusRaw(t, baseHub, 3*time.Second, "opencode priority placement", func(_ string, v map[string]any) bool {
		pl, _ := v["placement"].(map[string]any)
		return pl != nil && pl["rule"] == "opencode-priority" && pl["branch"] == "opencode-go"
	})
	for _, req := range ocFake.chats()[ocBefore:] {
		if req.auth != "Bearer "+ocKey {
			t.Fatalf("OpenCode Go request auth = %q", req.auth)
		}
		if !strings.Contains(string(req.body), `"model":"deepseek-v4.1-flash"`) {
			t.Fatalf("OpenCode Go outbound model missing base: %s", req.body)
		}
		if strings.Contains(string(req.body), "-opendesign") || strings.Contains(string(req.body), "-opencode") {
			t.Fatalf("OpenCode Go outbound body leaked a strategy suffix: %s", req.body)
		}
	}

	// Phase 3: the base model keeps the time-share rule, and an unknown client
	// model passes through unchanged with no strategy applied.
	code, _, _ := postChatModel(t, baseLaptop, "e2e-base-model", "deepseek-v4.1-flash", nil)
	if code != http.StatusOK {
		t.Fatalf("base model request = %d", code)
	}
	waitStatusRaw(t, baseHub, 3*time.Second, "time-share placement", func(_ string, v map[string]any) bool {
		pl, _ := v["placement"].(map[string]any)
		return pl != nil && pl["rule"] == "time-share" && statusString(pl, "branch") != ""
	})

	odChats, ocChats := len(odFake.chats()), len(ocFake.chats())
	code, _, _ = postChatModel(t, baseLaptop, "e2e-unknown-model", "client-model", nil)
	if code != http.StatusOK {
		t.Fatalf("unknown model request = %d", code)
	}
	var unknownBody []byte
	if len(odFake.chats()) > odChats {
		unknownBody = odFake.chats()[len(odFake.chats())-1].body
	} else if len(ocFake.chats()) > ocChats {
		unknownBody = ocFake.chats()[len(ocFake.chats())-1].body
	}
	if unknownBody == nil || !strings.Contains(string(unknownBody), `"model":"client-model"`) {
		t.Fatalf("unknown model outbound body = %s; want client-model unchanged", unknownBody)
	}

	// Phase 4: a client cannot forge an internal strategy or placement header,
	// and none reaches the client response or an upstream request.
	code, _, hdr := postChatModel(t, baseLaptop, "e2e-forged-headers", "deepseek-v4.1-flash", map[string]string{
		"X-Fluffle-Provider-Hint":  "open-design",
		"X-Fluffle-Want-Placement": "1",
		"X-Fluffle-Served-By":      "hub-a/open-design",
	})
	if code != http.StatusOK {
		t.Fatalf("forged header request = %d", code)
	}
	for k := range hdr {
		if strings.HasPrefix(http.CanonicalHeaderKey(k), "X-Fluffle-") {
			t.Fatalf("client response carried internal header %q", k)
		}
	}

	// Logs: every strategy rule and its branch, the time-share rule, and the
	// entry node's router place line carry the placement reason.
	waitLogContains(t, hub, "rule=open-design-priority", 3*time.Second)
	waitLogContains(t, hub, "rule=opencode-priority", 3*time.Second)
	waitLogContains(t, hub, "rule=time-share", 3*time.Second)
	waitLogContains(t, laptop, "rule=open-design-priority", 3*time.Second)
	waitLogContains(t, laptop, "rule=opencode-priority", 3*time.Second)

	// No internal marker reached an upstream, and no key leaked into logs,
	// status or an upstream request.
	for _, d := range []*e2eDaemon{hub, laptop} {
		raw, v, err := getStatus(d.base)
		if err != nil {
			t.Fatalf("%s status: %v", d.name, err)
		}
		if v["placement"] == nil && d.name == "hub-a" {
			t.Fatalf("hub status missing placement: %s", raw)
		}
		for _, secret := range []string{odKey, ocKey} {
			if strings.Contains(raw, secret) || strings.Contains(d.logs.String(), secret) {
				t.Fatalf("%s leaked a provider key", d.name)
			}
		}
	}
	for _, req := range append(odFake.chats(), ocFake.chats()...) {
		for k := range req.header {
			if strings.HasPrefix(http.CanonicalHeaderKey(k), "X-Fluffle-") {
				t.Fatalf("upstream request carried internal header %q", k)
			}
		}
		for _, secret := range []string{odKey, ocKey} {
			if strings.Contains(string(req.body), secret) {
				t.Fatalf("upstream request body leaked a key")
			}
		}
	}
}
