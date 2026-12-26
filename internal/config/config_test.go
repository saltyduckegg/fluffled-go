package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/secret"
)

func TestMoveDefaults(t *testing.T) {
	c := &Config{}
	c.applyDefaults()

	if c.Target != 0.90 {
		t.Fatalf("target = %v, want 0.90", c.Target)
	}
	if c.StayBonus != 0.15 || c.HomeBonus != 0.05 {
		t.Fatalf("bonuses = %v/%v", c.StayBonus, c.HomeBonus)
	}
	if c.MoveSlope != 2.0 || c.MoveCap != 0.85 {
		t.Fatalf("slope/cap = %v/%v", c.MoveSlope, c.MoveCap)
	}

	p := c.Policy()
	if p.HomeBonus != 0.05 || p.StayBonus != 0.15 || p.Slope != 2 || p.MaxProb != 0.85 {
		t.Fatalf("policy = %+v", p)
	}
}

func TestMoveTuningIsKept(t *testing.T) {
	c := &Config{Target: 0.8, StayBonus: 0.2, HomeBonus: 0.1, MoveSlope: 3, MoveCap: 0.6}
	c.applyDefaults()

	if c.Target != 0.8 || c.StayBonus != 0.2 || c.HomeBonus != 0.1 || c.MoveSlope != 3 || c.MoveCap != 0.6 {
		t.Fatalf("tuning overwritten: %+v", c)
	}
}

func TestSessionStateFileDefault(t *testing.T) {
	c := &Config{}
	c.applyDefaults()
	if c.SessionStateFile != "session-state.jsonl" {
		t.Fatalf("session_state_file = %q; want session-state.jsonl", c.SessionStateFile)
	}

	custom := &Config{SessionStateFile: "state/custom.jsonl"}
	custom.applyDefaults()
	if custom.SessionStateFile != "state/custom.jsonl" {
		t.Fatalf("session_state_file = %q; want the configured path", custom.SessionStateFile)
	}
}

func testProvider() Provider {
	return Provider{
		BaseURL:       "https://upstream.example.com",
		SessionHeader: "X-Session-Id",
		UsageURL:      "/v1/usage",
		UsageKey:      "provider",
		AuthHeader:    "Authorization",
		AuthScheme:    "Bearer",
	}
}

func TestProviderDefaultsAndEndpoint(t *testing.T) {
	p := Provider{
		BaseURL:       "https://upstream.example.com/",
		PathPrefix:    "/v1/",
		SessionHeader: "X-Session-Id",
		UsageURL:      "/v1/usage",
		UsageKey:      "provider",
	}
	p.applyDefaults()

	if p.Name != "upstream" {
		t.Fatalf("name = %q", p.Name)
	}
	if p.AuthHeader != "Authorization" || p.AuthScheme != "Bearer" {
		t.Fatalf("auth = %q/%q", p.AuthHeader, p.AuthScheme)
	}
	if p.RequestEncoding != "auto" {
		t.Fatalf("request encoding = %q, want auto", p.RequestEncoding)
	}
	if p.BaseURL != "https://upstream.example.com" || p.PathPrefix != "/v1" {
		t.Fatalf("base/prefix = %q/%q", p.BaseURL, p.PathPrefix)
	}
	if got := p.UsageEndpoint(); got != "https://upstream.example.com/v1/usage" {
		t.Fatalf("endpoint = %q", got)
	}
	if got := p.AuthValue("k"); got != "Bearer k" {
		t.Fatalf("auth value = %q", got)
	}
	if err := p.validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
}

func TestProviderValidation(t *testing.T) {
	cases := []struct {
		name string
		p    Provider
	}{
		{"no base", func() Provider { p := testProvider(); p.BaseURL = ""; return p }()},
		{"bad base", func() Provider { p := testProvider(); p.BaseURL = "upstream.example.com"; return p }()},
		{"base with path", func() Provider { p := testProvider(); p.BaseURL = "https://x/api"; return p }()},
		{"base with query", func() Provider { p := testProvider(); p.BaseURL = "https://x?tenant=1"; return p }()},
		{"base with fragment", func() Provider { p := testProvider(); p.BaseURL = "https://x#frag"; return p }()},
		{"no session header", func() Provider { p := testProvider(); p.SessionHeader = ""; return p }()},
		{"bad session header", func() Provider { p := testProvider(); p.SessionHeader = "X Session"; return p }()},
		{"reserved session header", func() Provider { p := testProvider(); p.SessionHeader = "Host"; return p }()},
		{"bad auth header", func() Provider { p := testProvider(); p.AuthHeader = "X API Key"; return p }()},
		{"auth session collision", func() Provider { p := testProvider(); p.AuthHeader = "x-session-id"; return p }()},
		{"relative usage url", func() Provider { p := testProvider(); p.UsageURL = "v1/usage"; return p }()},
		{"bad usage scheme", func() Provider { p := testProvider(); p.UsageURL = "ftp://meter.example.com/usage"; return p }()},
		{"protocol-relative usage url", func() Provider { p := testProvider(); p.UsageURL = "//meter.example.com/usage"; return p }()},
		{"usage url fragment", func() Provider { p := testProvider(); p.UsageURL = "/v1/usage#frag"; return p }()},
		{"bad prefix", func() Provider { p := testProvider(); p.PathPrefix = "v1"; return p }()},
		{"prefix with query", func() Provider { p := testProvider(); p.PathPrefix = "/v1?x=1"; return p }()},
		{"bad extra name", func() Provider { p := testProvider(); p.ExtraHeaders = map[string]string{"X Bad": "1"}; return p }()},
		{"bad extra value", func() Provider { p := testProvider(); p.ExtraHeaders = map[string]string{"X-Test": "a\r\nb"}; return p }()},
		{"reserved extra", func() Provider {
			p := testProvider()
			p.ExtraHeaders = map[string]string{"Transfer-Encoding": "chunked"}
			return p
		}()},
		{"internal extra", func() Provider {
			p := testProvider()
			p.ExtraHeaders = map[string]string{"X-Fluffle-Moved": "1"}
			return p
		}()},
		{"extra auth collision", func() Provider {
			p := testProvider()
			p.ExtraHeaders = map[string]string{"authorization": "x"}
			return p
		}()},
		{"extra session collision", func() Provider {
			p := testProvider()
			p.ExtraHeaders = map[string]string{"x-session-id": "x"}
			return p
		}()},
		{"duplicate extra", func() Provider {
			p := testProvider()
			p.ExtraHeaders = map[string]string{"X-Test": "1", "x-test": "2"}
			return p
		}()},
	}
	for _, c := range cases {
		if err := c.p.validate(); err == nil {
			t.Fatalf("%s: expected an error", c.name)
		}
	}
}

// request_encoding defaults to auto; the explicit values are kept, and an
// unknown value still loads and behaves as auto at the edge.
func TestProviderRequestEncoding(t *testing.T) {
	for _, want := range []string{"auto", "gzip", "none", "unknown"} {
		p := testProvider()
		p.RequestEncoding = want
		p.applyDefaults()
		if p.RequestEncoding != want {
			t.Fatalf("request encoding = %q, want %q", p.RequestEncoding, want)
		}
		if err := p.validate(); err != nil {
			t.Fatalf("%q: validate: %v", want, err)
		}
	}
}

func TestProviderValidationAcceptsDefaults(t *testing.T) {
	p := testProvider()
	p.AuthScheme = "Bearer"
	if err := p.validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	p.ExtraHeaders = map[string]string{"X-Api-Version": "2026-01-01"}
	if err := p.validate(); err != nil {
		t.Fatalf("validate extras: %v", err)
	}

	p = testProvider()
	p.UsageURL = ""
	p.UsageKey = ""
	if err := p.validate(); err != nil {
		t.Fatalf("validate without usage: %v", err)
	}
	if got := p.UsageEndpoint(); got != "" {
		t.Fatalf("endpoint = %q, want empty", got)
	}
}

func TestUsageEndpointAbsolute(t *testing.T) {
	p := Provider{BaseURL: "https://x", UsageURL: "HTTPS://meter.example.com/v1/usage"}
	if got := p.UsageEndpoint(); got != "HTTPS://meter.example.com/v1/usage" {
		t.Fatalf("endpoint = %q", got)
	}
}

func TestLoadProviderRawAuthScheme(t *testing.T) {
	cases := []struct {
		name     string
		provider string
		want     string
		value    string
	}{
		{
			name:     "omitted uses bearer",
			provider: `{"base_url":"https://upstream.example.com","session_header":"X-Session-Id","usage_url":"/v1/usage","usage_key":"provider"}`,
			want:     "Bearer",
			value:    "Bearer key",
		},
		{
			name:     "explicit empty is raw",
			provider: `{"base_url":"https://upstream.example.com","session_header":"X-Session-Id","usage_url":"/v1/usage","usage_key":"provider","auth_header":"X-API-Key","auth_scheme":""}`,
			want:     "",
			value:    "key",
		},
		{
			name:     "explicit scheme is kept",
			provider: `{"base_url":"https://upstream.example.com","session_header":"X-Session-Id","usage_url":"/v1/usage","usage_key":"provider","auth_scheme":"Token"}`,
			want:     "Token",
			value:    "Token key",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			keyFile := filepath.Join(dir, "key.txt")
			if err := os.WriteFile(keyFile, []byte("key\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			cfgPath := filepath.Join(dir, "config.json")
			body := fmt.Sprintf(`{
				"id": "n",
				"role": "node",
				"listen": "127.0.0.1:0",
				"provider": %s,
				"key_file": %q,
				"key_id": "n",
				"session_salt": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
			}`, tc.provider, keyFile)
			if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			c, err := Load(cfgPath)
			if err != nil {
				t.Fatal(err)
			}
			if c.Provider.AuthScheme != tc.want {
				t.Fatalf("auth scheme = %q, want %q", c.Provider.AuthScheme, tc.want)
			}
			if got := c.Provider.AuthValue("key"); got != tc.value {
				t.Fatalf("auth value = %q, want %q", got, tc.value)
			}
		})
	}
}

func TestClientIdentityDefaults(t *testing.T) {
	c := &Config{}
	c.applyDefaults()

	ci := c.ClientIdentity
	if ci.Mode != "auto" {
		t.Fatalf("mode = %q", ci.Mode)
	}
	if ci.Build != "latest" {
		t.Fatalf("build = %q", ci.Build)
	}
	if ci.Platform == "" {
		t.Fatal("platform was not defaulted")
	}
	if ci.Lag != 2 || ci.RefreshHours != 24 {
		t.Fatalf("lag/refresh = %d/%d", ci.Lag, ci.RefreshHours)
	}
	if ci.FallbackVersion != "2.4.3" {
		t.Fatalf("fallback = %q", ci.FallbackVersion)
	}
	if ci.Version != "" || ci.MetadataPath != "" {
		t.Fatalf("unexpected defaults: %+v", ci)
	}
}

func TestClientIdentityValidation(t *testing.T) {
	base := ClientIdentity{
		Mode:            "auto",
		Platform:        "windows/amd64",
		Build:           "latest",
		Lag:             2,
		FallbackVersion: "2.4.3",
		RefreshHours:    24,
	}
	if err := base.validate(); err != nil {
		t.Fatalf("valid config: %v", err)
	}

	cases := []struct {
		name string
		edit func(*ClientIdentity)
	}{
		{"mode", func(c *ClientIdentity) { c.Mode = "other" }},
		{"lag low", func(c *ClientIdentity) { c.Lag = 0 }},
		{"lag high", func(c *ClientIdentity) { c.Lag = 4 }},
		{"refresh", func(c *ClientIdentity) { c.RefreshHours = -1 }},
		{"fixed version", func(c *ClientIdentity) { c.Mode = "fixed" }},
		{"version characters", func(c *ClientIdentity) { c.Version = "1.2.3/evil" }},
		{"build characters", func(c *ClientIdentity) { c.Build = "latest evil" }},
		{"fallback characters", func(c *ClientIdentity) { c.FallbackVersion = "2.4.3/evil" }},
		{"empty platform", func(c *ClientIdentity) { c.Platform = "" }},
	}
	for _, tc := range cases {
		c := base
		tc.edit(&c)
		if err := c.validate(); err == nil {
			t.Fatalf("%s: accepted invalid config %+v", tc.name, c)
		}
	}

	for _, lag := range []int{1, 2, 3} {
		c := base
		c.Lag = lag
		if err := c.validate(); err != nil {
			t.Fatalf("lag %d: %v", lag, err)
		}
	}
	for _, mode := range []string{"auto", "fixed", "off"} {
		c := base
		c.Mode = mode
		if mode == "fixed" {
			c.Version = "2.4.5"
		}
		if err := c.validate(); err != nil {
			t.Fatalf("mode %s: %v", mode, err)
		}
	}
}

func TestReadSecretPlainAndSealed(t *testing.T) {
	dir := t.TempDir()
	plain := filepath.Join(dir, "key.txt")
	if err := os.WriteFile(plain, []byte("oc_sk_plain\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := ReadSecret(plain); err != nil || got != "oc_sk_plain" {
		t.Fatalf("plain = %q, %v", got, err)
	}

	blob, err := secret.Encrypt("oc_sk_sealed", "p")
	if err != nil {
		t.Fatal(err)
	}
	sealed := filepath.Join(dir, "key.enc")
	if err := os.WriteFile(sealed, blob, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(PassphraseEnv, "p")
	if got, err := ReadSecret(sealed); err != nil || got != "oc_sk_sealed" {
		t.Fatalf("sealed = %q, %v", got, err)
	}

	t.Setenv(PassphraseEnv, "")
	if _, err := ReadSecret(sealed); err == nil {
		t.Fatal("sealed key opened without a passphrase")
	}
}

func baseClusterConfig(t *testing.T) *Config {
	t.Helper()
	dir := t.TempDir()
	key := filepath.Join(dir, "key.txt")
	if err := os.WriteFile(key, []byte("k\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &Config{
		ID:            "hub-a",
		Role:          "hub",
		ClusterID:     "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		Listen:        "127.0.0.1:8787",
		Provider:      testProvider(),
		KeyFile:       key,
		KeyID:         "hub-a",
		SessionSalt:   "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		ForwardListen: "0.0.0.0:9443",
		TLSCert:       filepath.Join(dir, "cert.pem"),
		TLSKey:        filepath.Join(dir, "key.pem"),
	}
}

func TestClusterConfigValidation(t *testing.T) {
	base := func() *Config {
		c := baseClusterConfig(t)
		c.applyDefaults()
		return c
	}
	if err := base().validate(); err != nil {
		t.Fatalf("valid hub config: %v", err)
	}

	cases := []struct {
		name string
		edit func(*Config)
	}{
		{"bad cluster id", func(c *Config) { c.ClusterID = "xyz" }},
		{"public edge listen", func(c *Config) { c.Listen = "0.0.0.0:8787" }},
		{"hubs and hub", func(c *Config) {
			c.Hubs = []Hub{{ID: "a", Addr: "a:1", Token: "ta"}}
			c.Hub = &Hub{ID: "b", Addr: "b:1", Token: "tb"}
		}},
		{"duplicate hub id", func(c *Config) {
			c.Role = "node"
			c.Hubs = []Hub{{ID: "a", Addr: "a:1", Token: "ta"}, {ID: "a", Addr: "b:1", Token: "tb"}}
		}},
		{"duplicate hub token", func(c *Config) {
			c.Role = "node"
			c.Hubs = []Hub{{ID: "a", Addr: "a:1", Token: "t"}, {ID: "b", Addr: "b:1", Token: "t"}}
		}},
		{"hub peer on a node", func(c *Config) {
			c.Role = "node"
			c.Peers = []Peer{{ID: "hub-b", Kind: "hub", Token: "t", Addr: "b:1", Fingerprint: "f"}}
		}},
		{"hub peer dialer missing addr", func(c *Config) {
			c.Peers = []Peer{{ID: "hub-b", Kind: "hub", Token: "t", Fingerprint: "f"}}
		}},
		{"hub peer dialer missing fingerprint", func(c *Config) {
			c.Peers = []Peer{{ID: "hub-b", Kind: "hub", Token: "t", Addr: "b:1"}}
		}},
		{"duplicate peer id", func(c *Config) {
			c.Peers = []Peer{{ID: "laptop", Token: "a"}, {ID: "laptop", Token: "b"}}
		}},
		{"duplicate peer token", func(c *Config) {
			c.Peers = []Peer{{ID: "laptop", Token: "a"}, {ID: "node-c", Token: "a"}}
		}},
		{"peer is this node", func(c *Config) { c.Peers = []Peer{{ID: "hub-a", Token: "a"}} }},
		{"bad peer kind", func(c *Config) { c.Peers = []Peer{{ID: "laptop", Kind: "edge", Token: "a"}} }},
		{"hubs missing fingerprint", func(c *Config) {
			c.Role = "node"
			c.Hubs = []Hub{{ID: "hub-x", Addr: "a.example.com:9443", Token: "t"}}
		}},
		{"client cert without key", func(c *Config) {
			c.Peers = []Peer{{ID: "hub-b", Kind: "hub", Token: "t", Addr: "b:1", Fingerprint: "f", ClientCert: "cert.pem"}}
		}},
	}
	for _, tc := range cases {
		c := base()
		tc.edit(c)
		if err := c.validate(); err == nil {
			t.Fatalf("%s: expected a validation error", tc.name)
		}
	}
}

func TestAccepterHubPeerNeedsNoAddrOrFingerprint(t *testing.T) {
	c := baseClusterConfig(t)
	c.applyDefaults()
	// hub-b > hub-a, so hub-a dials; hub-b only accepts through this config.
	c.ID = "hub-z"
	c.Peers = []Peer{{ID: "hub-a", Kind: "hub", Token: "t"}}
	if err := c.validate(); err != nil {
		t.Fatalf("accepter peer rejected: %v", err)
	}
}

func TestLegacyHubFieldIsOneHub(t *testing.T) {
	c := baseClusterConfig(t)
	c.Role = "node"
	c.ForwardListen = ""
	c.Hub = &Hub{Addr: "hub.example.com:9443", Token: "t"}
	c.applyDefaults()
	if got := c.HubList(); len(got) != 1 || got[0].ID != "hub.example.com:9443" {
		t.Fatalf("HubList = %+v", got)
	}
	if err := c.validate(); err != nil {
		t.Fatalf("legacy hub config: %v", err)
	}
}

func TestExampleConfigsParse(t *testing.T) {
	for _, path := range []string{"../../config.example.json", "../../config.hub.example.json", "../../config.multi-provider.example.json"} {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var c Config
		if err := json.Unmarshal(b, &c); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		dir := t.TempDir()
		key := filepath.Join(dir, "key.txt")
		if err := os.WriteFile(key, []byte("k\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if c.Compact != nil {
			if c.Compact.KeyFile != "" {
				c.Compact.KeyFile = key
			}
			for i := range c.Compact.Providers {
				c.Compact.Providers[i].KeyFile = key
			}
		}
		for i := range c.Providers {
			c.Providers[i].KeyFile = key
		}
		if len(c.Providers) == 0 {
			c.KeyFile = key
		}
		c.applyDefaults()
		if err := c.validate(); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
	}
}

func TestClientCertificatePairIsAccepted(t *testing.T) {
	c := baseClusterConfig(t)
	c.applyDefaults()
	dir := t.TempDir()
	certPath := filepath.Join(dir, "client-cert.pem")
	keyPath := filepath.Join(dir, "client-key.pem")
	for _, p := range []string{certPath, keyPath} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c.Peers = []Peer{{
		ID: "hub-b", Kind: "hub", Token: "t", Addr: "b:1", Fingerprint: "f",
		ClientCert: certPath, ClientKey: keyPath,
	}}
	if err := c.validate(); err != nil {
		t.Fatalf("client certificate pair rejected: %v", err)
	}
}

func TestNetworkFamilyDefaultsAndValidation(t *testing.T) {
	c := baseClusterConfig(t)
	c.applyDefaults()
	if c.Network.Family != DefaultNetworkFamily {
		t.Fatalf("network.family = %q, want %q", c.Network.Family, DefaultNetworkFamily)
	}

	for _, family := range []string{"auto", "ipv4", "ipv6"} {
		c.Network.Family = family
		if err := c.validate(); err != nil {
			t.Fatalf("network.family %q rejected: %v", family, err)
		}
	}

	c.Network.Family = "ipx"
	if err := c.validate(); err == nil {
		t.Fatal("network.family ipx was accepted")
	}
}

// The status/egress knobs are additive flat keys with documented defaults, and
// a negative value is rejected rather than silently clamped.
func TestStatusEgressConfigDefaultsAndValidation(t *testing.T) {
	c := &Config{}
	c.applyDefaults()
	if c.StatusRefreshSeconds != 120 || c.StatusMaxAgeSeconds != 300 ||
		c.EgressFailureThreshold != 3 || c.EgressCooldownSeconds != 60 {
		t.Fatalf("defaults = %d/%d/%d/%d; want 120/300/3/60",
			c.StatusRefreshSeconds, c.StatusMaxAgeSeconds, c.EgressFailureThreshold, c.EgressCooldownSeconds)
	}

	c = &Config{
		StatusRefreshSeconds:   15,
		StatusMaxAgeSeconds:    45,
		EgressFailureThreshold: 7,
		EgressCooldownSeconds:  90,
	}
	c.applyDefaults()
	if c.StatusRefreshSeconds != 15 || c.StatusMaxAgeSeconds != 45 ||
		c.EgressFailureThreshold != 7 || c.EgressCooldownSeconds != 90 {
		t.Fatalf("explicit values overwritten: %+v", c)
	}

	for _, tc := range []struct {
		name string
		edit func(*Config)
	}{
		{"refresh", func(c *Config) { c.StatusRefreshSeconds = -1 }},
		{"max age", func(c *Config) { c.StatusMaxAgeSeconds = -1 }},
		{"threshold", func(c *Config) { c.EgressFailureThreshold = -1 }},
		{"cooldown", func(c *Config) { c.EgressCooldownSeconds = -1 }},
	} {
		c := baseClusterConfig(t)
		c.applyDefaults()
		tc.edit(c)
		if err := c.validate(); err == nil {
			t.Fatalf("%s: negative value was accepted", tc.name)
		}
	}
}

// An existing config without the new keys still loads with the defaults.
func TestOldConfigLoadsWithStatusDefaults(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "key.txt")
	if err := os.WriteFile(key, []byte("k\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(dir, "config.json")
	body := fmt.Sprintf(`{
		"id": "laptop",
		"role": "node",
		"listen": "127.0.0.1:0",
		"provider": {"base_url": "https://upstream.example.com", "session_header": "X-Session-Id"},
		"key_file": %q,
		"key_id": "laptop",
		"session_salt": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	}`, key)
	if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("old config did not load: %v", err)
	}
	if c.StatusRefreshSeconds != 120 || c.StatusMaxAgeSeconds != 300 ||
		c.EgressFailureThreshold != 3 || c.EgressCooldownSeconds != 60 {
		t.Fatalf("old config defaults = %d/%d/%d/%d",
			c.StatusRefreshSeconds, c.StatusMaxAgeSeconds, c.EgressFailureThreshold, c.EgressCooldownSeconds)
	}
}

func TestOpenDesignBlockConfigDefaultsAndOverrides(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "key.txt")
	if err := os.WriteFile(key, []byte("k\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	writeCfg := func(extra string) *Config {
		t.Helper()
		cfgPath := filepath.Join(dir, "config.json")
		body := fmt.Sprintf(`{
			"id": "laptop",
			"role": "node",
			"listen": "127.0.0.1:0",
			"provider": {"base_url": "https://upstream.example.com", "session_header": "X-Session-Id"},
			"key_file": %q,
			"key_id": "laptop",
			"session_salt": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"%s
		}`, key, extra)
		if err := os.WriteFile(cfgPath, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		c, err := Load(cfgPath)
		if err != nil {
			t.Fatalf("load: %v", err)
		}
		return c
	}
	old := writeCfg("")
	if old.OpenDesignBlockDuration() != 5*time.Hour || old.OpenDesignProbeTimeoutDuration() != 10*time.Second {
		t.Fatalf("old config OpenDesign durations = %s/%s; want 5h/10s", old.OpenDesignBlockDuration(), old.OpenDesignProbeTimeoutDuration())
	}
	short := writeCfg(`,
			"open_design_block_seconds": 1,
			"open_design_probe_timeout_seconds": 2`)
	if short.OpenDesignBlockDuration() != time.Second || short.OpenDesignProbeTimeoutDuration() != 2*time.Second {
		t.Fatalf("configured OpenDesign durations = %s/%s", short.OpenDesignBlockDuration(), short.OpenDesignProbeTimeoutDuration())
	}
	for _, field := range []string{"open_design_block_seconds", "open_design_probe_timeout_seconds"} {
		c := writeCfg("")
		if field == "open_design_block_seconds" {
			c.OpenDesignBlockSeconds = -1
		} else {
			c.OpenDesignProbeTimeoutSeconds = -1
		}
		if err := c.validate(); err == nil || !strings.Contains(err.Error(), field) {
			t.Fatalf("negative %s validation = %v", field, err)
		}
	}
}

func TestOpenDesignTimeShareConfigDefaultsAndOverrides(t *testing.T) {
	dir := t.TempDir()
	key := filepath.Join(dir, "key.txt")
	if err := os.WriteFile(key, []byte("k\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &Config{
		Role: "node", Listen: "127.0.0.1:0", KeyFile: key, SessionSalt: strings.Repeat("0a", 32),
		Provider: Provider{BaseURL: "https://upstream.example.com", SessionHeader: "X-Session-Id"},
	}
	if c.OpenDesignPeakShareValue() != DefaultOpenDesignPeakShare ||
		c.OpenDesignOffPeakShareValue() != DefaultOpenDesignOffPeakShare {
		t.Fatalf("default shares = %.2f/%.2f; want %.2f/%.2f",
			c.OpenDesignPeakShareValue(), c.OpenDesignOffPeakShareValue(),
			DefaultOpenDesignPeakShare, DefaultOpenDesignOffPeakShare)
	}
	c.OpenDesignPeakShare = 0.80
	c.OpenDesignOffPeakShare = 0.20
	if c.OpenDesignPeakShareValue() != 0.80 || c.OpenDesignOffPeakShareValue() != 0.20 {
		t.Fatalf("overridden shares = %.2f/%.2f; want 0.80/0.20",
			c.OpenDesignPeakShareValue(), c.OpenDesignOffPeakShareValue())
	}
	c.OpenDesignPeakShare = 1.2
	if c.OpenDesignPeakShareValue() != DefaultOpenDesignPeakShare {
		t.Fatalf("out-of-range peak share fell back to %.2f; want default", c.OpenDesignPeakShareValue())
	}
	if err := c.validate(); err == nil || !strings.Contains(err.Error(), "open_design_peak_share") {
		t.Fatalf("out-of-range peak share validation = %v", err)
	}
	c.OpenDesignPeakShare = 0
	c.OpenDesignOffPeakShare = -0.1
	if err := c.validate(); err == nil || !strings.Contains(err.Error(), "open_design_offpeak_share") {
		t.Fatalf("negative off-peak share validation = %v", err)
	}
}

func writeKeyFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// AC9: the old single-provider block still resolves, and go_fallback defaults
// on without changing the legacy values.
func TestCompactLegacyProvider(t *testing.T) {
	dir := t.TempDir()
	key := writeKeyFile(t, dir, "minimax.txt", "legacy-key\n")
	floor := 0.25
	c := &Compact{
		Base:       "https://summariser.example.com/v1",
		Model:      "legacy-model",
		KeyFile:    key,
		QuotaFloor: &floor,
		MaxInput:   1234,
		KeepRecent: 4,
		CacheSize:  8,
	}
	c.applyDefaults()

	providers := c.Resolve()
	if len(providers) != 1 {
		t.Fatalf("Resolve returned %d providers, want 1", len(providers))
	}
	p := providers[0]
	if p.Name != "default" || p.Base != c.Base || p.Model != c.Model || p.KeyFile != key {
		t.Fatalf("provider = %+v", p)
	}
	if p.Floor() != 0.25 || p.MaxInput != 1234 {
		t.Fatalf("provider tuning = floor %v, max %d", p.Floor(), p.MaxInput)
	}
	g := c.EffectiveGoFallback()
	if g.Enabled == nil || !*g.Enabled {
		t.Fatal("omitted go_fallback is not enabled")
	}
	if g.Model != "deepseek-v4.1-flash" || g.MaxInput != 500_000 {
		t.Fatalf("go fallback defaults = %+v", g)
	}

	// An explicit legacy model is honoured, not silently overridden.
	c.GoFallback = &GoFallback{Model: "hy4-flash"}
	c.applyDefaults()
	if g := c.EffectiveGoFallback(); g.Model != "hy4-flash" {
		t.Fatalf("explicit legacy go fallback model = %q; want hy4-flash", g.Model)
	}

	disabled := false
	c.GoFallback = &GoFallback{Enabled: &disabled}
	c.applyDefaults()
	if g := c.EffectiveGoFallback(); g.Enabled == nil || *g.Enabled {
		t.Fatal("explicit enabled:false was not preserved")
	}

	c.GoFallback = &GoFallback{Model: "other-model"}
	c.applyDefaults()
	if g := c.EffectiveGoFallback(); g.Model != "other-model" || g.MaxInput != 500_000 {
		t.Fatalf("model override = %+v", g)
	}

	zero := 0.0
	c.QuotaFloor = &zero
	if got := c.Resolve()[0].Floor(); got != 0 {
		t.Fatalf("quota_floor 0 resolved to %v, want 0 (skip probe)", got)
	}

	var absent Config
	absent.applyDefaults()
	if absent.Compact != nil {
		t.Fatal("an absent compact block became non-nil")
	}
}

// AC13: provider validation rejects every ambiguous or incomplete shape and
// names the offending field.
func TestCompactProviderValidation(t *testing.T) {
	dir := t.TempDir()
	key := writeKeyFile(t, dir, "key.txt", "k\n")
	missing := filepath.Join(dir, "missing.txt")
	floor := 0.2

	valid := func() *Compact {
		return &Compact{Providers: []CompactProvider{{
			Name: "minimax", Base: "https://api.example.com/v1", Model: "m",
			KeyFile: key, QuotaFloor: &floor, MaxInput: 500_000,
		}}}
	}
	if err := valid().validate(); err != nil {
		t.Fatalf("valid provider rejected: %v", err)
	}

	cases := []struct {
		name string
		edit func(*Compact)
		want string
	}{
		{"duplicate name", func(c *Compact) { c.Providers = append(c.Providers, c.Providers[0]) }, "more than once"},
		{"empty name", func(c *Compact) { c.Providers[0].Name = "" }, "name is required"},
		{"missing base", func(c *Compact) { c.Providers[0].Base = "" }, "base is required"},
		{"missing model", func(c *Compact) { c.Providers[0].Model = "" }, "model is required"},
		{"missing key_file", func(c *Compact) { c.Providers[0].KeyFile = "" }, "key_file is required"},
		{"nonexistent key", func(c *Compact) { c.Providers[0].KeyFile = missing }, "key_file"},
		{"negative floor", func(c *Compact) { f := -0.1; c.Providers[0].QuotaFloor = &f }, "quota_floor"},
		{"floor above one", func(c *Compact) { f := 1.1; c.Providers[0].QuotaFloor = &f }, "quota_floor"},
		{"negative max input", func(c *Compact) { c.Providers[0].MaxInput = -1 }, "max_input_tokens"},
		{"providers plus base", func(c *Compact) { c.Base = "https://x.example.com" }, "mutually exclusive"},
		{"providers plus model", func(c *Compact) { c.Model = "m" }, "mutually exclusive"},
		{"providers plus key_file", func(c *Compact) { c.KeyFile = key }, "mutually exclusive"},
		{"providers plus quota_floor", func(c *Compact) { f := 0.1; c.QuotaFloor = &f }, "mutually exclusive"},
		{"providers plus max_input", func(c *Compact) { c.MaxInput = 1 }, "mutually exclusive"},
		{"empty compact block", func(c *Compact) { *c = Compact{} }, "providers"},
		{"negative fallback limit", func(c *Compact) { c.GoFallback = &GoFallback{MaxInput: -1} }, "go_fallback.max_input_tokens"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := valid()
			tc.edit(c)
			err := c.validate()
			if err == nil {
				t.Fatalf("accepted an invalid config")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not name %q", err, tc.want)
			}
		})
	}

	defaulted := valid()
	defaulted.Providers[0].MaxInput = 0
	if err := defaulted.validate(); err != nil {
		t.Fatalf("max_input_tokens 0 should default: %v", err)
	}
	if got := defaulted.Resolve()[0].MaxInput; got != 500_000 {
		t.Fatalf("max_input_tokens 0 resolved to %d", got)
	}
}

// AC14: every provider key is read through ReadSecret, so sealed files work
// and the result stays in chain order.
func TestCompactProviderKeysSealed(t *testing.T) {
	dir := t.TempDir()
	plain := writeKeyFile(t, dir, "plain.txt", "plain-key\n")
	sealedBytes, err := secret.Encrypt("sealed-key", "pass")
	if err != nil {
		t.Fatal(err)
	}
	sealed := writeKeyFile(t, dir, "sealed.txt", string(sealedBytes))
	c := &Compact{Providers: []CompactProvider{
		{Name: "plain", Base: "https://a.example.com", Model: "m", KeyFile: plain},
		{Name: "sealed", Base: "https://b.example.com", Model: "m", KeyFile: sealed},
	}}

	t.Setenv(PassphraseEnv, "pass")
	keys, err := c.ProviderKeys()
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != "plain-key" || keys[1] != "sealed-key" {
		t.Fatalf("keys = %v", keys)
	}

	t.Setenv(PassphraseEnv, "")
	if _, err := c.ProviderKeys(); err == nil {
		t.Fatal("a sealed key without the passphrase was accepted")
	}
}

func writeMultiProviderConfig(t *testing.T, dir string, providers string, extra string) string {
	t.Helper()
	key1 := writeKeyFile(t, dir, "open-design.key", "sk-open-design-dummy\n")
	key2 := writeKeyFile(t, dir, "opencode-go.key", "sk-opencode-dummy\n")
	jsonKey1 := strings.ReplaceAll(key1, `\`, `\\`)
	jsonKey2 := strings.ReplaceAll(key2, `\`, `\\`)
	providers = strings.ReplaceAll(providers, "$KEY1", jsonKey1)
	providers = strings.ReplaceAll(providers, "$KEY2", jsonKey2)
	body := fmt.Sprintf(`{
		"id": "laptop",
		"role": "node",
		"listen": "127.0.0.1:0",
		%q: %s,
		"key_id": "laptop",
		"session_salt": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"%s
	}`, "providers", providers, extra)
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestMultiProviderConfigPreservesPriorityOrder(t *testing.T) {
	dir := t.TempDir()
	providers := `[
		{
			"name": "open-design",
			"base_url": "https://amr-link.open-design.ai/",
			"path_prefix": "",
			"session_header": "X-Opencode-Session",
			"request_encoding": "auto",
			"usage_url": "",
			"usage_key": "",
			"auth_header": "Authorization",
			"auth_scheme": "Bearer",
			"extra_headers": {"X-Tenant": "primary"},
			"key_file": "$KEY1",
			"model": "deepseek-v4.1-flash-eco",
			"cooldown_seconds": 75
		},
		{
			"name": "opencode-go",
			"base_url": "https://opencode.ai",
			"path_prefix": "/inference/go/openai",
			"session_header": "X-Opencode-Session",
			"request_encoding": "auto",
			"usage_url": "/inference/go/v1/usage",
			"usage_key": "opencode",
			"auth_header": "Authorization",
			"auth_scheme": "Bearer",
			"key_file": "$KEY2"
		}
	]`
	path := writeMultiProviderConfig(t, dir, providers, "")
	c, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	resolved := c.ResolvedProviders()
	if len(resolved) != 2 {
		t.Fatalf("providers = %d, want 2", len(resolved))
	}
	if resolved[0].Name != "open-design" || resolved[1].Name != "opencode-go" {
		t.Fatalf("priority order = %q, %q", resolved[0].Name, resolved[1].Name)
	}
	p0, p1 := resolved[0], resolved[1]
	if p0.BaseURL != "https://amr-link.open-design.ai" || p0.Model != "deepseek-v4.1-flash-eco" {
		t.Fatalf("primary = %+v", p0)
	}
	if p0.PathPrefix != "" || p0.UsageURL != "" || p0.UsageKey != "" {
		t.Fatalf("primary path/usage = %+v", p0)
	}
	if p0.CooldownSeconds != 75 || !strings.HasSuffix(p0.KeyFile, "open-design.key") {
		t.Fatalf("primary cooldown/key = %+v", p0)
	}
	if p0.AuthHeader != "Authorization" || p0.AuthScheme != "Bearer" || p0.ExtraHeaders["X-Tenant"] != "primary" {
		t.Fatalf("primary auth/headers = %+v", p0)
	}
	if p1.BaseURL != "https://opencode.ai" || p1.PathPrefix != "/inference/go/openai" ||
		p1.UsageURL != "/inference/go/v1/usage" || p1.UsageKey != "opencode" ||
		p1.CooldownSeconds != DefaultProviderCooldownSeconds || !strings.HasSuffix(p1.KeyFile, "opencode-go.key") ||
		p1.Model != "" {
		t.Fatalf("fallback = %+v", p1)
	}
	if p1.UsageEndpoint() != "https://opencode.ai/inference/go/v1/usage" {
		t.Fatalf("fallback usage endpoint = %q", p1.UsageEndpoint())
	}
	if c.PrimaryProvider().Name != "open-design" {
		t.Fatalf("primary helper = %q", c.PrimaryProvider().Name)
	}
	if got := c.Providers[0].AuthValue("k"); got != "Bearer k" {
		t.Fatalf("auth value = %q", got)
	}
}

func TestMultiProviderConfigAcceptedForHubRole(t *testing.T) {
	dir := t.TempDir()
	providers := `[
		{"name": "open-design", "base_url": "https://amr-link.open-design.ai", "path_prefix": "", "session_header": "X-Opencode-Session", "auth_header": "Authorization", "auth_scheme": "Bearer", "key_file": "$KEY1", "model": "deepseek-v4.1-flash-eco"},
		{"name": "opencode-go", "base_url": "https://opencode.ai", "path_prefix": "/inference/go/openai", "session_header": "X-Opencode-Session", "usage_url": "/inference/go/v1/usage", "usage_key": "opencode", "auth_header": "Authorization", "auth_scheme": "Bearer", "key_file": "$KEY2"}
	]`
	path := writeMultiProviderConfig(t, dir, providers, `,
		"forward_listen": "0.0.0.0:9443",
		"tls_cert": "hub-cert.pem",
		"tls_key": "hub-key.pem"`)
	// switch the base node role to hub
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Replace(string(raw), `"role": "node"`, `"role": "hub"`, 1)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatalf("hub multi-provider config: %v", err)
	}
	if c.Role != "hub" || len(c.ResolvedProviders()) != 2 {
		t.Fatalf("hub config = role %q providers %d", c.Role, len(c.ResolvedProviders()))
	}
}

func TestMiniMaxHubProviderChain(t *testing.T) {
	dir := t.TempDir()
	minimaxKey := writeKeyFile(t, dir, "minimax.txt", "minimax-key\n")
	odKey := writeKeyFile(t, dir, "open-design.key", "od-key\n")
	goKey := writeKeyFile(t, dir, "opencode-go.key", "go-key\n")

	template := `{
		"id": "hub-a", "role": "hub", "listen": "127.0.0.1:0",
		"forward_listen": "0.0.0.0:0",
		"session_salt": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
		"providers": [
			{"name": "minimax", "base_url": "%BASE%", "path_prefix": "%PREFIX%",
			 "session_header": "X-Opencode-Session", "request_encoding": "auto",
			 "auth_header": "Authorization", "auth_scheme": "Bearer",
			 "key_file": "%MINIMAX%", "model": "DeepSeek-Flash"},
			{"name": "open-design", "base_url": "https://amr-link.open-design.ai",
			 "session_header": "X-Opencode-Session", "request_encoding": "auto",
			 "auth_header": "Authorization", "auth_scheme": "Bearer",
			 "key_file": "%OD%", "model": "deepseek-v4.1-flash-eco"},
			{"name": "opencode-go", "base_url": "https://opencode.ai", "path_prefix": "/inference/go/openai",
			 "session_header": "X-Opencode-Session", "request_encoding": "auto",
			 "usage_url": "/inference/go/v1/usage", "usage_key": "opencode",
			 "auth_header": "Authorization", "auth_scheme": "Bearer",
			 "key_file": "%GO%"}
		]
	}`
	escape := func(s string) string { return strings.ReplaceAll(s, `\`, `\\`) }
	write := func(t *testing.T, base, prefix string) string {
		t.Helper()
		body := strings.NewReplacer(
			"%BASE%", base, "%PREFIX%", prefix, "%MINIMAX%", escape(minimaxKey),
			"%OD%", escape(odKey), "%GO%", escape(goKey),
		).Replace(template)
		path := filepath.Join(t.TempDir(), "hub.json")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	c, err := Load(write(t, "https://api.minimaxi.com", ""))
	if err != nil {
		t.Fatalf("MiniMax hub config: %v", err)
	}
	providers := c.ResolvedProviders()
	if len(providers) != 3 || providers[0].Name != "minimax" ||
		providers[1].Name != "open-design" || providers[2].Name != "opencode-go" {
		t.Fatalf("provider order = %+v; want minimax, open-design, opencode-go", providers)
	}
	mini := providers[0]
	if mini.BaseURL != "https://api.minimaxi.com" || mini.PathPrefix != "" ||
		mini.Model != "DeepSeek-Flash" || mini.AuthHeader != "Authorization" ||
		mini.AuthScheme != "Bearer" || mini.RequestEncoding != "auto" ||
		mini.CooldownSeconds <= 0 || mini.KeyFile != minimaxKey {
		t.Fatalf("minimax provider = %+v", mini)
	}
	// The client's OpenAI path already carries /v1; adding it as a prefix would
	// double the segment. The observable URL is the MiniMax chat endpoint.
	if target := mini.BaseURL + mini.PathPrefix + "/v1/chat/completions"; target != "https://api.minimaxi.com/v1/chat/completions" {
		t.Fatalf("minimax request URL = %q", target)
	}

	// A base URL with a path is rejected naming the provider entry.
	if _, err := Load(write(t, "https://api.minimaxi.com/v1", "")); err == nil || !strings.Contains(err.Error(), "providers[0].base_url") {
		t.Fatalf("path-prefixed base error = %v; want providers[0].base_url", err)
	}
	// A missing MiniMax key file fails naming its provider entry.
	missing := write(t, "https://api.minimaxi.com", "")
	raw, err := os.ReadFile(missing)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(missing, []byte(strings.ReplaceAll(string(raw), escape(minimaxKey), escape(filepath.Join(dir, "absent.txt")))), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(missing); err == nil || !strings.Contains(err.Error(), `providers[0].key_file ("minimax")`) {
		t.Fatalf("missing minimax key error = %v", err)
	}
}

func TestMultiProviderValidationFieldErrors(t *testing.T) {
	dir := t.TempDir()
	key1 := writeKeyFile(t, dir, "one.key", "k1\n")
	key2 := writeKeyFile(t, dir, "two.key", "k2\n")
	missing := filepath.Join(dir, "missing.key")

	valid := func() *Config {
		return &Config{
			ID: "n", Role: "node", Listen: "127.0.0.1:8787",
			SessionSalt: "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
			Providers: []Provider{
				{Name: "p1", BaseURL: "https://a.example.com", SessionHeader: "X-Session-Id", KeyFile: key1},
				{Name: "p2", BaseURL: "https://b.example.com", SessionHeader: "X-Session-Id", KeyFile: key2},
			},
		}
	}
	base := valid()
	base.applyDefaults()
	if err := base.validate(); err != nil {
		t.Fatalf("valid multi-provider config: %v", err)
	}

	cases := []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"missing name", func(c *Config) { c.Providers[0].Name = "" }, "providers[0].name is required"},
		{"duplicate name", func(c *Config) { c.Providers[1].Name = "p1" }, "providers[1].name \"p1\" is configured more than once"},
		{"missing base url", func(c *Config) { c.Providers[0].BaseURL = "" }, "providers[0].base_url is required"},
		{"invalid base url", func(c *Config) { c.Providers[1].BaseURL = "https://x/path" }, "providers[1].base_url"},
		{"missing session header", func(c *Config) { c.Providers[0].SessionHeader = "" }, "providers[0].session_header is required"},
		{"invalid session header", func(c *Config) { c.Providers[1].SessionHeader = "X Bad" }, "providers[1].session_header"},
		{"invalid auth header", func(c *Config) { c.Providers[0].AuthHeader = "X API" }, "providers[0].auth_header"},
		{"missing key file", func(c *Config) { c.Providers[0].KeyFile = "" }, "providers[0].key_file is required"},
		{"missing key file path", func(c *Config) { c.Providers[1].KeyFile = missing }, "providers[1].key_file"},
		{"invalid usage url", func(c *Config) { c.Providers[1].UsageURL = "v1/usage" }, "providers[1].usage_url"},
		{"invalid path prefix", func(c *Config) { c.Providers[0].PathPrefix = "v1" }, "providers[0].path_prefix"},
		{"invalid extra header", func(c *Config) { c.Providers[0].ExtraHeaders = map[string]string{"X-Fluffle-Moved": "1"} }, "providers[0].extra_headers"},
		{"negative cooldown", func(c *Config) { c.Providers[1].CooldownSeconds = -1 }, "providers[1].cooldown_seconds"},
		{"provider and providers", func(c *Config) { c.Provider = testProvider() }, "mutually exclusive"},
		{"root key_file with providers", func(c *Config) { c.KeyFile = key1 }, "mutually exclusive"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := valid()
			c.applyDefaults()
			tc.edit(c)
			err := c.validate()
			if err == nil {
				t.Fatalf("accepted invalid config")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not name %q", err, tc.want)
			}
		})
	}

	// Both JSON forms present, even with an empty provider object, are rejected.
	raw := `{
		"id": "n", "role": "node", "listen": "127.0.0.1:0",
		"provider": {},
		"providers": [{"name":"p1","base_url":"https://a.example.com","session_header":"X-Session-Id","key_file":"` + strings.ReplaceAll(key1, `\`, `\\`) + `"}],
		"session_salt": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	}`
	var both Config
	if err := json.Unmarshal([]byte(raw), &both); err != nil {
		t.Fatal(err)
	}
	both.applyDefaults()
	if err := both.validate(); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("provider + providers validation = %v; want mutually exclusive", err)
	}
}

func TestLegacyConfigStillValidatesAndResolvesOneProvider(t *testing.T) {
	dir := t.TempDir()
	key := writeKeyFile(t, dir, "key.txt", "legacy-k\n")
	body := fmt.Sprintf(`{
		"id": "laptop", "role": "node", "listen": "127.0.0.1:0",
		"provider": {"name": "upstream", "base_url": "https://upstream.example.com", "path_prefix": "/v1", "session_header": "X-Session-Id", "usage_url": "/v1/usage", "usage_key": "provider", "auth_header": "Authorization", "auth_scheme": "Bearer"},
		"key_file": %q,
		"key_id": "laptop",
		"session_salt": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	}`, key)
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		t.Fatalf("legacy Load: %v", err)
	}
	providers := c.ResolvedProviders()
	if len(providers) != 1 || providers[0].Name != "upstream" || providers[0].PathPrefix != "/v1" {
		t.Fatalf("resolved = %+v", providers)
	}
	if providers[0].KeyFile != key || c.PrimaryProvider().BaseURL != "https://upstream.example.com" {
		t.Fatalf("legacy primary = %+v", providers[0])
	}
	got, err := c.Key()
	if err != nil || got != "legacy-k" {
		t.Fatalf("Key = %q, %v", got, err)
	}
	// auth_scheme omitted defaults to Bearer; explicit empty stays raw even in providers[].
	providersRaw := `[{"name":"raw","base_url":"https://a.example.com","session_header":"X-Session-Id","auth_header":"X-API-Key","auth_scheme":"","key_file":"` + strings.ReplaceAll(key, `\`, `\\`) + `"}]`
	rawBody := fmt.Sprintf(`{"id":"n","role":"node","listen":"127.0.0.1:0","providers":%s,"session_salt":"00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"}`, providersRaw)
	rawPath := filepath.Join(dir, "raw.json")
	if err := os.WriteFile(rawPath, []byte(rawBody), 0o600); err != nil {
		t.Fatal(err)
	}
	rawCfg, err := Load(rawPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := rawCfg.ResolvedProviders()[0].AuthValue("k"); got != "k" {
		t.Fatalf("explicit empty auth_scheme = %q", got)
	}
}

func TestMultiProviderExampleMatchesVerifiedShape(t *testing.T) {
	b, err := os.ReadFile("../../config.multi-provider.example.json")
	if err != nil {
		t.Fatal(err)
	}
	var raw struct {
		Providers []struct {
			Name          string `json:"name"`
			BaseURL       string `json:"base_url"`
			PathPrefix    string `json:"path_prefix"`
			SessionHeader string `json:"session_header"`
			UsageURL      string `json:"usage_url"`
			UsageKey      string `json:"usage_key"`
			AuthScheme    string `json:"auth_scheme"`
			KeyFile       string `json:"key_file"`
			Model         string `json:"model"`
		} `json:"providers"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	if len(raw.Providers) != 2 {
		t.Fatalf("providers = %d, want 2", len(raw.Providers))
	}
	p0, p1 := raw.Providers[0], raw.Providers[1]
	if p0.Name != "open-design" || p0.BaseURL != "https://amr-link.open-design.ai" || p0.PathPrefix != "" ||
		p0.Model != "deepseek-v4.1-flash-eco" || p0.AuthScheme != "Bearer" || p0.KeyFile != "open-design.key" ||
		p0.UsageURL != "" || p0.UsageKey != "" || p0.SessionHeader != p1.SessionHeader {
		t.Fatalf("open-design example = %+v", p0)
	}
	if p1.Name != "opencode-go" || p1.BaseURL != "https://opencode.ai" ||
		p1.PathPrefix != "/inference/go/openai" || p1.UsageURL != "/inference/go/v1/usage" ||
		p1.UsageKey != "opencode" || p1.SessionHeader != "X-Opencode-Session" ||
		p1.AuthScheme != "Bearer" || p1.KeyFile != "opencode-go.key" {
		t.Fatalf("opencode-go example = %+v", p1)
	}
	if strings.Contains(string(b), "sk-") {
		t.Fatal("multi-provider example contains something key-shaped")
	}
}

// AC20: README and DEPLOY document the multi-provider schema and behaviors,
// and the examples carry the verified OpenDesign shape with placeholder keys.
func TestDocsDescribeMultiProviderBehavior(t *testing.T) {
	docs := map[string][]string{
		"../../README.md": {
			"providers", "priority", "weekly", "429", "Retry-After", "cooldown",
			"stick", "cold point", "compaction", "503", "OpenDesign",
			"deepseek-v4.1-flash-eco", "https://amr-link.open-design.ai",
			"https://opencode.ai", "/inference/go/openai", "CC Switch",
			"activeProvider", "fallbackReason", "config.multi-provider.example.json",
		},
		"../../DEPLOY.md": {
			"providers", "priority", "weekly", "429", "Retry-After", "cooldown_seconds",
			"sticks", "cold point", "compaction", "503", "OpenDesign",
			"deepseek-v4.1-flash-eco", "https://amr-link.open-design.ai",
			"https://opencode.ai", "/inference/go/openai", "CC Switch",
			"activeProvider", "fallbackReason", "config.multi-provider.example.json",
		},
	}
	for path, wants := range docs {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		text := string(b)
		for _, want := range wants {
			if !strings.Contains(text, want) {
				t.Errorf("%s does not mention %q", path, want)
			}
		}
		for _, bad := range []string{"sk-", "Bearer eyJ", "secret-key-value"} {
			if strings.Contains(text, bad) {
				t.Errorf("%s contains key-shaped text %q", path, bad)
			}
		}
	}
}
