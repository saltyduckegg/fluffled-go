package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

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
	for _, path := range []string{"../../config.example.json", "../../config.hub.example.json"} {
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
			c.Compact.KeyFile = key
		}
		c.KeyFile = key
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
