package config

import (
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
