package config

import (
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

func TestProviderDefaultsAndEndpoint(t *testing.T) {
	p := Provider{
		BaseURL:       "https://upstream.example.com/",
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
		{"no base", Provider{SessionHeader: "X-Session-Id", UsageURL: "/u", UsageKey: "k"}},
		{"bad base", Provider{BaseURL: "upstream.example.com", SessionHeader: "X-Session-Id", UsageURL: "/u", UsageKey: "k"}},
		{"no session header", Provider{BaseURL: "https://x", UsageURL: "/u", UsageKey: "k"}},
		{"no usage url", Provider{BaseURL: "https://x", SessionHeader: "X-Session-Id", UsageKey: "k"}},
		{"no usage key", Provider{BaseURL: "https://x", SessionHeader: "X-Session-Id", UsageURL: "/u"}},
		{"bad prefix", Provider{BaseURL: "https://x", PathPrefix: "v1", SessionHeader: "X-Session-Id", UsageURL: "/u", UsageKey: "k"}},
	}
	for _, c := range cases {
		if err := c.p.validate(); err == nil {
			t.Fatalf("%s: expected an error", c.name)
		}
	}
}

func TestUsageEndpointAbsolute(t *testing.T) {
	p := Provider{BaseURL: "https://x", UsageURL: "https://meter.example.com/v1/usage"}
	if got := p.UsageEndpoint(); got != "https://meter.example.com/v1/usage" {
		t.Fatalf("endpoint = %q", got)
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
