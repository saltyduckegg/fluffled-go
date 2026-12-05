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
