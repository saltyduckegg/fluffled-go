package config

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/lizz/Trinitydeepseek1017/internal/session"
)

// Config is the on-disk configuration of a node.
type Config struct {
	// Listen is the address the local OpenCode client connects to.
	Listen string `json:"listen"`
	// Upstream is the scheme and host of the Go service.
	Upstream string `json:"upstream"`
	// PathPrefix is prepended to the client's path, e.g. "/inference/go/openai".
	PathPrefix string `json:"path_prefix"`
	// KeyFile holds the node's own Go credential, one line, nothing else.
	KeyFile string `json:"key_file"`
	// KeyID names the credential in logs, affinity records and session derivation.
	KeyID string `json:"key_id"`
	// SessionSalt is the hex key used to derive session ids for relayed traffic.
	// It must stay the same across restarts, or relayed sessions lose their cache.
	SessionSalt string `json:"session_salt"`
}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	c.applyDefaults()
	if err := c.validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.Listen == "" {
		c.Listen = "127.0.0.1:8787"
	}
	if c.Upstream == "" {
		c.Upstream = "https://opencode.ai"
	}
	if c.PathPrefix == "" {
		c.PathPrefix = "/inference/go/openai"
	}
	if c.KeyID == "" {
		c.KeyID = "local"
	}
}

func (c *Config) validate() error {
	if c.KeyFile == "" {
		return fmt.Errorf("key_file is required")
	}
	if _, err := os.Stat(c.KeyFile); err != nil {
		return fmt.Errorf("key_file: %w", err)
	}
	if c.SessionSalt == "" {
		return fmt.Errorf("session_salt is required: 32 random bytes as hex")
	}
	if _, err := session.ParseSalt(c.SessionSalt); err != nil {
		return err
	}
	return nil
}

// Key reads the node's credential, trimming the trailing newline.
func (c *Config) Key() (string, error) {
	b, err := os.ReadFile(c.KeyFile)
	if err != nil {
		return "", err
	}
	s := string(b)
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r' || s[len(s)-1] == ' ') {
		s = s[:len(s)-1]
	}
	if s == "" {
		return "", fmt.Errorf("key_file is empty")
	}
	return s, nil
}
