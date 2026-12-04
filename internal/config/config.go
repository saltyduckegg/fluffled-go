package config

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/lizz/Trinitydeepseek1017/internal/session"
)

// Peer is another node the hub may relay to.
type Peer struct {
	ID    string `json:"id"`
	Addr  string `json:"addr,omitempty"`
	Token string `json:"token"`
}

// Hub is where a node dials to spill.
type Hub struct {
	Addr        string `json:"addr"`
	Token       string `json:"token"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

// Compact configures summarising a spilled conversation before another key
// sees it. Only the hub needs it, and only in safer mode.
type Compact struct {
	Base    string `json:"base"`
	Model   string `json:"model"`
	KeyFile string `json:"key_file"`
	// OnMove turns safe mode on: a session moving to another account reaches it
	// as a summary instead of its full prefix. Off by default, so a move sends
	// the conversation untouched.
	OnMove     bool    `json:"on_move"`
	QuotaFloor float64 `json:"quota_floor"`
	MaxInput   int     `json:"max_input_tokens"`
	KeepRecent int     `json:"keep_recent"`
}

// Config is the on-disk configuration of a node.
type Config struct {
	// ID names this node in logs and handshakes.
	ID string `json:"id"`
	// Role is "node" or "hub".
	Role string `json:"role"`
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
	SessionSalt string `json:"session_salt"`
	// SpillBelow spills when local headroom falls under this fraction.
	SpillBelow float64 `json:"spill_below"`
	// Hub is where this node spills to. Nil means never spill.
	Hub *Hub `json:"hub,omitempty"`
	// ForwardListen is the hub's address for incoming node tunnels.
	ForwardListen string `json:"forward_listen,omitempty"`
	// Peers are the nodes a hub may relay to, in priority order.
	Peers []Peer `json:"peers,omitempty"`
	// TLSCert and TLSKey are the hub's certificate. Created if missing.
	TLSCert string `json:"tls_cert,omitempty"`
	TLSKey  string `json:"tls_key,omitempty"`
	// Compact, when set, summarises spilled conversations before routing them.
	Compact *Compact `json:"compact,omitempty"`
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
	if c.Role == "" {
		c.Role = "node"
	}
	if c.ID == "" {
		c.ID = c.KeyID
	}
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
		c.KeyID = c.ID
	}
	if c.ID == "" {
		c.ID = c.KeyID
	}
	if c.SpillBelow <= 0 {
		c.SpillBelow = 0.15
	}
	if c.TLSCert == "" {
		c.TLSCert = "hub-cert.pem"
	}
	if c.TLSKey == "" {
		c.TLSKey = "hub-key.pem"
	}
}

func (c *Config) validate() error {
	if c.Role != "node" && c.Role != "hub" {
		return fmt.Errorf("role must be node or hub, got %q", c.Role)
	}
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
	if c.Role == "hub" && c.ForwardListen == "" {
		return fmt.Errorf("forward_listen is required for a hub")
	}
	if c.Hub != nil && c.Hub.Addr == "" {
		return fmt.Errorf("hub.addr is required when hub is set")
	}
	if c.Compact != nil && c.Compact.OnMove {
		if c.Compact.Base == "" || c.Compact.Model == "" || c.Compact.KeyFile == "" {
			return fmt.Errorf("compact needs base, model and key_file when on_move is set")
		}
		if _, err := os.Stat(c.Compact.KeyFile); err != nil {
			return fmt.Errorf("compact.key_file: %w", err)
		}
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
