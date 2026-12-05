package config

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/secret"
	"github.com/saltyduckegg/fluffled-go/internal/session"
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

// Compact configures summarising a conversation that moves to another key.
// Only the hub needs it.
type Compact struct {
	Base       string  `json:"base"`
	Model      string  `json:"model"`
	KeyFile    string  `json:"key_file"`
	QuotaFloor float64 `json:"quota_floor"`
	MaxInput   int     `json:"max_input_tokens"`
	KeepRecent int     `json:"keep_recent"`
	// CacheSize is how many session summaries are kept before the oldest goes.
	CacheSize int `json:"cache_size"`
}

// Provider describes the upstream an OpenAI-compatible client talks to. Every
// upstream-specific value lives here, so the daemon itself names no vendor.
type Provider struct {
	// Name labels the upstream in logs. It carries no vendor meaning.
	Name string `json:"name,omitempty"`
	// BaseURL is the upstream's scheme and host, with no path.
	BaseURL string `json:"base_url"`
	// PathPrefix is prepended to the client's path. Empty means no prefix.
	PathPrefix string `json:"path_prefix,omitempty"`
	// SessionHeader is the request header that identifies a conversation.
	SessionHeader string `json:"session_header"`
	// UsageURL is the quota endpoint: a path under BaseURL, or a full URL.
	UsageURL string `json:"usage_url"`
	// UsageKey names the object inside the response's "usage" that carries the
	// allowance and token details.
	UsageKey string `json:"usage_key"`
	// AuthHeader and AuthScheme replace the client's credential. AuthScheme may
	// be empty for a raw key.
	AuthHeader string `json:"auth_header,omitempty"`
	AuthScheme string `json:"auth_scheme,omitempty"`
	// ExtraHeaders are set on every upstream request after the client's headers.
	ExtraHeaders map[string]string `json:"extra_headers,omitempty"`
}

// Config is the on-disk configuration of a node.
type Config struct {
	// ID names this node in logs and handshakes.
	ID string `json:"id"`
	// Role is "node" or "hub".
	Role string `json:"role"`
	// Listen is the address the local client connects to.
	Listen string `json:"listen"`
	// Provider is the upstream this node serves.
	Provider Provider `json:"provider"`
	// KeyFile holds the node's own upstream credential, one line, nothing else.
	KeyFile string `json:"key_file"`
	// KeyID names the credential in logs, affinity records and session derivation.
	KeyID string `json:"key_id"`
	// SessionSalt is the hex key used to derive session ids for relayed traffic.
	SessionSalt string `json:"session_salt"`
	// SpillBelow spills when local headroom falls under this fraction.
	SpillBelow float64 `json:"spill_below"`
	// Target is the monthly share each account should reach before it resets.
	Target float64 `json:"target"`
	// StayBonus is subtracted from a peer's advantage, keeping a session put.
	StayBonus float64 `json:"stay_bonus"`
	// HomeBonus is added when the peer is the session's home node.
	HomeBonus float64 `json:"home_bonus"`
	// MoveSlope scales how strongly a pace difference becomes a probability.
	MoveSlope float64 `json:"move_slope"`
	// MoveCap is the highest probability a single decision may reach.
	MoveCap float64 `json:"move_cap"`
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
	c.Provider.applyDefaults()
	if c.KeyID == "" {
		c.KeyID = c.ID
	}
	if c.ID == "" {
		c.ID = c.KeyID
	}
	if c.SpillBelow <= 0 {
		c.SpillBelow = 0.15
	}
	if c.Target <= 0 {
		c.Target = 0.90
	}
	if c.StayBonus <= 0 {
		c.StayBonus = 0.15
	}
	if c.HomeBonus <= 0 {
		c.HomeBonus = 0.05
	}
	if c.MoveSlope <= 0 {
		c.MoveSlope = 2.0
	}
	if c.MoveCap <= 0 {
		c.MoveCap = 0.85
	}
	if c.TLSCert == "" {
		c.TLSCert = "hub-cert.pem"
	}
	if c.TLSKey == "" {
		c.TLSKey = "hub-key.pem"
	}
}

func (p *Provider) applyDefaults() {
	if p.Name == "" {
		p.Name = "upstream"
	}
	if p.AuthHeader == "" {
		p.AuthHeader = "Authorization"
	}
	if p.AuthScheme == "" {
		p.AuthScheme = "Bearer"
	}
}

func (p *Provider) validate() error {
	if p.BaseURL == "" {
		return fmt.Errorf("provider.base_url is required")
	}
	u, err := url.Parse(p.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("provider.base_url must be an absolute http(s) URL, got %q", p.BaseURL)
	}
	if p.SessionHeader == "" {
		return fmt.Errorf("provider.session_header is required")
	}
	if p.UsageURL == "" {
		return fmt.Errorf("provider.usage_url is required")
	}
	if p.UsageKey == "" {
		return fmt.Errorf("provider.usage_key is required")
	}
	if p.PathPrefix != "" && !strings.HasPrefix(p.PathPrefix, "/") {
		return fmt.Errorf("provider.path_prefix must start with /, got %q", p.PathPrefix)
	}
	return nil
}

// AuthValue is the value sent in Provider.AuthHeader for key.
func (p Provider) AuthValue(key string) string {
	if p.AuthScheme == "" {
		return key
	}
	return p.AuthScheme + " " + key
}

// UsageEndpoint is UsageURL as a full URL: absolute URLs are kept, a path is
// resolved against BaseURL.
func (p Provider) UsageEndpoint() string {
	if p.UsageURL == "" {
		return ""
	}
	if strings.HasPrefix(p.UsageURL, "http://") || strings.HasPrefix(p.UsageURL, "https://") {
		return p.UsageURL
	}
	return strings.TrimRight(p.BaseURL, "/") + "/" + strings.TrimLeft(p.UsageURL, "/")
}

// Policy builds the move policy from the configuration.
func (c *Config) Policy() health.Policy {
	return health.Policy{
		HomeBonus: c.HomeBonus,
		StayBonus: c.StayBonus,
		Slope:     c.MoveSlope,
		MaxProb:   c.MoveCap,
	}
}

func (c *Config) validate() error {
	if c.Role != "node" && c.Role != "hub" {
		return fmt.Errorf("role must be node or hub, got %q", c.Role)
	}
	if err := c.Provider.validate(); err != nil {
		return fmt.Errorf("%w (see config.example.json: provider replaces the old upstream/path_prefix)", err)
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
	if c.Compact != nil {
		if c.Compact.Base == "" || c.Compact.Model == "" || c.Compact.KeyFile == "" {
			return fmt.Errorf("compact needs base, model and key_file")
		}
		if _, err := os.Stat(c.Compact.KeyFile); err != nil {
			return fmt.Errorf("compact.key_file: %w", err)
		}
	}
	return nil
}

// PassphraseEnv names the environment variable holding the key passphrase.
// The TRINITY_ name is retained so existing scheduled tasks and units keep
// working; it is an operational identifier, not the project name.
const PassphraseEnv = "TRINITY_KEY_PASSPHRASE"

// ReadSecret reads a credential file, decrypting it when it is sealed. A plain
// file is still accepted, so an existing deployment keeps working until the
// file is replaced.
func ReadSecret(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var s string
	if secret.Encrypted(b) {
		pass := os.Getenv(PassphraseEnv)
		if pass == "" {
			return "", fmt.Errorf("%s is encrypted: set %s", path, PassphraseEnv)
		}
		s, err = secret.Decrypt(b, pass)
		if err != nil {
			return "", fmt.Errorf("%s: %w", path, err)
		}
	} else {
		s = string(b)
	}
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r' || s[len(s)-1] == ' ') {
		s = s[:len(s)-1]
	}
	if s == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return s, nil
}

// Key reads the node's credential.
func (c *Config) Key() (string, error) {
	return ReadSecret(c.KeyFile)
}
