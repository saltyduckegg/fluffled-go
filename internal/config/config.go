package config

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strings"

	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/secret"
	"github.com/saltyduckegg/fluffled-go/internal/session"
)

// Client identity defaults. The fallback is deliberately a fixed release
// version: when GitHub cannot be reached the daemon must never derive a version
// at runtime.
const (
	DefaultClientIdentityMode         = "auto"
	DefaultClientIdentityBuild        = "latest"
	DefaultClientIdentityLag          = 2
	DefaultClientIdentityFallback     = "2.4.3"
	DefaultClientIdentityRefreshHours = 24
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

// ClientIdentity controls the OpenCode identity this node presents upstream.
// The version and build fields describe the node's own client, never the
// identity that arrived with the request.
type ClientIdentity struct {
	// Mode is auto, fixed or off. Off is for diagnosis only: it forwards the
	// original identity unchanged.
	Mode string `json:"mode"`
	// Version is the fixed version, or deploy-agent metadata in auto mode.
	Version string `json:"version"`
	// Platform is local platform metadata. It is not part of the real client
	// User-Agent, which has the form opencode/<build>/<version>/<client>.
	Platform string `json:"platform"`
	// Build is the channel/build segment of the User-Agent.
	Build string `json:"build"`
	// MetadataPath names a JSON file written by the deployment agent.
	MetadataPath string `json:"metadata_path"`
	// Lag selects the stable GitHub release that is Lag versions behind latest.
	Lag int `json:"lag"`
	// FallbackVersion is used when no local metadata exists and GitHub fails.
	FallbackVersion string `json:"fallback_version"`
	// RefreshHours is how long a successful GitHub lookup is cached.
	RefreshHours int `json:"refresh_hours"`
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
	// ClientIdentity controls the identity this node presents to upstreams.
	ClientIdentity ClientIdentity `json:"client_identity"`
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
	c.ClientIdentity.applyDefaults()
}

func (ci *ClientIdentity) applyDefaults() {
	if ci.Mode == "" {
		ci.Mode = DefaultClientIdentityMode
	}
	if ci.Platform == "" {
		ci.Platform = runtime.GOOS + "/" + runtime.GOARCH
	}
	if ci.Build == "" {
		ci.Build = DefaultClientIdentityBuild
	}
	if ci.Lag == 0 {
		ci.Lag = DefaultClientIdentityLag
	}
	if ci.FallbackVersion == "" {
		ci.FallbackVersion = DefaultClientIdentityFallback
	}
	if ci.RefreshHours == 0 {
		ci.RefreshHours = DefaultClientIdentityRefreshHours
	}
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
	if err := c.ClientIdentity.validate(); err != nil {
		return fmt.Errorf("client_identity: %w", err)
	}
	return nil
}

func (ci ClientIdentity) validate() error {
	switch ci.Mode {
	case "auto", "fixed", "off":
	default:
		return fmt.Errorf("mode must be auto, fixed or off, got %q", ci.Mode)
	}
	if ci.Lag < 1 || ci.Lag > 3 {
		return fmt.Errorf("lag must be 1..3, got %d", ci.Lag)
	}
	if ci.RefreshHours < 0 {
		return fmt.Errorf("refresh_hours must not be negative")
	}
	if ci.Mode == "fixed" && strings.TrimSpace(ci.Version) == "" {
		return fmt.Errorf("version is required when mode is fixed")
	}
	if v := strings.TrimSpace(ci.Version); v != "" && !validVersion(v) {
		return fmt.Errorf("version contains invalid characters")
	}
	if !validBuild(ci.Build) {
		return fmt.Errorf("build contains invalid characters")
	}
	if !validVersion(ci.FallbackVersion) {
		return fmt.Errorf("fallback_version contains invalid characters")
	}
	if p := strings.TrimSpace(ci.Platform); p == "" || containsSpaceOrControl(p) {
		return fmt.Errorf("platform must not be empty or contain whitespace")
	}
	return nil
}

func validVersion(v string) bool {
	v = strings.TrimPrefix(strings.TrimSpace(v), "v")
	if v == "" {
		return false
	}
	for _, r := range v {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '.', r == '-', r == '+':
		default:
			return false
		}
	}
	return true
}

func validBuild(v string) bool {
	if v == "" {
		return false
	}
	for _, r := range v {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= 'A' && r <= 'Z':
		case r >= '0' && r <= '9':
		case r == '.', r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}

func containsSpaceOrControl(s string) bool {
	for _, r := range s {
		if r <= ' ' || r == 0x7f {
			return true
		}
	}
	return false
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
