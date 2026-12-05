package config

import (
	"encoding/json"
	"fmt"
	"net/url"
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
	// CacheSize is how many conversation summaries are kept before the oldest goes.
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
	// UsageURL is the quota endpoint: a path under BaseURL, or a full URL. Empty
	// disables quota polling, which is useful for an upstream that does not
	// expose a usage endpoint.
	UsageURL string `json:"usage_url,omitempty"`
	// UsageKey names the object inside the response's "usage" that carries the
	// allowance and token details. Empty disables per-request usage parsing.
	UsageKey string `json:"usage_key,omitempty"`
	// AuthHeader and AuthScheme replace the client's credential. An omitted
	// AuthScheme defaults to "Bearer"; set it to the empty string for a raw key.
	AuthHeader string `json:"auth_header,omitempty"`
	AuthScheme string `json:"auth_scheme,omitempty"`
	// ExtraHeaders are set on every upstream request, including the usage
	// request, after the client's headers.
	ExtraHeaders map[string]string `json:"extra_headers,omitempty"`

	// authSchemeSet records that the JSON contained auth_scheme, so an explicit
	// empty value survives defaulting while an omitted one still becomes Bearer.
	authSchemeSet bool
}

// UnmarshalJSON distinguishes an omitted auth_scheme from an explicit empty one.
func (p *Provider) UnmarshalJSON(data []byte) error {
	type provider Provider
	*p = Provider{}
	var raw struct {
		*provider
		AuthScheme *string `json:"auth_scheme"`
	}
	raw.provider = (*provider)(p)
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw.AuthScheme != nil {
		p.AuthScheme = *raw.AuthScheme
		p.authSchemeSet = true
	}
	return nil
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

func (p *Provider) applyDefaults() {
	if p.Name == "" {
		p.Name = "upstream"
	}
	// A trailing slash on the base URL is harmless; a path is rejected by
	// validate, so the edge and usage clients can join paths by concatenation.
	p.BaseURL = strings.TrimRight(p.BaseURL, "/")
	p.PathPrefix = strings.TrimRight(p.PathPrefix, "/")
	if p.AuthHeader == "" {
		p.AuthHeader = "Authorization"
	}
	if p.AuthScheme == "" && !p.authSchemeSet {
		p.AuthScheme = "Bearer"
	}
}

func (p *Provider) validate() error {
	if p.BaseURL == "" {
		return fmt.Errorf("provider.base_url is required")
	}
	u, err := url.Parse(p.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || u.Opaque != "" || (u.Path != "" && u.Path != "/") ||
		u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("provider.base_url must be an absolute http(s) URL with no path, query or fragment, got %q", p.BaseURL)
	}
	if p.SessionHeader == "" {
		return fmt.Errorf("provider.session_header is required")
	}
	if !validHeaderName(p.SessionHeader) || reservedHeader(p.SessionHeader) {
		return fmt.Errorf("provider.session_header must be a usable HTTP header name, got %q", p.SessionHeader)
	}
	if p.AuthHeader != "" {
		if !validHeaderName(p.AuthHeader) || reservedHeader(p.AuthHeader) {
			return fmt.Errorf("provider.auth_header must be a usable HTTP header name, got %q", p.AuthHeader)
		}
		if strings.EqualFold(p.SessionHeader, p.AuthHeader) {
			return fmt.Errorf("provider.auth_header must differ from provider.session_header")
		}
	}
	if p.UsageURL != "" {
		uu, err := url.Parse(p.UsageURL)
		if err != nil || uu.Fragment != "" {
			return fmt.Errorf("provider.usage_url must be an absolute http(s) URL or a path beginning with /, got %q", p.UsageURL)
		}
		if uu.IsAbs() {
			if uu.Host == "" || (uu.Scheme != "http" && uu.Scheme != "https") {
				return fmt.Errorf("provider.usage_url must be an absolute http(s) URL or a path beginning with /, got %q", p.UsageURL)
			}
		} else if uu.Host != "" || !strings.HasPrefix(p.UsageURL, "/") {
			return fmt.Errorf("provider.usage_url must be an absolute http(s) URL or a path beginning with /, got %q", p.UsageURL)
		}
	}
	if p.PathPrefix != "" {
		pu, err := url.Parse(p.PathPrefix)
		if err != nil || !strings.HasPrefix(p.PathPrefix, "/") || strings.HasPrefix(p.PathPrefix, "//") ||
			pu.Scheme != "" || pu.Host != "" || pu.RawQuery != "" || pu.Fragment != "" {
			return fmt.Errorf("provider.path_prefix must be a URL path beginning with /, got %q", p.PathPrefix)
		}
	}
	seen := make(map[string]string, len(p.ExtraHeaders))
	for k, v := range p.ExtraHeaders {
		if !validHeaderName(k) || !validHeaderValue(v) || reservedHeader(k) {
			return fmt.Errorf("provider.extra_headers has an unusable HTTP header %q", k)
		}
		if strings.EqualFold(k, p.SessionHeader) || (p.AuthHeader != "" && strings.EqualFold(k, p.AuthHeader)) {
			return fmt.Errorf("provider.extra_headers must not replace configured auth or session headers, got %q", k)
		}
		canonical := strings.ToLower(k)
		if prev, ok := seen[canonical]; ok {
			return fmt.Errorf("provider.extra_headers repeats header %q as %q and %q", canonical, prev, k)
		}
		seen[canonical] = k
	}
	return nil
}

// validHeaderName reports whether name is an HTTP token.
func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		default:
			return false
		}
	}
	return true
}

// validHeaderValue reports whether value can be sent as an HTTP header value.
func validHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		c := value[i]
		if c == '\t' {
			continue
		}
		if c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
}

// reservedHeader names headers the edge must control itself, or internal
// markers that must not be injected by configuration.
func reservedHeader(name string) bool {
	switch strings.ToLower(name) {
	case "connection", "keep-alive", "proxy-connection", "proxy-authenticate",
		"proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade",
		"host", "content-length":
		return true
	}
	lower := strings.ToLower(name)
	return strings.HasPrefix(lower, "x-fluffle-") || strings.HasPrefix(lower, "x-trinity-")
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
	if u, err := url.Parse(p.UsageURL); err == nil && u.IsAbs() {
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
