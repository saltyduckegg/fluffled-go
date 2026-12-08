package config

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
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

// Network controls how outbound connections choose an address family.
type Network struct {
	// Family is auto (the default), ipv4 or ipv6. Auto follows the system
	// order and retries over IPv4 when an attempt has no IPv6 route.
	Family string `json:"family,omitempty"`
}

// DefaultNetworkFamily follows the system address order with an IPv4 retry.
const DefaultNetworkFamily = "auto"

// Peer is another node or hub this hub may relay to.
type Peer struct {
	ID string `json:"id"`
	// Kind is "node" (the default) or "hub". A hub peer is terminal: it only
	// serves requests with its own key.
	Kind        string `json:"kind,omitempty"`
	Addr        string `json:"addr,omitempty"`
	Token       string `json:"token"`
	Fingerprint string `json:"fingerprint,omitempty"`
	// ClientCert and ClientKey are presented when this hub dials the peer and
	// the peer's listener requires mTLS.
	ClientCert string `json:"client_cert,omitempty"`
	ClientKey  string `json:"client_key,omitempty"`
}

// KindNode and KindHub are the two kinds of peer a hub trusts.
const (
	KindNode = "node"
	KindHub  = "hub"
)

// EffectiveKind returns the peer kind, defaulting to node.
func (p Peer) EffectiveKind() string {
	if p.Kind == "" {
		return KindNode
	}
	return p.Kind
}

// Hub is where a node dials to spill. A node may configure several hubs.
type Hub struct {
	// ID names the hub in handshakes, owner headers and logs. When omitted it
	// is derived from Addr so a legacy single-hub config keeps working.
	ID          string `json:"id,omitempty"`
	Addr        string `json:"addr"`
	Token       string `json:"token"`
	Fingerprint string `json:"fingerprint,omitempty"`
	// ClientCert and ClientKey are presented when a listener requires mTLS.
	ClientCert string `json:"client_cert,omitempty"`
	ClientKey  string `json:"client_key,omitempty"`
}

// Defaults shared by every configured compaction provider.
const (
	DefaultCompactQuotaFloor = 0.20
	DefaultCompactMaxInput   = 500_000
	DefaultCompactKeepRecent = 8
	DefaultCompactCacheSize  = 256
	// DefaultGoFallbackModel is the model the hub's own Go account serves.
	DefaultGoFallbackModel = "hy4-flash"
)

// CompactProvider is one summariser in the ordered chain. The first provider
// whose quota allows it and whose summary succeeds ends the chain.
type CompactProvider struct {
	// Name labels the provider in logs and status. It must be non-empty and
	// unique within the chain.
	Name string `json:"name"`
	// Base is the upstream URL root, without a path.
	Base string `json:"base"`
	// Model is the summariser model name.
	Model string `json:"model"`
	// KeyFile holds this provider's credential, one line.
	KeyFile string `json:"key_file"`
	// QuotaFloor is the lowest five-hour percentage worth using. Omitted
	// defaults to 0.20; an explicit 0 skips the quota probe.
	QuotaFloor *float64 `json:"quota_floor,omitempty"`
	// MaxInput caps one summarisation call; longer text is split. Omitted or
	// 0 defaults to 500000.
	MaxInput int `json:"max_input_tokens,omitempty"`
}

// GoFallback configures the last resort: this hub's own Go key and model.
type GoFallback struct {
	// Enabled defaults to true when the field is omitted.
	Enabled *bool `json:"enabled,omitempty"`
	// Model defaults to hy4-flash.
	Model string `json:"model,omitempty"`
	// MaxInput caps one fallback call; omitted or 0 defaults to 500000.
	MaxInput int `json:"max_input_tokens,omitempty"`
}

// Compact configures summarising a conversation that moves to another key.
// Only the hub needs it. Providers is the ordered chain; the legacy
// base/model/key_file form still resolves to one provider named "default".
type Compact struct {
	Providers  []CompactProvider `json:"providers,omitempty"`
	GoFallback *GoFallback       `json:"go_fallback,omitempty"`

	// Legacy single-provider form; mutually exclusive with Providers.
	Base       string   `json:"base,omitempty"`
	Model      string   `json:"model,omitempty"`
	KeyFile    string   `json:"key_file,omitempty"`
	QuotaFloor *float64 `json:"quota_floor,omitempty"`
	MaxInput   int      `json:"max_input_tokens,omitempty"`

	KeepRecent int `json:"keep_recent,omitempty"`
	// CacheSize is how many conversation summaries are kept before the oldest goes.
	CacheSize int `json:"cache_size,omitempty"`
}

// Floor is the effective quota floor; an omitted value defaults to 0.20.
func (p CompactProvider) Floor() float64 {
	if p.QuotaFloor == nil {
		return DefaultCompactQuotaFloor
	}
	return *p.QuotaFloor
}

func (p *CompactProvider) applyDefaults() {
	if p.QuotaFloor == nil {
		floor := DefaultCompactQuotaFloor
		p.QuotaFloor = &floor
	}
	if p.MaxInput == 0 {
		p.MaxInput = DefaultCompactMaxInput
	}
}

func (g *GoFallback) applyDefaults() {
	if g.Enabled == nil {
		enabled := true
		g.Enabled = &enabled
	}
	if g.Model == "" {
		g.Model = DefaultGoFallbackModel
	}
	if g.MaxInput == 0 {
		g.MaxInput = DefaultCompactMaxInput
	}
}

func (c *Compact) applyDefaults() {
	for i := range c.Providers {
		c.Providers[i].applyDefaults()
	}
	if c.GoFallback == nil {
		c.GoFallback = &GoFallback{}
	}
	c.GoFallback.applyDefaults()
}

// EffectiveGoFallback returns the fallback with its defaults applied, without
// mutating the configuration. An omitted block means enabled.
func (c *Compact) EffectiveGoFallback() GoFallback {
	var g GoFallback
	if c != nil && c.GoFallback != nil {
		g = *c.GoFallback
	}
	g.applyDefaults()
	return g
}

// legacyFieldsSet reports whether any single-provider field is present. An
// explicit zero quota_floor and a non-zero max_input_tokens both count.
func (c *Compact) legacyFieldsSet() bool {
	return c.Base != "" || c.Model != "" || c.KeyFile != "" ||
		c.QuotaFloor != nil || c.MaxInput != 0
}

// Resolve returns the ordered provider chain, applying defaults. The legacy
// single-provider form yields one provider named "default"; absent providers
// and legacy fields yield nil.
func (c *Compact) Resolve() []CompactProvider {
	if c == nil {
		return nil
	}
	if len(c.Providers) > 0 {
		out := make([]CompactProvider, len(c.Providers))
		copy(out, c.Providers)
		for i := range out {
			out[i].applyDefaults()
		}
		return out
	}
	if !c.legacyFieldsSet() {
		return nil
	}
	p := CompactProvider{
		Name:       "default",
		Base:       c.Base,
		Model:      c.Model,
		KeyFile:    c.KeyFile,
		QuotaFloor: c.QuotaFloor,
		MaxInput:   c.MaxInput,
	}
	p.applyDefaults()
	return []CompactProvider{p}
}

// ProviderKeys reads every provider's credential in chain order. Plain and
// sealed files are both accepted, so a hub can rotate one provider at a time.
func (c *Compact) ProviderKeys() ([]string, error) {
	providers := c.Resolve()
	keys := make([]string, 0, len(providers))
	for _, p := range providers {
		key, err := ReadSecret(p.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("compact.providers %q: %w", p.Name, err)
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// validate checks the configured chain or the legacy single provider.
func (c *Compact) validate() error {
	if c == nil {
		return nil
	}
	if len(c.Providers) > 0 {
		if c.legacyFieldsSet() {
			return fmt.Errorf("compact.providers and the legacy compact base/model/key_file/quota_floor/max_input_tokens are mutually exclusive")
		}
		seen := make(map[string]bool, len(c.Providers))
		for i := range c.Providers {
			p := c.Providers[i]
			field := fmt.Sprintf("compact.providers[%d]", i)
			if p.Name == "" {
				return fmt.Errorf("%s.name is required", field)
			}
			if seen[p.Name] {
				return fmt.Errorf("%s.name %q is configured more than once", field, p.Name)
			}
			seen[p.Name] = true
			if p.Base == "" {
				return fmt.Errorf("%s.base is required", field)
			}
			if err := validateCompactBase(p.Base); err != nil {
				return fmt.Errorf("%s.base: %w", field, err)
			}
			if p.Model == "" {
				return fmt.Errorf("%s.model is required", field)
			}
			if p.KeyFile == "" {
				return fmt.Errorf("%s.key_file is required", field)
			}
			if _, err := os.Stat(p.KeyFile); err != nil {
				return fmt.Errorf("%s.key_file: %w", field, err)
			}
			if floor := p.Floor(); floor < 0 || floor > 1 {
				return fmt.Errorf("%s.quota_floor must be between 0 and 1, got %v", field, floor)
			}
			if p.MaxInput < 0 {
				return fmt.Errorf("%s.max_input_tokens must not be negative, got %d", field, p.MaxInput)
			}
		}
	} else {
		if !c.legacyFieldsSet() {
			return fmt.Errorf("compact needs providers or the legacy base, model and key_file")
		}
		if c.Base == "" {
			return fmt.Errorf("compact.base is required")
		}
		if err := validateCompactBase(c.Base); err != nil {
			return fmt.Errorf("compact.base: %w", err)
		}
		if c.Model == "" {
			return fmt.Errorf("compact.model is required")
		}
		if c.KeyFile == "" {
			return fmt.Errorf("compact.key_file is required")
		}
		if _, err := os.Stat(c.KeyFile); err != nil {
			return fmt.Errorf("compact.key_file: %w", err)
		}
		if c.QuotaFloor != nil && (*c.QuotaFloor < 0 || *c.QuotaFloor > 1) {
			return fmt.Errorf("compact.quota_floor must be between 0 and 1, got %v", *c.QuotaFloor)
		}
		if c.MaxInput < 0 {
			return fmt.Errorf("compact.max_input_tokens must not be negative, got %d", c.MaxInput)
		}
	}
	if c.GoFallback != nil && c.GoFallback.MaxInput < 0 {
		return fmt.Errorf("compact.go_fallback.max_input_tokens must not be negative, got %d", c.GoFallback.MaxInput)
	}
	return nil
}

// validateCompactBase accepts an absolute http(s) URL with no query or
// fragment. A path such as /v1 is allowed: a compact provider has no separate
// path prefix, and legacy configurations already point at .../v1.
func validateCompactBase(base string) error {
	u, err := url.Parse(base)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("must be an absolute http(s) URL with no query or fragment, got %q", base)
	}
	return nil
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
	// RequestEncoding controls compression of the outbound request body:
	// "auto" (the default) gzips JSON to an OpenCode host the way a real
	// client does, "gzip" always gzips, "none" never does.
	RequestEncoding string `json:"request_encoding,omitempty"`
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
	// ClusterID ties nodes and hubs together. A hello carrying another
	// cluster_id is refused. Empty is accepted for legacy configurations.
	ClusterID string `json:"cluster_id,omitempty"`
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
	// StatusRefreshSeconds is how often the usage snapshot is refreshed in the
	// background. Zero means the default (120).
	StatusRefreshSeconds int `json:"status_refresh_seconds,omitempty"`
	// StatusMaxAgeSeconds is how old a usage snapshot may be before placement
	// treats it as stale. Zero means the default (300).
	StatusMaxAgeSeconds int `json:"status_max_age_seconds,omitempty"`
	// EgressFailureThreshold is the number of consecutive pre-connect upstream
	// failures that starts a cooldown. Zero means the default (3).
	EgressFailureThreshold int `json:"egress_failure_threshold,omitempty"`
	// EgressCooldownSeconds is how long a cooled-down account answers from
	// /status as unable to serve locally. Zero means the default (60).
	EgressCooldownSeconds int `json:"egress_cooldown_seconds,omitempty"`
	// StayBonus is parsed for configuration compatibility. It no longer affects
	// placement or moves: the weighted pace draw replaced the move policy.
	StayBonus float64 `json:"stay_bonus"`
	// HomeBonus is parsed for configuration compatibility. It no longer affects
	// placement or moves: the weighted pace draw replaced the move policy.
	HomeBonus float64 `json:"home_bonus"`
	// MoveSlope is parsed for configuration compatibility. It no longer affects
	// placement or moves: the weighted pace draw replaced the move policy.
	MoveSlope float64 `json:"move_slope"`
	// MoveCap is parsed for configuration compatibility. It no longer affects
	// placement or moves: the weighted pace draw replaced the move policy.
	MoveCap float64 `json:"move_cap"`
	// Hub is where this node spills to. Nil means never spill.
	Hub *Hub `json:"hub,omitempty"`
	// Hubs are the hubs this node spills to. hub and hubs are mutually
	// exclusive; the legacy hub field is treated as a one-element list.
	Hubs []Hub `json:"hubs,omitempty"`
	// ForwardListen is the hub's address for incoming node tunnels.
	ForwardListen string `json:"forward_listen,omitempty"`
	// Peers are the nodes and hubs a hub may relay to.
	Peers []Peer `json:"peers,omitempty"`
	// TLSCert and TLSKey are the hub's certificate. Created if missing.
	TLSCert string `json:"tls_cert,omitempty"`
	TLSKey  string `json:"tls_key,omitempty"`
	// ClientCA, when set, requires and verifies a client certificate (mTLS).
	ClientCA string `json:"client_ca,omitempty"`
	// SessionStateFile is where this node persists the affinity ids it has
	// placed, so a restart or an evicted session record is still treated as a
	// move instead of a new placement. An empty value is defaulted; the file is
	// created when missing.
	SessionStateFile string `json:"session_state_file,omitempty"`
	// HubPlacementStateFile records potential exposure on this Hub's routes.
	HubPlacementStateFile string `json:"hub_placement_state_file,omitempty"`
	// Compact, when set, summarises spilled conversations before routing them.
	Compact *Compact `json:"compact,omitempty"`
	// AdminToken, when set, is required by the loopback drain endpoint.
	AdminToken string `json:"admin_token,omitempty"`
	// ClientIdentity controls the identity this node presents to upstreams.
	ClientIdentity ClientIdentity `json:"client_identity"`
	// Network controls the address family of outbound dials.
	Network Network `json:"network,omitempty"`
}

// HubList returns the configured hubs, treating the legacy single hub as a
// one-element list. An empty result means this node never spills.
func (c *Config) HubList() []Hub {
	if len(c.Hubs) > 0 {
		return c.Hubs
	}
	if c.Hub != nil {
		return []Hub{*c.Hub}
	}
	return nil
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
	if c.StatusRefreshSeconds == 0 {
		c.StatusRefreshSeconds = 120
	}
	if c.StatusMaxAgeSeconds == 0 {
		c.StatusMaxAgeSeconds = 300
	}
	if c.EgressFailureThreshold == 0 {
		c.EgressFailureThreshold = 3
	}
	if c.EgressCooldownSeconds == 0 {
		c.EgressCooldownSeconds = 60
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
	if c.SessionStateFile == "" {
		c.SessionStateFile = "session-state.jsonl"
	}
	if c.HubPlacementStateFile == "" {
		c.HubPlacementStateFile = "hub-placement-state.jsonl"
	}
	c.applyHubDefaults()
	if c.Compact != nil {
		c.Compact.applyDefaults()
	}
	c.ClientIdentity.applyDefaults()
	if c.Network.Family == "" {
		c.Network.Family = DefaultNetworkFamily
	}
}

// applyHubDefaults names a hub that was configured without an id. A legacy
// single-hub config keeps working; the address is stable and unique enough for
// the owner/header fields.
func (c *Config) applyHubDefaults() {
	for i := range c.Hubs {
		if c.Hubs[i].ID == "" {
			c.Hubs[i].ID = c.Hubs[i].Addr
		}
	}
	if c.Hub != nil && c.Hub.ID == "" {
		c.Hub.ID = c.Hub.Addr
	}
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
	if p.RequestEncoding == "" {
		p.RequestEncoding = "auto"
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

// Policy builds the legacy move policy from the configuration.
//
// Deprecated: placement and moves use the weighted pace draw, so the returned
// value no longer affects routing. The method remains for configuration
// compatibility and existing callers.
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
	if err := validateClusterID(c.ClusterID); err != nil {
		return err
	}
	if c.StatusRefreshSeconds < 0 {
		return fmt.Errorf("status_refresh_seconds must not be negative, got %d", c.StatusRefreshSeconds)
	}
	if c.StatusMaxAgeSeconds < 0 {
		return fmt.Errorf("status_max_age_seconds must not be negative, got %d", c.StatusMaxAgeSeconds)
	}
	if c.EgressFailureThreshold < 0 {
		return fmt.Errorf("egress_failure_threshold must not be negative, got %d", c.EgressFailureThreshold)
	}
	if c.EgressCooldownSeconds < 0 {
		return fmt.Errorf("egress_cooldown_seconds must not be negative, got %d", c.EgressCooldownSeconds)
	}
	if err := validateLoopbackListen(c.Listen); err != nil {
		return err
	}
	if c.Role == "hub" && c.ForwardListen == "" {
		return fmt.Errorf("forward_listen is required for a hub")
	}
	if err := c.validateHubs(); err != nil {
		return err
	}
	if err := c.validatePeers(); err != nil {
		return err
	}
	if c.ClientCA != "" {
		if _, err := os.Stat(c.ClientCA); err != nil {
			return fmt.Errorf("client_ca: %w", err)
		}
	}
	if err := c.Compact.validate(); err != nil {
		return err
	}
	if err := c.ClientIdentity.validate(); err != nil {
		return fmt.Errorf("client_identity: %w", err)
	}
	switch c.Network.Family {
	case "auto", "ipv4", "ipv6":
	default:
		return fmt.Errorf("network.family must be auto, ipv4 or ipv6, got %q", c.Network.Family)
	}
	return nil
}

// validateClusterID accepts a 32-byte hex cluster id, or empty for a legacy
// configuration that has not set one yet.
func validateClusterID(id string) error {
	if id == "" {
		return nil
	}
	b, err := hex.DecodeString(id)
	if err != nil || len(b) != 32 {
		return fmt.Errorf("cluster_id must be 32 bytes as hex, got %q", id)
	}
	return nil
}

// validateClientCertificate checks the optional mTLS client cert pair.
func validateClientCertificate(certPath, keyPath string) error {
	if certPath == "" && keyPath == "" {
		return nil
	}
	if certPath == "" || keyPath == "" {
		return fmt.Errorf("client_cert and client_key must be set together")
	}
	if _, err := os.Stat(certPath); err != nil {
		return fmt.Errorf("client_cert: %w", err)
	}
	if _, err := os.Stat(keyPath); err != nil {
		return fmt.Errorf("client_key: %w", err)
	}
	return nil
}

// validateLoopbackListen keeps the client edge on the loopback interface.
// Public traffic reaches a hub only through forward_listen.
func validateLoopbackListen(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("listen must be a host:port, got %q", addr)
	}
	if host == "localhost" {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("listen must be a loopback address (D4: the edge is not exposed), got %q", addr)
	}
	return nil
}

func (c *Config) validateHubs() error {
	if len(c.Hubs) > 0 && c.Hub != nil {
		return fmt.Errorf("hubs and hub are mutually exclusive")
	}
	if c.Role == "hub" && len(c.Hubs) > 0 {
		return fmt.Errorf("hubs configures a node's uplinks; a hub peers through peers with kind hub")
	}
	seenID := map[string]bool{}
	seenToken := map[string]bool{}
	for _, h := range c.HubList() {
		if h.Addr == "" {
			return fmt.Errorf("hub.addr is required when a hub is set")
		}
		if h.ID == "" {
			return fmt.Errorf("hub id is required")
		}
		// The legacy single hub may omit the pin for old deployments, but a
		// hubs list is new: an empty pin encrypts without authenticating the
		// hub, so a typo there must not silently accept any certificate.
		if len(c.Hubs) > 0 && h.Fingerprint == "" {
			return fmt.Errorf("hub %q needs a fingerprint: an empty pin encrypts but does not authenticate the hub", h.ID)
		}
		if h.ID == c.ID {
			return fmt.Errorf("hub %q has the same id as this node", h.ID)
		}
		if h.Token == "" {
			return fmt.Errorf("hub %q has no token", h.ID)
		}
		if seenID[h.ID] {
			return fmt.Errorf("hub id %q is configured more than once", h.ID)
		}
		if seenToken[h.Token] {
			return fmt.Errorf("hub %q reuses another hub's token", h.ID)
		}
		if err := validateClientCertificate(h.ClientCert, h.ClientKey); err != nil {
			return fmt.Errorf("hub %q: %w", h.ID, err)
		}
		seenID[h.ID] = true
		seenToken[h.Token] = true
	}
	return nil
}

func (c *Config) validatePeers() error {
	seenID := map[string]bool{}
	seenToken := map[string]bool{}
	for _, p := range c.Peers {
		if p.ID == "" {
			return fmt.Errorf("peer.id is required")
		}
		if p.ID == c.ID {
			return fmt.Errorf("peer %q has the same id as this node", p.ID)
		}
		if seenID[p.ID] {
			return fmt.Errorf("peer id %q is configured more than once", p.ID)
		}
		if p.Token == "" {
			return fmt.Errorf("peer %q has no token", p.ID)
		}
		if seenToken[p.Token] {
			return fmt.Errorf("peer %q reuses another peer's token", p.ID)
		}
		switch p.EffectiveKind() {
		case KindNode:
		case KindHub:
			if c.Role != "hub" {
				return fmt.Errorf("peer %q is kind hub but this process is role %q", p.ID, c.Role)
			}
			// The lexicographically smaller id dials, the larger accepts. Only
			// the dialer needs the peer's address and pinned fingerprint.
			if c.ID < p.ID {
				if p.Addr == "" {
					return fmt.Errorf("hub peer %q needs addr on the dialing side", p.ID)
				}
				if p.Fingerprint == "" {
					return fmt.Errorf("hub peer %q needs fingerprint on the dialing side", p.ID)
				}
			}
		default:
			return fmt.Errorf("peer %q has kind %q; want node or hub", p.ID, p.Kind)
		}
		if err := validateClientCertificate(p.ClientCert, p.ClientKey); err != nil {
			return fmt.Errorf("peer %q: %w", p.ID, err)
		}
		seenID[p.ID] = true
		seenToken[p.Token] = true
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
