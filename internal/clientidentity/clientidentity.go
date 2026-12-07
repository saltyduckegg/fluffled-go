// Package clientidentity resolves the OpenCode identity a node presents to
// upstreams.
//
// The identity always describes the node that serves the request, never the
// client that originated it. Resolution prefers local metadata, falls back to
// a stable GitHub release behind latest, and finally uses a fixed version.
// Lookups run in the background; the request path only reads a snapshot.
package clientidentity

import (
	"context"
	"log"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/netdial"
)

// Defaults used when a caller supplies a partial configuration.
const (
	DefaultClient = "cli"

	defaultReleasesURL = "https://api.github.com/repos/anomalyco/opencode/releases?per_page=100"
	githubTimeout      = 15 * time.Second
	maxRetryDelay      = 15 * time.Minute
)

// Identity is the OpenCode client identity of this node.
type Identity struct {
	Version  string
	Build    string
	Platform string
	Client   string
	Source   string
}

// UserAgent renders the real client format:
//
//	opencode/<build>/<version>/<client>
//
// Platform is intentionally not appended. Real clients do not send it, and the
// version source already carries the build/channel in the second segment.
func (i Identity) UserAgent() string {
	version := normalizeVersion(i.Version)
	build := strings.TrimSpace(i.Build)
	if !validBuild(build) {
		build = config.DefaultClientIdentityBuild
	}
	client := strings.TrimSpace(i.Client)
	if !validBuild(client) {
		client = DefaultClient
	}
	return "opencode/" + build + "/" + version + "/" + client
}

// Deps are the external inputs used by the resolver. Zero values use the real
// operating system and network. Every field can be replaced in tests.
type Deps struct {
	HTTPClient   *http.Client
	ReleasesURL  string
	LookPath     func(string) (string, error)
	Getenv       func(string) string
	UserHomeDir  func() (string, error)
	ReadFile     func(string) ([]byte, error)
	ReadDir      func(string) ([]os.DirEntry, error)
	EvalSymlinks func(string) (string, error)
	Now          func() time.Time
	GOOS         string
	GOARCH       string
}

func (d *Deps) setDefaults() {
	if d.HTTPClient == nil {
		d.HTTPClient = &http.Client{Timeout: githubTimeout, Transport: netdial.Transport(http.ProxyFromEnvironment)}
	}
	if d.ReleasesURL == "" {
		d.ReleasesURL = defaultReleasesURL
	}
	if d.LookPath == nil {
		d.LookPath = lookPath
	}
	if d.Getenv == nil {
		d.Getenv = os.Getenv
	}
	if d.UserHomeDir == nil {
		d.UserHomeDir = os.UserHomeDir
	}
	if d.ReadFile == nil {
		d.ReadFile = os.ReadFile
	}
	if d.ReadDir == nil {
		d.ReadDir = os.ReadDir
	}
	if d.EvalSymlinks == nil {
		d.EvalSymlinks = filepathEvalSymlinks
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.GOOS == "" {
		d.GOOS = runtime.GOOS
	}
	if d.GOARCH == "" {
		d.GOARCH = runtime.GOARCH
	}
}

type snapshot struct {
	identity Identity
}

// Resolver keeps the current identity and refreshes it from GitHub when no
// local installation exists.
type Resolver struct {
	cfg      config.ClientIdentity
	deps     Deps
	fallback Identity
	github   bool

	current atomic.Pointer[snapshot]
	logf    func(string, ...any)

	mu          sync.Mutex
	fetching    bool
	nextRefresh time.Time
	startOnce   sync.Once
}

// New resolves the local identity. File inspection happens here; network
// access never does. Start begins the background GitHub lookup when needed.
func New(cfg config.ClientIdentity, deps Deps) *Resolver {
	deps.setDefaults()
	cfg = normalizeConfig(cfg, deps.GOOS, deps.GOARCH)

	r := &Resolver{
		cfg:  cfg,
		deps: deps,
		logf: log.Printf,
	}
	r.fallback = r.makeIdentity(cfg.FallbackVersion, "fallback", Metadata{})

	switch cfg.Mode {
	case "off":
		r.current.Store(&snapshot{identity: Identity{Source: "off"}})
	case "fixed":
		id := r.makeIdentity(cfg.Version, "fixed", Metadata{})
		if !validVersion(id.Version) {
			id = r.fallback
		}
		r.current.Store(&snapshot{identity: id})
	default:
		if id, ok := r.localIdentity(); ok {
			r.current.Store(&snapshot{identity: id})
			return r
		}
		r.current.Store(&snapshot{identity: r.fallback})
		r.github = true
	}
	return r
}

func normalizeConfig(c config.ClientIdentity, goos, goarch string) config.ClientIdentity {
	if c.Mode == "" {
		c.Mode = config.DefaultClientIdentityMode
	}
	if !validBuild(c.Build) {
		c.Build = config.DefaultClientIdentityBuild
	}
	if strings.TrimSpace(c.Platform) == "" {
		c.Platform = goos + "/" + goarch
	}
	if c.Lag < 1 || c.Lag > 3 {
		c.Lag = config.DefaultClientIdentityLag
	}
	if !validVersion(c.FallbackVersion) {
		c.FallbackVersion = config.DefaultClientIdentityFallback
	}
	if c.RefreshHours <= 0 {
		c.RefreshHours = config.DefaultClientIdentityRefreshHours
	}
	return c
}

// localIdentity applies deploy-agent metadata first, then read-only
// installation metadata.
func (r *Resolver) localIdentity() (Identity, bool) {
	if version := normalizeVersion(r.cfg.Version); validVersion(version) {
		return r.makeIdentity(version, "config", Metadata{}), true
	}
	if r.cfg.MetadataPath != "" {
		if md, ok := readMetadata(r.deps.ReadFile, r.cfg.MetadataPath); ok {
			return r.makeIdentity(md.Version, "metadata", md), true
		}
		r.logf("client identity: deploy metadata is unavailable; falling back to installation metadata")
	}
	return r.detectInstall()
}

func (r *Resolver) makeIdentity(version, source string, md Metadata) Identity {
	build := strings.TrimSpace(md.Build)
	if !validBuild(build) {
		build = r.cfg.Build
	}
	if !validBuild(build) {
		build = config.DefaultClientIdentityBuild
	}
	platform := strings.TrimSpace(md.Platform)
	if platform == "" {
		platform = r.cfg.Platform
	}
	client := strings.TrimSpace(md.Client)
	if !validBuild(client) {
		client = DefaultClient
	}
	return Identity{
		Version:  normalizeVersion(version),
		Build:    build,
		Platform: platform,
		Client:   client,
		Source:   source,
	}
}

// Current returns the identity in use. It never performs I/O.
func (r *Resolver) Current() Identity {
	if s := r.current.Load(); s != nil {
		return s.identity
	}
	return r.fallback
}

// Apply rewrites the identity-bearing request headers. Session, project and
// authentication headers are left alone.
func (r *Resolver) Apply(h http.Header) {
	if h == nil || r.cfg.Mode == "off" {
		return
	}
	id := r.Current()
	if normalizeVersion(id.Version) == "" {
		return
	}
	h.Set("User-Agent", id.UserAgent())
	h.Set("X-Opencode-Client", id.UserAgentClient())
}

// UserAgentClient returns the client segment used in X-Opencode-Client.
func (i Identity) UserAgentClient() string {
	client := strings.TrimSpace(i.Client)
	if !validBuild(client) {
		return DefaultClient
	}
	return client
}

// Start logs the chosen source and begins background refreshes. It is safe to
// call more than once.
func (r *Resolver) Start(ctx context.Context) {
	r.startOnce.Do(func() {
		switch {
		case r.cfg.Mode == "off":
			r.logf("client identity: mode is off; the original client identity will be forwarded")
		case r.github:
			r.logf("client identity: no local OpenCode metadata; using fallback version %s until the GitHub lookup completes", r.fallback.Version)
			go r.loop(ctx)
		default:
			id := r.Current()
			r.logf("client identity: using %s %s (source %s)", id.Build, id.Version, id.Source)
		}
	})
}

func (r *Resolver) loop(ctx context.Context) {
	for {
		r.refreshIfDue(ctx)

		r.mu.Lock()
		next := r.nextRefresh
		r.mu.Unlock()
		if next.IsZero() {
			next = r.deps.Now().Add(r.refreshInterval())
		}

		delay := next.Sub(r.deps.Now())
		if delay < time.Second {
			delay = time.Second
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// refreshIfDue performs one lookup when the cache has expired. It is called by
// the background loop only; tests call it directly.
func (r *Resolver) refreshIfDue(ctx context.Context) bool {
	if !r.github {
		return true
	}

	now := r.deps.Now()
	r.mu.Lock()
	if r.fetching || (!r.nextRefresh.IsZero() && now.Before(r.nextRefresh)) {
		r.mu.Unlock()
		return false
	}
	r.fetching = true
	r.mu.Unlock()

	lookupCtx, cancel := context.WithTimeout(ctx, githubTimeout)
	id, err := r.lookupGitHub(lookupCtx)
	cancel()

	ok := err == nil
	if ok {
		r.current.Store(&snapshot{identity: id})
		r.logf("client identity: GitHub releases selected %s at lag %d", id.Version, r.cfg.Lag)
	} else if r.Current().Source == "github" {
		r.logf("client identity: GitHub refresh failed; keeping cached version %s (%v)", r.Current().Version, err)
	} else {
		r.logf("client identity: GitHub lookup failed; using fallback version %s (%v)", r.fallback.Version, err)
	}

	r.mu.Lock()
	r.fetching = false
	if ok {
		r.nextRefresh = now.Add(r.refreshInterval())
	} else {
		r.nextRefresh = now.Add(r.retryInterval())
	}
	r.mu.Unlock()
	return ok
}

func (r *Resolver) refreshInterval() time.Duration {
	return time.Duration(r.cfg.RefreshHours) * time.Hour
}

func (r *Resolver) retryInterval() time.Duration {
	d := r.refreshInterval()
	if d > maxRetryDelay {
		return maxRetryDelay
	}
	return d
}

func normalizeVersion(v string) string {
	return strings.TrimPrefix(strings.TrimSpace(v), "v")
}

func validVersion(v string) bool {
	v = normalizeVersion(v)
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
