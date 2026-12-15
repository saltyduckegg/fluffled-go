// Package status serves a local read-only view of a node's allowance.
package status

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/egress"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
)

// DefaultMaxAge is how long a usage snapshot stays usable when no explicit
// freshness limit is configured. It matches the configuration default.
const DefaultMaxAge = 300 * time.Second

// Spend is what this process has counted since it started, from the per-request
// usage objects. It complements the polled snapshot with second-level detail.
type Spend struct {
	Requests  int     `json:"requests"`
	Allowance float64 `json:"allowance"`
	ListCost  float64 `json:"listCost"`
	Input     int     `json:"input"`
	Output    int     `json:"output"`
	Reasoning int     `json:"reasoning"`
	CacheRead int     `json:"cacheRead"`
	LastAt    string  `json:"lastAt"`
}

// Store holds the latest polled snapshot, the running spend and the last error.
type Store struct {
	mu       sync.RWMutex
	snap     meter.Snapshot
	ok       bool
	lastErr  string
	lastFail time.Time
	spend    Spend
}

func (s *Store) Set(snap meter.Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap, s.ok, s.lastErr = snap, true, ""
}

func (s *Store) Fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.lastErr = err.Error()
		s.lastFail = time.Now()
	}
}

func (s *Store) Get() (meter.Snapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap, s.ok
}

// LastFailure reports when the most recent usage fetch failed. A later Set
// keeps the time, so a reader can tell a recovered snapshot from a clean one.
func (s *Store) LastFailure() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastFail
}

// AddReport folds one request's usage into the running spend.
func (s *Store) AddReport(r meter.Report) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.spend.Requests++
	s.spend.Allowance += r.Allowance
	s.spend.ListCost += r.ListCost
	s.spend.Input += r.Input
	s.spend.Output += r.Output
	s.spend.Reasoning += r.Reasoning
	s.spend.CacheRead += r.CacheRead
	s.spend.LastAt = time.Now().Format(time.RFC3339)
}

// Compact is the last compaction chain outcome. A hub with no compactor omits
// it from the view.
type Compact struct {
	LastProvider string `json:"lastProvider"`
	Fallback     bool   `json:"fallback"`
	LastError    string `json:"lastError"`
	LastAt       string `json:"lastAt"`
}

// HubPlacement reports only operational state, with no conversation metadata.
type HubPlacement struct {
	Healthy  bool `json:"healthy"`
	Entries  int  `json:"entries"`
	Capacity int  `json:"capacity"`
}

// ProviderStatus is one entry of the configured provider chain in /status.
// Order is 1-based priority (1 is tried first). Active marks the provider that
// last served a request. No credential or header value is ever included.
type ProviderStatus struct {
	Name           string         `json:"name"`
	Order          int            `json:"order"`
	Model          string         `json:"model,omitempty"`
	Usable         bool           `json:"usable"`
	Active         bool           `json:"active"`
	Cooling        bool           `json:"cooling"`
	CooldownUntil  string         `json:"cooldownUntil,omitempty"`
	WeeklyFull     bool           `json:"weeklyFull"`
	Headroom       float64        `json:"headroom"`
	Windows        meter.Snapshot `json:"windows"`
	OK             bool           `json:"ok"`
	Fresh          bool           `json:"fresh"`
	Error          string         `json:"error,omitempty"`
	Reason         string         `json:"reason,omitempty"`
	LastSelectedAt string         `json:"lastSelectedAt,omitempty"`
	Selections     int            `json:"selections"`
	FallbackReason string         `json:"fallbackReason,omitempty"`
	// Additive OpenDesign block and probe state. Zero values are omitted except
	// blocked, which is always present so a reader can tell unblocked from an
	// older build.
	Blocked         bool   `json:"blocked"`
	BlockedUntil    string `json:"blockedUntil,omitempty"`
	NextProbeAt     string `json:"nextProbeAt,omitempty"`
	LastProbeResult string `json:"lastProbeResult,omitempty"`
	LastProbeError  string `json:"lastProbeError,omitempty"`
	LastProbeAt     string `json:"lastProbeAt,omitempty"`
	ProbeAttempts   int    `json:"probeAttempts,omitempty"`
	RecoveredAt     string `json:"recoveredAt,omitempty"`
}

// OpenDesignAccountStatus is one OpenDesign provider account's shared block
// and probe state. It carries no credentials or provider keys.
type OpenDesignAccountStatus struct {
	Account         string `json:"account"`
	Blocked         bool   `json:"blocked"`
	BlockedUntil    string `json:"blockedUntil,omitempty"`
	NextProbeAt     string `json:"nextProbeAt,omitempty"`
	LastProbeResult string `json:"lastProbeResult,omitempty"`
	LastProbeError  string `json:"lastProbeError,omitempty"`
	LastProbeAt     string `json:"lastProbeAt,omitempty"`
	ProbeAttempts   int    `json:"probeAttempts"`
	RecoveredAt     string `json:"recoveredAt,omitempty"`
	LastBlockedAt   string `json:"lastBlockedAt,omitempty"`
	Revision        uint64 `json:"revision"`
	UpdatedAt       string `json:"updatedAt,omitempty"`
	ProbeClaimedBy  string `json:"probeClaimedBy,omitempty"`
	ProbeClaimUntil string `json:"probeClaimUntil,omitempty"`
}

// OpenDesignStatus is the shared OpenDesign provider state a process sees.
// Blocked is true when any OpenDesign account is blocked.
type OpenDesignStatus struct {
	Blocked      bool                      `json:"blocked"`
	BlockedUntil string                    `json:"blockedUntil,omitempty"`
	NextProbeAt  string                    `json:"nextProbeAt,omitempty"`
	Accounts     []OpenDesignAccountStatus `json:"accounts"`
}

// PlacementStatus is the last placement decision made by a hub: the rule and
// branch used, the selected account and its provider hint. It never contains
// request bodies or credentials.
type PlacementStatus struct {
	Rule            string `json:"rule"`
	Branch          string `json:"branch"`
	Selected        string `json:"selected"`
	ProviderAccount string `json:"providerAccount"`
	ProviderHint    string `json:"providerHint,omitempty"`
	Reason          string `json:"reason,omitempty"`
	At              string `json:"at,omitempty"`
}

// egressView is the local upstream health, always present so a reader can tell
// "healthy" from "an older node that did not report it".
type egressView struct {
	OK                  bool   `json:"ok"`
	ConsecutiveFailures int    `json:"consecutiveFailures"`
	Cooling             bool   `json:"cooling"`
	LastSuccessAt       string `json:"lastSuccessAt,omitempty"`
	LastFailureAt       string `json:"lastFailureAt,omitempty"`
	CooldownUntil       string `json:"cooldownUntil,omitempty"`
}

type view struct {
	ID           string         `json:"id,omitempty"`
	Role         string         `json:"role,omitempty"`
	Draining     bool           `json:"draining"`
	Key          string         `json:"key"`
	OK           bool           `json:"ok"`
	Fresh        bool           `json:"fresh"`
	Error        string         `json:"error,omitempty"`
	LastErrorAt  string         `json:"lastErrorAt,omitempty"`
	Headroom     float64        `json:"headroom"`
	Binding      string         `json:"binding"`
	AgeSecond    int64          `json:"ageSeconds"`
	ServeLocal   bool           `json:"serveLocal"`
	Egress       egressView     `json:"egress"`
	Windows      meter.Snapshot `json:"windows"`
	Spend        Spend          `json:"spend"`
	Compact      *Compact       `json:"compact,omitempty"`
	HubPlacement *HubPlacement  `json:"hubPlacement,omitempty"`
	// Additive provider-chain fields; existing top-level fields stay as they
	// were for compatibility.
	ActiveProvider string           `json:"activeProvider,omitempty"`
	FallbackReason string           `json:"fallbackReason,omitempty"`
	Providers      []ProviderStatus `json:"providers,omitempty"`
	// Shared OpenDesign block/probe state and last hub placement decision.
	OpenDesign *OpenDesignStatus `json:"openDesign,omitempty"`
	Placement  *PlacementStatus  `json:"placement,omitempty"`
}

// Options adds this process's identity to the status view. KeyID stays the
// credential name used by session derivation; ID names the node or hub. MaxAge
// is the freshness limit for the usage snapshot; zero uses DefaultMaxAge. Now
// is injectable for tests, and Egress supplies the local upstream health.
type Options struct {
	ID       string
	Role     string
	Draining func() bool
	MaxAge   time.Duration
	Now      func() time.Time
	Egress   func() egress.Snapshot
	// Compact reports the last compaction chain outcome. Nil omits the object.
	Compact func() *Compact
	// HubPlacement reports the durable Hub placement journal's status.
	HubPlacement func() *HubPlacement
	// Providers reports the configured provider chain and each provider's
	// quota, cooldown and usability state. Nil omits the additive field.
	Providers func() []ProviderStatus
	// ActiveProvider reports the active provider name and, when a session is
	// served by a fallback provider, the reason it is on fallback.
	ActiveProvider func() (name, fallbackReason string)
	// OpenDesign reports the shared OpenDesign block and probe state. Nil omits
	// the additive object.
	OpenDesign func() *OpenDesignStatus
	// Placement reports the last hub placement decision. Nil omits the
	// additive object.
	Placement func() *PlacementStatus
}

// Handler returns the status endpoint.
func Handler(keyID string, st *Store) http.HandlerFunc {
	return HandlerWithOptions(Options{}, keyID, st)
}

// HandlerWithOptions returns the status endpoint with identity fields.
func HandlerWithOptions(opts Options, keyID string, st *Store) http.HandlerFunc {
	draining := opts.Draining
	if draining == nil {
		draining = func() bool { return false }
	}
	maxAge := opts.MaxAge
	if maxAge <= 0 {
		maxAge = DefaultMaxAge
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	egressSnapshot := opts.Egress
	if egressSnapshot == nil {
		egressSnapshot = func() egress.Snapshot { return egress.Snapshot{OK: true} }
	}
	return func(w http.ResponseWriter, r *http.Request) {
		snap, ok := st.Get()
		at := now()
		eg := egressSnapshot()
		v := view{
			ID:         opts.ID,
			Role:       opts.Role,
			Draining:   draining(),
			Key:        keyID,
			OK:         ok,
			ServeLocal: eg.OK,
			Egress:     egressFrom(eg),
		}
		if ok {
			v.Fresh = at.Sub(snap.FetchedAt) <= maxAge
			v.Headroom = snap.Headroom()
			v.Binding = snap.Binding()
			v.AgeSecond = int64(at.Sub(snap.FetchedAt).Seconds())
			v.Windows = snap
		}

		st.mu.RLock()
		v.Error = st.lastErr
		if !st.lastFail.IsZero() {
			v.LastErrorAt = st.lastFail.Format(time.RFC3339)
		}
		v.Spend = st.spend
		st.mu.RUnlock()

		if opts.Compact != nil {
			v.Compact = opts.Compact()
		}
		if opts.HubPlacement != nil {
			v.HubPlacement = opts.HubPlacement()
		}
		if opts.ActiveProvider != nil {
			v.ActiveProvider, v.FallbackReason = opts.ActiveProvider()
		}
		if opts.Providers != nil {
			if providers := opts.Providers(); len(providers) > 0 {
				v.Providers = providers
			}
		}
		if opts.OpenDesign != nil {
			v.OpenDesign = opts.OpenDesign()
		}
		if opts.Placement != nil {
			v.Placement = opts.Placement()
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
}

// egressFrom converts the tracker's snapshot to the wire shape. Empty
// timestamps are omitted, so a fresh process does not report a bogus year 1.
func egressFrom(s egress.Snapshot) egressView {
	v := egressView{
		OK:                  s.OK,
		ConsecutiveFailures: s.ConsecutiveFailures,
		Cooling:             s.Cooling,
	}
	if !s.LastSuccessAt.IsZero() {
		v.LastSuccessAt = s.LastSuccessAt.Format(time.RFC3339)
	}
	if !s.LastFailureAt.IsZero() {
		v.LastFailureAt = s.LastFailureAt.Format(time.RFC3339)
	}
	if s.Cooling && !s.CooldownUntil.IsZero() {
		v.CooldownUntil = s.CooldownUntil.Format(time.RFC3339)
	}
	return v
}
