// Package egress tracks whether this process's outbound upstream calls work.
//
// It answers two questions the rest of the daemon asks: can this account serve
// a request now (ServeLocal), and what should /status show about recent
// upstream transport failures (Snapshot). A failure is a pre-connect transport
// failure only: a dial, DNS or TLS error before the request write was even
// attempted. Any HTTP response, including a 5xx or a 429, proves the path works
// and counts as a success. A failure after a write attempt may have reached the
// upstream and is neither retryable nor counted toward the cooldown.
package egress

import (
	"sync"
	"time"
)

// Defaults match the configuration defaults. They are used when a tracker is
// built without explicit values, so a zero-value option never disables health.
const (
	DefaultThreshold = 3
	DefaultCooldown  = 60 * time.Second
)

// Snapshot is the immutable view /status serves.
type Snapshot struct {
	OK                  bool
	ConsecutiveFailures int
	Cooling             bool
	LastSuccessAt       time.Time
	LastFailureAt       time.Time
	CooldownUntil       time.Time
}

// Tracker records the last upstream success and failure and keeps a cooldown
// after a run of pre-connect failures. One instance is shared by the edge, the
// background status refresher and the status handler.
type Tracker struct {
	// Now is injectable for tests. A nil value uses time.Now.
	Now func() time.Time

	mu           sync.Mutex
	threshold    int
	cooldown     time.Duration
	failures     int
	lastSuccess  time.Time
	lastFailure  time.Time
	coolingUntil time.Time
}

// New builds a tracker. A non-positive threshold or cooldown uses the default,
// so a configuration that omitted the keys behaves as documented.
func New(threshold int, cooldown time.Duration) *Tracker {
	if threshold <= 0 {
		threshold = DefaultThreshold
	}
	if cooldown <= 0 {
		cooldown = DefaultCooldown
	}
	return &Tracker{threshold: threshold, cooldown: cooldown}
}

func (t *Tracker) now() time.Time {
	if t != nil && t.Now != nil {
		return t.Now()
	}
	return time.Now()
}

// Success records an upstream response. Any status code counts: a 5xx or 429
// proves the provider was reached. A success clears the failure run and the
// cooldown, which is the half-open recovery.
func (t *Tracker) Success() {
	if t == nil {
		return
	}
	now := t.now()
	t.mu.Lock()
	t.lastSuccess = now
	t.failures = 0
	t.coolingUntil = time.Time{}
	t.mu.Unlock()
}

// Failure records a transport failure. The threshold-th consecutive failure
// starts a cooldown; a failure during the half-open attempt re-enters it.
func (t *Tracker) Failure() {
	if t == nil {
		return
	}
	now := t.now()
	t.mu.Lock()
	t.lastFailure = now
	t.failures++
	if t.failures >= t.threshold {
		t.coolingUntil = now.Add(t.cooldown)
	}
	t.mu.Unlock()
}

// ServeLocal reports whether this account may take a request now. At the end of
// a cooldown the next request is allowed (half-open); its success or failure
// decides whether the account stays usable.
func (t *Tracker) ServeLocal() bool {
	if t == nil {
		return true
	}
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	return !t.cooling(now)
}

// Snapshot returns the current state for /status.
func (t *Tracker) Snapshot() Snapshot {
	if t == nil {
		return Snapshot{OK: true}
	}
	now := t.now()
	t.mu.Lock()
	defer t.mu.Unlock()
	cooling := t.cooling(now)
	s := Snapshot{
		OK:                  !cooling,
		ConsecutiveFailures: t.failures,
		Cooling:             cooling,
		LastSuccessAt:       t.lastSuccess,
		LastFailureAt:       t.lastFailure,
	}
	if cooling {
		s.CooldownUntil = t.coolingUntil
	}
	return s
}

// cooling reports whether a cooldown is live at now. The caller holds the lock.
func (t *Tracker) cooling(now time.Time) bool {
	return t.failures >= t.threshold && now.Before(t.coolingUntil)
}
