// Package health decides where a session should run.
//
// The score is deadline pressure, not raw headroom: an account that expires in
// two days with most of its quota left needs traffic more than one that expires
// next month. Moves are probabilistic, and they are best triggered when the
// context collapses, because that is when the prompt cache is rebuilt anyway.
package health

import (
	"math"
	"sync"
	"time"
)

// Status is what one node reports about itself.
//
// Stale and EgressFailed are zero-value healthy, so an existing
// health.Status{...} literal, and a peer that does not report freshness or
// egress health, still means a usable account.
type Status struct {
	MonthlyPct   float64 // 0..1 of the monthly allowance used
	ResetAt      time.Time
	Headroom     float64 // 0..1, the tightest of the three windows
	At           time.Time
	Stale        bool // the usage snapshot is older than the freshness limit
	EgressFailed bool // this account's upstream is unreachable or cooling down
}

// Pace is how much of the monthly allowance, as a fraction, this node must
// spend per day to reach target by the time it resets. Zero means it is there
// already.
func Pace(s Status, target float64, now time.Time) float64 {
	days := s.ResetAt.Sub(now).Hours() / 24
	if days < 0.2 {
		days = 0.2
	}
	left := target - s.MonthlyPct
	if left < 0 {
		left = 0
	}
	return left / days
}

// Usable reports whether the node can take a request at all. A stale usage
// snapshot or a failed upstream egress excludes it even when headroom looks
// good; both are zero-value healthy.
func Usable(s Status, minHeadroom float64) bool {
	return !s.Stale && !s.EgressFailed && s.Headroom > minHeadroom
}

// Policy describes the legacy probabilistic move decision. Placement now uses
// the weighted pace draw in the relay package, so a Policy no longer changes
// routing; the type remains for configuration compatibility.
type Policy struct {
	HomeBonus float64
	StayBonus float64
	Slope     float64
	MaxProb   float64
}

func DefaultPolicy() Policy {
	return Policy{HomeBonus: 0.05, StayBonus: 0.15, Slope: 2.0, MaxProb: 0.85}
}

// ShouldMove compares the pace of the node in use with one peer.
//
// Deprecated: placement uses the weighted pace draw instead; this function has
// no production caller and is kept for its unit test.
func ShouldMove(localPace, peerPace float64, peerHome, localHome bool, p Policy, rnd float64) bool {
	top := math.Max(localPace, peerPace)
	if top <= 0 {
		return false
	}
	diff := peerPace/top - localPace/top
	if peerHome {
		diff += p.HomeBonus
	}
	diff -= p.StayBonus
	if diff <= 1e-9 {
		return false
	}
	prob := p.Slope * diff
	if prob > p.MaxProb {
		prob = p.MaxProb
	}
	return rnd < prob
}

// Cache keeps the last status seen for each node.
type Cache struct {
	mu  sync.Mutex
	ttl time.Duration
	m   map[string]Status
}

func NewCache(ttl time.Duration) *Cache {
	return &Cache{ttl: ttl, m: map[string]Status{}}
}

func (c *Cache) Get(id string, now time.Time) (Status, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.m[id]
	if !ok || now.Sub(s.At) > c.ttl {
		return Status{}, false
	}
	return s, true
}

func (c *Cache) Put(id string, s Status) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[id] = s
}
