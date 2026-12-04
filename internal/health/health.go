// Package health decides, probabilistically, whether a session should leave the
// node it is on.
//
// There is no periodic poll of every peer. A node keeps a small cache of the
// statuses it has seen, asks a randomly chosen peer only when that cache entry
// is stale, and moves a session only when the comparison beats its own side by
// enough to outweigh the bias toward staying put and toward home.
package health

import (
	"context"
	"sync"
	"time"
)

// Cache holds the last known headroom of a node, with a time limit.
type Cache struct {
	mu  sync.Mutex
	ttl time.Duration
	at  map[string]time.Time
	h   map[string]float64
}

func NewCache(ttl time.Duration) *Cache {
	return &Cache{ttl: ttl, at: map[string]time.Time{}, h: map[string]float64{}}
}

// Get returns the cached headroom if it is younger than the TTL.
func (c *Cache) Get(id string, now time.Time) (float64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.at[id]
	if !ok || now.Sub(t) > c.ttl {
		return 0, false
	}
	return c.h[id], true
}

func (c *Cache) Put(id string, headroom float64, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at[id] = now
	c.h[id] = headroom
}

// Fetch reads a node's current headroom.
type Fetch func(ctx context.Context, id string) (float64, error)

// Policy shapes the probability of moving.
type Policy struct {
	// HomeBonus is added to the session's home node.
	HomeBonus float64
	// StayBonus is added to the node the session is on now.
	StayBonus float64
	// MaxProb caps one decision, so a move is never certain.
	MaxProb float64
	// Pressure multiplies the advantage when local headroom is low.
	Pressure float64
}

func DefaultPolicy() Policy {
	return Policy{HomeBonus: 0.10, StayBonus: 0.20, MaxProb: 0.85, Pressure: 3.0}
}

// Decider compares this node with one randomly chosen peer.
type Decider struct {
	Local  string
	Policy Policy
	Fetch  Fetch
	Cache  *Cache

	Now   func() time.Time
	Float func() float64 // 0..1
	Pick  func(n int) int

	mu   sync.Mutex
	home map[string]string
}

func NewDecider(local string, ttl time.Duration, policy Policy, fetch Fetch) *Decider {
	return &Decider{
		Local:  local,
		Policy: policy,
		Fetch:  fetch,
		Cache:  NewCache(ttl),
		Now:    time.Now,
		Float:  randFloat,
		Pick:   randInt,
		home:   map[string]string{},
	}
}

// Home records where a session started, once.
func (d *Decider) Home(session string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if h, ok := d.home[session]; ok {
		return h
	}
	d.home[session] = d.Local
	return d.Local
}

// Ensure returns a peer's headroom, querying only when the cache is stale.
func (d *Decider) Ensure(ctx context.Context, id string) (float64, bool) {
	if h, ok := d.Cache.Get(id, d.Now()); ok {
		return h, true
	}
	h, err := d.Fetch(ctx, id)
	if err != nil {
		return 0, false
	}
	d.Cache.Put(id, h, d.Now())
	return h, true
}

// Decide picks one peer at random and returns it when the session should move.
func (d *Decider) Decide(ctx context.Context, session string, peers []string, local float64) (string, bool) {
	if len(peers) == 0 {
		return "", false
	}
	peer := peers[d.Pick(len(peers))]

	ph, ok := d.Ensure(ctx, peer)
	if !ok {
		return "", false
	}

	home := d.Home(session)

	peerScore := ph
	if peer == home {
		peerScore += d.Policy.HomeBonus
	}

	localScore := local + d.Policy.StayBonus
	if d.Local == home {
		localScore += d.Policy.HomeBonus
	}

	// The less this node has left, the more a small advantage is enough.
	k := 1 + d.Policy.Pressure*(1-local)
	diff := peerScore - localScore
	if diff < 1e-9 {
		return "", false
	}
	p := k * diff
	if p > d.Policy.MaxProb {
		p = d.Policy.MaxProb
	}

	if d.Float() < p {
		return peer, true
	}
	return "", false
}
