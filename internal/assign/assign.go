// Package assign decides which node a relayed request should go to.
//
// Every node reports how much of its monthly allowance is left. The hub scores
// the candidates and, crucially, reserves the estimated cost of the request on
// the node it picks, so two requests arriving at the same moment cannot both be
// assigned to the same remaining capacity.
package assign

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

var (
	// ErrNoCandidate means every node is exhausted, unhealthy or excluded.
	ErrNoCandidate = errors.New("no node has room for this request")
)

// Node is one candidate, as last reported by that node.
type Node struct {
	ID        string
	Remaining float64 // dollars of monthly allowance left
	Capacity  float64 // monthly allowance in dollars, for the ratio
	Weight    float64 // relative preference; 0 means 1
	Healthy   bool
	LastSeen  time.Time
	Reserved  float64 // dollars promised to in-flight relayed requests
	LatencyMS int
}

// Available is what is left after promises already made.
func (n Node) Available() float64 {
	return math.Max(0, n.Remaining-n.Reserved)
}

// Ratio is available over capacity, from 0 to 1.
func (n Node) Ratio() float64 {
	if n.Capacity <= 0 {
		return 0
	}
	return math.Min(1, n.Available()/n.Capacity)
}

// Request describes what needs a home.
type Request struct {
	SessionID  string
	EstCost    float64         // expected dollars for this request
	Exclude    map[string]bool // origin node, nodes already visited
	Now        time.Time
	StaleAfter time.Duration // a node unheard of for longer is skipped
	MinRatio   float64       // skip nodes below this remaining fraction
}

// Selector holds the live node table.
type Selector struct {
	mu    sync.Mutex
	nodes map[string]*Node
}

func New() *Selector {
	return &Selector{nodes: map[string]*Node{}}
}

// Report updates what a node says about itself.
func (s *Selector) Report(n Node) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n.Weight <= 0 {
		n.Weight = 1
	}
	if prev, ok := s.nodes[n.ID]; ok {
		n.Reserved = prev.Reserved
	}
	s.nodes[n.ID] = &n
}

// Release returns a reservation when its request finishes.
func (s *Selector) Release(id string, cost float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if n, ok := s.nodes[id]; ok {
		n.Reserved = math.Max(0, n.Reserved-cost)
	}
}

// Pick chooses a node and reserves EstCost on it, atomically.
func (s *Selector) Pick(r Request) (Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var best *Node
	bestScore := math.Inf(-1)

	for _, n := range s.nodes {
		if r.Exclude[n.ID] {
			continue
		}
		if !n.Healthy {
			continue
		}
		if r.StaleAfter > 0 && !n.LastSeen.IsZero() && r.Now.Sub(n.LastSeen) > r.StaleAfter {
			continue
		}
		if n.Ratio() < r.MinRatio {
			continue
		}
		if n.Available() < r.EstCost {
			continue
		}

		score := n.Ratio()*n.Weight - latencyPenalty(n.LatencyMS)
		if score > bestScore {
			best, bestScore = n, score
		}
	}

	if best == nil {
		return Node{}, ErrNoCandidate
	}

	best.Reserved += r.EstCost
	return *best, nil
}

// latencyPenalty discounts far nodes slightly: 50 ms costs about 2.5% of score.
func latencyPenalty(ms int) float64 {
	return float64(ms) / 1000.0 * 0.05
}

// Snapshot copies the table for status output.
func (s *Selector) Snapshot() []Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Node, 0, len(s.nodes))
	for _, n := range s.nodes {
		out = append(out, *n)
	}
	return out
}

func (n Node) String() string {
	return fmt.Sprintf("%s avail=%.4f ratio=%.3f reserved=%.4f healthy=%v",
		n.ID, n.Available(), n.Ratio(), n.Reserved, n.Healthy)
}
