package relay

import (
	"math"
	"sort"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// placementWeightFloor keeps every usable account in the draw even when its
// pace is zero, so "at target" never means "never chosen".
const placementWeightFloor = 0.001

// placementCandidate is one account in a weighted placement draw.
type placementCandidate struct {
	ID     string
	Status health.Status
	Known  bool
	Weight float64
}

// assignPlacementWeights sets each candidate's weight from its deadline
// pressure and doubles the account with the highest pace. The doubling is a
// deliberate bias toward the account that most needs traffic: it keeps a
// steady share without letting one account take every new session.
func assignPlacementWeights(cands []placementCandidate, target float64, now time.Time) {
	maxPace := math.Inf(-1)
	for _, c := range cands {
		if !c.Known {
			continue
		}
		if p := health.Pace(c.Status, target, now); p > maxPace {
			maxPace = p
		}
	}
	for i := range cands {
		c := &cands[i]
		w := placementWeightFloor
		if c.Known {
			p := health.Pace(c.Status, target, now)
			w += p
			if !math.IsInf(maxPace, -1) && p >= maxPace-1e-9 {
				w *= 2
			}
		}
		c.Weight = w
	}
}

// pickPlacement returns the index of a weighted draw in [0, len). Candidates
// with more weight are more likely; rnd=0 picks the heaviest, which also keeps
// tests that use a fixed zero deterministic.
func pickPlacement(cands []placementCandidate, rnd float64) int {
	if len(cands) == 0 {
		return -1
	}
	order := make([]int, len(cands))
	total := 0.0
	for i, c := range cands {
		order[i] = i
		total += c.Weight
	}
	sort.SliceStable(order, func(a, b int) bool {
		return cands[order[a]].Weight > cands[order[b]].Weight
	})
	if total <= 0 {
		i := int(rnd * float64(len(order)))
		if i >= len(order) {
			i = len(order) - 1
		}
		return order[i]
	}
	x := rnd * total
	for _, idx := range order {
		x -= cands[idx].Weight
		if x <= 0 {
			return idx
		}
	}
	return order[len(order)-1]
}
