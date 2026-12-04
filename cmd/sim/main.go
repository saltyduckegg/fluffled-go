// Command sim replays the recorded workload against several routing rules and
// reports what each costs: allowance per node, sessions moved, and the cache
// that each move throws away.
//
// Usage: go run ./cmd/sim -trace tmp/trace.json -days 30
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"
	"time"
)

type Req struct {
	S string  `json:"s"`
	T float64 `json:"t"`
	P int     `json:"p"`
	I int     `json:"i"`
	C int     `json:"c"`
	O int     `json:"o"`
}

const (
	priceIn    = 0.15
	priceCache = 0.003
	priceOut   = 0.60
	goShare    = 0.6
	baseEpoch  = 1796349600 // 2026-12-04T02:00Z
)

func peakAt(t int64) float64 {
	d := time.Unix(t, 0).UTC()
	if wd := d.Weekday(); wd == time.Saturday || wd == time.Sunday {
		return 1
	}
	h := d.Hour()
	if (h >= 1 && h < 4) || (h >= 6 && h < 10) {
		return 2
	}
	return 1
}

func costOf(in, cache, out int, peak float64) float64 {
	return (float64(in)*priceIn + float64(cache)*priceCache + float64(out)*priceOut) / 1e6 * peak * goShare
}

type Node struct {
	monthly float64
	roll    map[int64]float64
	week    map[int64]float64
	month   map[int64]float64
}

func newNode(monthly float64) *Node {
	return &Node{monthly: monthly, roll: map[int64]float64{}, week: map[int64]float64{}, month: map[int64]float64{}}
}

func (n *Node) keys(t int64) (int64, int64, int64) {
	return t / (5 * 3600), (t - baseEpoch) / (7 * 86400), (t - baseEpoch) / (30 * 86400)
}

func (n *Node) used(t int64) (float64, float64, float64) {
	r, w, m := n.keys(t)
	return n.roll[r], n.week[w], n.month[m]
}

func (n *Node) fits(t int64, add float64) bool {
	r, w, m := n.keys(t)
	_, _, _ = r, w, m
	roll, week, month := n.used(t)
	return roll+add <= 0.20*n.monthly && week+add <= 0.50*n.monthly && month+add <= n.monthly
}

func (n *Node) add(t int64, v float64) {
	r, w, m := n.keys(t)
	n.roll[r] += v
	n.week[w] += v
	n.month[m] += v
}

func (n *Node) headroom(t int64) float64 {
	roll, week, month := n.used(t)
	h := 1 - roll/(0.20*n.monthly)
	if x := 1 - week/(0.50*n.monthly); x < h {
		h = x
	}
	if x := 1 - month/n.monthly; x < h {
		h = x
	}
	return math.Max(0, h)
}

type Metrics struct {
	spend   []float64
	moves   int
	waste   float64
	blocked int
	total   float64
}

func (m Metrics) cv() float64 {
	mean := m.total / float64(len(m.spend))
	var v float64
	for _, s := range m.spend {
		v += (s - mean) * (s - mean)
	}
	v /= float64(len(m.spend))
	if mean == 0 {
		return 0
	}
	return math.Sqrt(v) / mean
}

// decision reproduces the health.Decider arithmetic.
func decision(local float64, peer float64, peerIsHome bool, localIsHome bool, stay, home, pressure, rnd float64) bool {
	ps := peer
	if peerIsHome {
		ps += home
	}
	ls := local + stay
	if localIsHome {
		ls += home
	}
	diff := ps - ls
	if diff < 1e-9 {
		return false
	}
	p := (1 + pressure*(1-local)) * diff
	if p > 0.85 {
		p = 0.85
	}
	return rnd < p
}

func run(name string, reqs []Req, monthly float64, policy func(sess string, t int64, nodes []*Node, where *map[string]int, home map[string]int, rnd *rng) (int, bool)) Metrics {
	nodes := []*Node{newNode(monthly), newNode(monthly), newNode(monthly)}
	m := Metrics{spend: make([]float64, 3)}
	where := map[string]int{}
	home := map[string]int{}
	warm := map[string]int{} // node whose cache the session has
	r := newRNG(42)

	for _, q := range reqs {
		t := int64(baseEpoch + q.T)
		peak := peakAt(t)

		idx, ok := where[q.S]
		if !ok {
			idx, _ = policy(q.S, t, nodes, &where, home, r)
			where[q.S] = idx
			home[q.S] = idx
			warm[q.S] = -1
		}

		miss := warm[q.S] != idx
		cst := costOf(q.I, q.C, q.O, peak)
		if miss {
			cst = costOf(q.P, 0, q.O, peak)
		}

		if nodes[idx].fits(t, cst) {
			nodes[idx].add(t, cst)
			m.spend[idx] += cst
			m.total += cst
			if miss {
				m.waste += costOf(q.P, 0, q.O, peak) - costOf(q.I, q.C, q.O, peak)
				if warm[q.S] != -1 {
					m.moves++
				}
			}
			warm[q.S] = idx
			continue
		}

		// The node is out. Ask the policy whether to move.
		next, moved := policy(q.S, t, nodes, &where, home, r)
		if moved && next != idx && nodes[next].fits(t, costOf(q.P, 0, q.O, peak)) {
			m.moves++
			m.waste += costOf(q.P, 0, q.O, peak) - costOf(q.I, q.C, q.O, peak)
			nodes[next].add(t, costOf(q.P, 0, q.O, peak))
			m.spend[next] += costOf(q.P, 0, q.O, peak)
			m.total += costOf(q.P, 0, q.O, peak)
			where[q.S] = next
			warm[q.S] = next
			continue
		}
		m.blocked++
	}

	fmt.Printf("%-22s spend %6.1f/%6.1f/%6.1f  cv %.3f  moves %4d  waste $%6.2f  blocked %4d\n",
		name, m.spend[0], m.spend[1], m.spend[2], m.cv(), m.moves, m.waste, m.blocked)
	return m
}

type rng struct{ s uint64 }

func newRNG(seed uint64) *rng { return &rng{s: seed} }
func (r *rng) next() uint64 {
	r.s ^= r.s << 13
	r.s ^= r.s >> 7
	r.s ^= r.s << 17
	return r.s
}
func (r *rng) float() float64 { return float64(r.next()%1_000_000) / 1_000_000 }

func best(nodes []*Node, t int64, skip int) int {
	bestI, bestH := -1, -1.0
	for i, n := range nodes {
		if i == skip {
			continue
		}
		if h := n.headroom(t); h > bestH {
			bestI, bestH = i, h
		}
	}
	return bestI
}

func main() {
	var trace string
	var days int
	var monthly float64
	flag.StringVar(&trace, "trace", "tmp/trace.json", "recorded requests")
	flag.IntVar(&days, "days", 30, "horizon")
	flag.Float64Var(&monthly, "monthly", 100, "monthly allowance per node, dollars")
	flag.Parse()

	raw, err := os.ReadFile(trace)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var one []Req
	if err := json.Unmarshal(raw, &one); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	span := one[len(one)-1].T

	// Repeat the trace to fill the horizon, keeping sessions separate per cycle.
	var reqs []Req
	for c := 0; float64(c)*span < float64(days)*86400; c++ {
		off := float64(c) * span
		for _, q := range one {
			q.S = fmt.Sprintf("%s#%d", q.S, c)
			q.T += off
			reqs = append(reqs, q)
		}
	}
	sort.Slice(reqs, func(i, j int) bool { return reqs[i].T < reqs[j].T })

	fmt.Printf("trace: %d requests, %.1f days, monthly $%.0f/node\n\n", len(reqs), reqs[len(reqs)-1].T/86400, monthly)

	decide := func(stay, home, pressure float64) func(string, int64, []*Node, *map[string]int, map[string]int, *rng) (int, bool) {
		return func(sess string, t int64, nodes []*Node, where *map[string]int, homeMap map[string]int, r *rng) (int, bool) {
			cur := (*where)[sess]
			lh := nodes[cur].headroom(t)
			peer := (cur + 1 + int(r.next()%2)) % 3
			ph := nodes[peer].headroom(t)
			if decision(lh, ph, homeMap[sess] == peer, homeMap[sess] == cur, stay, home, pressure, r.float()) {
				return peer, true
			}
			return cur, false
		}
	}

	run("single node", reqs, monthly, func(s string, _ int64, _ []*Node, _ *map[string]int, _ map[string]int, _ *rng) (int, bool) { return 0, false })
	run("spread at start", reqs, monthly, func(s string, t int64, nodes []*Node, where *map[string]int, home map[string]int, r *rng) (int, bool) {
		cur := (*where)[s]
		if cur != 0 {
			return cur, false
		}
		return best(nodes, t, -1), true
	})
	run("move to emptiest", reqs, monthly, func(s string, t int64, nodes []*Node, where *map[string]int, home map[string]int, r *rng) (int, bool) {
		cur := (*where)[s]
		n := best(nodes, t, cur)
		if n >= 0 && nodes[n].headroom(t) > nodes[cur].headroom(t)+0.05 {
			return n, true
		}
		return cur, false
	})
	run("prob s.20 h.10 p3", reqs, monthly, decide(0.20, 0.10, 3.0))
	run("prob s.10 h.05 p4", reqs, monthly, decide(0.10, 0.05, 4.0))
	run("prob s.00 h.00 p6", reqs, monthly, decide(0.00, 0.00, 6.0))
}
