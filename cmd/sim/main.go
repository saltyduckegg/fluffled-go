// Command sim replays the recorded workload against several routing rules and
// reports what each costs: allowance per node, sessions moved, and the cache
// each move throws away.
//
// Usage: go run ./cmd/sim -nodes tmp/nodes.json -trace tmp/trace.json -days 30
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

type NodeSpec struct {
	Name       string  `json:"name"`
	Monthly    float64 `json:"monthly"`
	RollingPct float64 `json:"rollingPct"`
	WeeklyPct  float64 `json:"weeklyPct"`
	MonthlyPct float64 `json:"monthlyPct"`
	Reset      string  `json:"reset"`
}

const (
	priceIn    = 0.15
	priceCache = 0.003
	priceOut   = 0.60
	goShare    = 0.6
	baseEpoch  = 1796349600 // 2026-12-04T02:00Z, the simulation's day zero
	weekAnchor = 1795996800 // Monday 2026-11-30T00:00Z
	cycle      = 30 * 86400
)

func peakAt(t int64) float64 {
	d := time.Unix(t, 0).UTC()
	if wd := d.Weekday(); wd == time.Saturday || wd == time.Sunday {
		return 1
	}
	if h := d.Hour(); (h >= 1 && h < 4) || (h >= 6 && h < 10) {
		return 2
	}
	return 1
}

func costOf(in, cache, out int, peak float64) float64 {
	return (float64(in)*priceIn + float64(cache)*priceCache + float64(out)*priceOut) / 1e6 * peak * goShare
}

type Node struct {
	name       string
	monthly    float64
	monthStart int64
	month      float64
	peakPct    float64
	wasted     float64
	roll       map[int64]float64
	week       map[int64]float64
}

func newNode(s NodeSpec) *Node {
	n := &Node{name: s.Name, monthly: s.Monthly, roll: map[int64]float64{}, week: map[int64]float64{}}
	reset, err := time.Parse(time.RFC3339, s.Reset)
	if err != nil {
		panic(err)
	}
	n.monthStart = reset.Unix() - cycle
	n.month = s.Monthly * s.MonthlyPct / 100
	n.roll[baseEpoch/18000] = s.Monthly * 0.20 * s.RollingPct / 100
	n.week[weekKey(baseEpoch)] = s.Monthly * 0.50 * s.WeeklyPct / 100
	return n
}

func weekKey(t int64) int64 { return (t - weekAnchor) / (7 * 86400) }

func (n *Node) advance(t int64) {
	for t >= n.monthStart+cycle {
		n.wasted += n.monthly - n.month // quota that expired unused
		n.monthStart += cycle
		n.month = 0
	}
}

// pace is how many dollars a day this account must spend to reach target
// before it expires. Higher means more urgent.
func (n *Node) pace(t int64, target float64) float64 {
	n.advance(t)
	days := float64(n.monthStart+cycle-t) / 86400
	if days < 0.2 {
		days = 0.2
	}
	left := target*n.monthly - n.month
	if left < 0 {
		left = 0
	}
	return left / days
}

func (n *Node) used(t int64) (float64, float64, float64) {
	n.advance(t)
	return n.roll[t/18000], n.week[weekKey(t)], n.month
}

func (n *Node) fits(t int64, add float64) bool {
	r, w, m := n.used(t)
	return r+add <= 0.20*n.monthly && w+add <= 0.50*n.monthly && m+add <= n.monthly
}

func (n *Node) add(t int64, v float64) {
	n.advance(t)
	n.roll[t/18000] += v
	n.week[weekKey(t)] += v
	n.month += v
	if p := n.month / n.monthly; p > n.peakPct {
		n.peakPct = p
	}
}

func (n *Node) headroom(t int64) float64 {
	r, w, m := n.used(t)
	h := math.Min(1-r/(0.20*n.monthly), math.Min(1-w/(0.50*n.monthly), 1-m/n.monthly))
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
	return math.Sqrt(v/float64(len(m.spend))) / mean
}

type rng struct{ s uint64 }

func (r *rng) next() uint64 {
	r.s ^= r.s << 13
	r.s ^= r.s >> 7
	r.s ^= r.s << 17
	return r.s
}
func (r *rng) float() float64 { return float64(r.next()%1_000_000) / 1_000_000 }

func decision(local, peer float64, peerHome, localHome bool, stay, home, pressure, rnd float64) bool {
	ps := peer
	if peerHome {
		ps += home
	}
	ls := local + stay
	if localHome {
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

type assignFunc func(sess string, t int64, nodes []*Node, where map[string]int, home map[string]int, r *rng) (int, bool)

type runCfg struct {
	target      float64 // pace target, 0 disables active jumps
	jumpEvery   int64   // seconds between in-session evaluations, 0 disables
	compact     bool    // evaluate when the context collapses
	compactDrop float64 // a drop below this fraction counts as a compaction
}

type runOpt func(*runCfg)

// withActive enables in-session jumps every `every` seconds toward `target`.
func withActive(target float64, every int64) runOpt {
	return func(c *runCfg) { c.target, c.jumpEvery = target, every }
}

// withCompaction evaluates only when the context collapses, which is when the
// prompt cache is being rebuilt anyway.
func withCompaction(target float64) runOpt {
	return func(c *runCfg) { c.target, c.compact, c.compactDrop = target, true, 0.5 }
}

// jump decides whether to move, and returns the node to use.
func jump(cfg runCfg, nodes []*Node, t int64, idx int, sess string, home map[string]int, r *rng) (int, bool) {
	mp := maxPace(nodes, t, cfg.target)
	sl := urgency(nodes[idx], t, cfg.target, mp)
	peer := (idx + 1 + int(r.next()%uint64(len(nodes)-1))) % len(nodes)
	sp := urgency(nodes[peer], t, cfg.target, mp)
	diff := sp - sl
	if home[sess] == peer {
		diff += 0.05
	}
	diff -= 0.15
	if diff <= 1e-9 {
		return idx, false
	}
	p := 2 * diff
	if p > 0.85 {
		p = 0.85
	}
	if r.float() < p {
		return peer, true
	}
	return idx, false
}

func run(name string, reqs []Req, specs []NodeSpec, assign assignFunc, opts ...runOpt) Metrics {
	cfg := runCfg{}
	for _, o := range opts {
		o(&cfg)
	}
	nodes := make([]*Node, len(specs))
	for i, s := range specs {
		nodes[i] = newNode(s)
	}
	m := Metrics{spend: make([]float64, len(nodes))}
	where := map[string]int{}
	home := map[string]int{}
	warm := map[string]int{}
	lastEval := map[string]int64{}
	lastPrompt := map[string]int{}
	compactions := 0
	r := &rng{s: 42}

	for _, q := range reqs {
		t := int64(baseEpoch + q.T)
		peak := peakAt(t)

		idx, exists := where[q.S]
		if !exists {
			idx, _ = assign(q.S, t, nodes, where, home, r)
			where[q.S] = idx
			home[q.S] = idx
			warm[q.S] = -1
			lastEval[q.S] = t
		} else if cfg.jumpEvery > 0 && t-lastEval[q.S] >= cfg.jumpEvery {
			// Time to reconsider, even though nothing failed.
			lastEval[q.S] = t
			if n, moved := jump(cfg, nodes, t, idx, q.S, home, r); moved {
				idx = n
				where[q.S] = n
			}
		}

		// A collapse in the context means the prompt cache is being rebuilt
		// anyway: the cheapest moment to move.
		if cfg.compact {
			if last := lastPrompt[q.S]; last > 0 && float64(q.P) < cfg.compactDrop*float64(last) {
				compactions++
				if n, moved := jump(cfg, nodes, t, idx, q.S, home, r); moved {
					idx = n
					where[q.S] = n
				}
			}
		}
		lastPrompt[q.S] = q.P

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
				m.waste += cst - costOf(q.I, q.C, q.O, peak)
				if warm[q.S] != -1 {
					m.moves++
				}
			}
			warm[q.S] = idx
			continue
		}

		next, moved := assign(q.S, t, nodes, where, home, r)
		full := costOf(q.P, 0, q.O, peak)
		if moved && next != idx && nodes[next].fits(t, full) {
			m.moves++
			m.waste += full - costOf(q.I, q.C, q.O, peak)
			nodes[next].add(t, full)
			m.spend[next] += full
			m.total += full
			where[q.S] = next
			warm[q.S] = next
			continue
		}
		m.blocked++
	}

	fmt.Printf("%-22s %s  cv %.3f  moves %4d  waste $%6.2f  blocked %5d  peak",
		name, spendString(m.spend), m.cv(), m.moves, m.waste, m.blocked)
	worst, expired := 0.0, 0.0
	for _, n := range nodes {
		fmt.Printf(" %3.0f%%", n.peakPct*100)
		if n.peakPct > worst {
			worst = n.peakPct
		}
		expired += n.wasted
	}
	fmt.Printf("  (max %.0f%%, expired $%.0f, compactions %d)\n", worst*100, expired, compactions)
	return m
}

func spendString(s []float64) string {
	out := ""
	for _, v := range s {
		out += fmt.Sprintf("%5.1f ", v)
	}
	return out
}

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

// urgency is pace normalised across the nodes: 1.0 means this node needs
// traffic the most, 0 means it needs none.
func urgency(n *Node, t int64, target, maxPace float64) float64 {
	if maxPace <= 0 {
		return 0
	}
	return n.pace(t, target) / maxPace
}

func maxPace(nodes []*Node, t int64, target float64) float64 {
	top := 0.0
	for _, n := range nodes {
		if p := n.pace(t, target); p > top {
			top = p
		}
	}
	return top
}
func pickPace(nodes []*Node, t int64, skip int, target float64) int {
	bestI, bestP := -1, 0.0
	for i, n := range nodes {
		if i == skip || n.headroom(t) <= 0.02 {
			continue
		}
		if p := n.pace(t, target); p > bestP {
			bestI, bestP = i, p
		}
	}
	if bestI < 0 {
		return best(nodes, t, skip)
	}
	return bestI
}

func placePace(target float64) assignFunc {
	return func(s string, t int64, nodes []*Node, where map[string]int, _ map[string]int, _ *rng) (int, bool) {
		if _, exists := where[s]; !exists {
			return pickPace(nodes, t, -1, target), true
		}
		cur := where[s]
		n := pickPace(nodes, t, cur, target)
		return n, n >= 0 && n != cur
	}
}

func main() {
	var trace, nodesPath string
	var days int
	flag.StringVar(&trace, "trace", "tmp/trace.json", "recorded requests")
	flag.StringVar(&nodesPath, "nodes", "tmp/nodes.json", "node limits and state")
	flag.IntVar(&days, "days", 30, "horizon")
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

	nraw, err := os.ReadFile(nodesPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var specs []NodeSpec
	if err := json.Unmarshal(nraw, &specs); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	span := one[len(one)-1].T
	var reqs []Req
	for c := 0; float64(c)*span < float64(days)*86400; c++ {
		for _, q := range one {
			q.S = fmt.Sprintf("%s#%d", q.S, c)
			q.T += float64(c) * span
			reqs = append(reqs, q)
		}
	}
	sort.Slice(reqs, func(i, j int) bool { return reqs[i].T < reqs[j].T })

	fmt.Printf("%d requests over %.1f days\n\n", len(reqs), reqs[len(reqs)-1].T/86400)

	prob := func(stay, home, pressure float64) assignFunc {
		return func(sess string, t int64, nodes []*Node, where map[string]int, homeMap map[string]int, r *rng) (int, bool) {
			cur, exists := where[sess]
			if !exists {
				cur = 0
			}
			lh := nodes[cur].headroom(t)
			peer := (cur + 1 + int(r.next()%uint64(len(nodes)-1))) % len(nodes)
			ph := nodes[peer].headroom(t)
			if decision(lh, ph, homeMap[sess] == peer, homeMap[sess] == cur, stay, home, pressure, r.float()) {
				return peer, true
			}
			return cur, false
		}
	}

	run("single node", reqs, specs, func(s string, _ int64, _ []*Node, _ map[string]int, _ map[string]int, _ *rng) (int, bool) {
		return 0, false
	})
	run("spread at start", reqs, specs, func(s string, t int64, nodes []*Node, where map[string]int, _ map[string]int, _ *rng) (int, bool) {
		return best(nodes, t, -1), true
	})
	run("move to emptiest", reqs, specs, func(s string, t int64, nodes []*Node, where map[string]int, _ map[string]int, _ *rng) (int, bool) {
		cur := where[s]
		n := best(nodes, t, cur)
		if n >= 0 && nodes[n].headroom(t) > nodes[cur].headroom(t)+0.05 {
			return n, true
		}
		return cur, false
	})
	// The recommended rule: place new sessions on the emptiest node, keep them
	// there, and move only when the host actually refuses.
	run("spread + move on fail", reqs, specs, func(s string, t int64, nodes []*Node, where map[string]int, _ map[string]int, _ *rng) (int, bool) {
		if _, exists := where[s]; !exists {
			return best(nodes, t, -1), true
		}
		cur := where[s]
		n := best(nodes, t, cur)
		if n >= 0 && n != cur {
			return n, true
		}
		return cur, false
	})
	// Deadline-aware: prefer the account whose quota expires soonest relative
	// to how much is left.
	for _, target := range []float64{1.0, 0.90, 0.85, 0.80} {
		tgt := target
		label := fmt.Sprintf("pace to %.0f%%", tgt*100)
		run(label, reqs, specs, func(s string, t int64, nodes []*Node, where map[string]int, _ map[string]int, _ *rng) (int, bool) {
			if _, exists := where[s]; !exists {
				return pickPace(nodes, t, -1, tgt), true
			}
			cur := where[s]
			n := pickPace(nodes, t, cur, tgt)
			if n >= 0 && n != cur {
				return n, true
			}
			return cur, false
		})
	}

	// In-session jumps: a few long sessions rarely start, so balancing has to
	// happen while they run.
	for _, every := range []int64{1800, 3600, 7200, 28800} {
		ev := every
		label := fmt.Sprintf("active %.1fh", float64(ev)/3600)
		run(label, reqs, specs, func(s string, t int64, nodes []*Node, where map[string]int, _ map[string]int, _ *rng) (int, bool) {
			if _, exists := where[s]; !exists {
				return pickPace(nodes, t, -1, 0.90), true
			}
			cur := where[s]
			n := pickPace(nodes, t, cur, 0.90)
			if n >= 0 && n != cur {
				return n, true
			}
			return cur, false
		}, withActive(0.90, ev))
	}

	// The trick: move only when the context collapses, which is exactly when the
	// prompt cache is being rebuilt anyway.
	run("compaction-triggered", reqs, specs, placePace(0.90), withCompaction(0.90))

	// The same deadline pressure, but the jump itself stays probabilistic.
	run("prob-pace s.15 h.05 k2", reqs, specs, func(s string, t int64, nodes []*Node, where map[string]int, homeMap map[string]int, r *rng) (int, bool) {
		const tgt = 0.90
		cur, exists := where[s]
		if !exists {
			return pickPace(nodes, t, -1, tgt), true
		}
		mp := maxPace(nodes, t, tgt)
		sl := urgency(nodes[cur], t, tgt, mp)
		peer := (cur + 1 + int(r.next()%uint64(len(nodes)-1))) % len(nodes)
		sp := urgency(nodes[peer], t, tgt, mp)

		diff := sp - sl
		if homeMap[s] == peer {
			diff += 0.05
		}
		diff -= 0.15
		if diff <= 1e-9 {
			return cur, false
		}
		p := diff * 2
		if p > 0.85 {
			p = 0.85
		}
		if r.float() < p {
			return peer, true
		}
		return cur, false
	})
	run("prob .20/.10/3", reqs, specs, prob(0.20, 0.10, 3.0))
	run("prob .10/.05/4", reqs, specs, prob(0.10, 0.05, 4.0))
	run("prob 0/0/6", reqs, specs, prob(0.0, 0.0, 6.0))
}
