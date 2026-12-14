// Package meter tracks how much of each upstream allowance window a key has used.
//
// The upstream meters usage over three windows: a rolling five hours (20% of
// the monthly allowance), a week (50%) and the paid month (100%). The binding
// limit is whichever is closest to full, so headroom is the minimum across the
// three.
package meter

import (
	"strings"
	"time"
)

type Window struct {
	Status   string    `json:"status"`
	Percent  int       `json:"percent"`
	ResetsAt time.Time `json:"resetsAt"`
	// Remaining is an optional remaining allowance reported by some usage
	// endpoints. Nil means the endpoint did not report one.
	Remaining *float64 `json:"remaining,omitempty"`
}

// Exhausted reports whether a window has no allowance left: its percent is
// 100 or more, its status says exhausted/depleted/full, or a reported
// remaining amount is zero or less.
func (w Window) Exhausted() bool {
	if w.Percent >= 100 {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(w.Status)) {
	case "exhausted", "depleted", "full", "empty", "used_up", "used-up", "no_remaining",
		"no-remaining", "limit_reached", "limit-reached", "out_of_quota", "out-of-quota":
		return true
	}
	if w.Remaining != nil && *w.Remaining <= 0 {
		return true
	}
	return false
}

type Snapshot struct {
	Rolling   Window    `json:"rolling"`
	Weekly    Window    `json:"weekly"`
	Monthly   Window    `json:"monthly"`
	FetchedAt time.Time `json:"fetchedAt"`
}

// WeeklyFull reports whether the weekly window is exhausted. A snapshot
// without a weekly field (zero Window) is not full.
func (s Snapshot) WeeklyFull() bool {
	return s.Weekly.Exhausted()
}

// Headroom is how much of the tightest window is left, from 0 to 1.
func (s Snapshot) Headroom() float64 {
	h := 1.0
	for _, w := range []Window{s.Rolling, s.Weekly, s.Monthly} {
		r := 1 - float64(w.Percent)/100
		if r < 0 {
			r = 0
		}
		if r < h {
			h = r
		}
	}
	return h
}

// Binding names the window with the least headroom.
func (s Snapshot) Binding() string {
	name := "rolling"
	least := s.Rolling.Percent
	if s.Weekly.Percent > least {
		name, least = "weekly", s.Weekly.Percent
	}
	if s.Monthly.Percent > least {
		name = "monthly"
	}
	return name
}
