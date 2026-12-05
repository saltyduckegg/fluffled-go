// Package meter tracks how much of each upstream allowance window a key has used.
//
// The upstream meters usage over three windows: a rolling five hours (20% of
// the monthly allowance), a week (50%) and the paid month (100%). The binding
// limit is whichever is closest to full, so headroom is the minimum across the
// three.
package meter

import "time"

type Window struct {
	Status   string    `json:"status"`
	Percent  int       `json:"percent"`
	ResetsAt time.Time `json:"resetsAt"`
}

type Snapshot struct {
	Rolling   Window    `json:"rolling"`
	Weekly    Window    `json:"weekly"`
	Monthly   Window    `json:"monthly"`
	FetchedAt time.Time `json:"fetchedAt"`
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
