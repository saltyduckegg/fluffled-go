package relay

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// Placement kinds carried in a placement summary. A hub reports what kind of
// placement it made so the entry node can tell a first placement from a move.
const (
	placementKindFirst    = "first"
	placementKindLocal    = "local"
	placementKindMove     = "move"
	placementKindFallback = "fallback"
)

// placementNode is one account in a placement summary. The metric pointers are
// nil when the hub had no status for the account, so a candidate with no
// metrics is never rendered with fabricated zeros.
type placementNode struct {
	ID       string   `json:"id"`
	Provider string   `json:"provider,omitempty"`
	Hint     string   `json:"hint,omitempty"`
	Month    *int     `json:"month,omitempty"`
	Reset    *string  `json:"reset,omitempty"`
	Pace     *float64 `json:"pace,omitempty"`
	Headroom *float64 `json:"headroom,omitempty"`
	Usable   *bool    `json:"usable,omitempty"`
	Reason   string   `json:"reason,omitempty"`
}

// placementSummary is the owner hub's placement result, carried to the entry
// node in an internal response header and printed there as one router: place
// line. It holds only fields the hub already read for its own placement.
type placementSummary struct {
	Owner      string          `json:"owner"`
	Kind       string          `json:"kind"`
	Candidates []placementNode `json:"candidates,omitempty"`
	Selected   placementNode   `json:"selected"`
	Reason     string          `json:"reason"`
	Old        string          `json:"old,omitempty"`
	New        string          `json:"new,omitempty"`
	OldPace    *float64        `json:"oldPace,omitempty"`
	NewPace    *float64        `json:"newPace,omitempty"`
	MoveReason string          `json:"moveReason,omitempty"`
}

// placementNodeMetrics builds a candidate from a status the hub already read.
func placementNodeMetrics(name string, e statusEntry, pace float64, reason string) placementNode {
	month := int(math.Round(e.s.MonthlyPct * 100))
	reset := e.s.ResetAt.Format("2006-01-02")
	headroom := e.s.Headroom
	usable := health.Usable(e.s, 0.02)
	n := placementNode{
		ID:       name,
		Month:    &month,
		Reset:    &reset,
		Pace:     &pace,
		Headroom: &headroom,
		Usable:   &usable,
		Reason:   reason,
	}
	return n
}

// placementMetricsLog renders the metric columns of a placement log line. An
// account with unknown usage is printed as unknown rather than with the zero
// values of an empty status.
func placementMetricsLog(e statusEntry, pace float64, usageUnknown bool) string {
	if usageUnknown {
		return "month=unknown reset=unknown pace=unknown headroom=unknown"
	}
	return fmt.Sprintf("month=%.0f%% reset=%s pace=%.4f headroom=%.2f",
		e.s.MonthlyPct*100, e.s.ResetAt.Format("2006-01-02"), pace, e.s.Headroom)
}

// selectionReason renders the weighted selection reason. A no-snapshot
// account has unknown pace and draws at the neutral floor weight.
func selectionReason(usageUnknown bool, pace, weight, share float64, suffix string) string {
	if usageUnknown {
		return fmt.Sprintf("unknown usage floor weight=%.4f share=%.0f%%%s", weight, share*100, suffix)
	}
	return fmt.Sprintf("weighted pace %.4f weight=%.4f share=%.0f%%%s", pace, weight, share*100, suffix)
}

func (n placementNode) String() string {
	if n.Month == nil || n.Reset == nil || n.Pace == nil || n.Headroom == nil {
		out := n.ID
		if n.Provider != "" {
			out += " provider=" + n.Provider + " hint=" + n.Hint
		}
		if n.Reason != "" {
			out += " reason=" + n.Reason
		}
		return out
	}
	out := fmt.Sprintf("%s month=%d%% reset=%s pace=%.4f headroom=%.2f usable=%t",
		n.ID, *n.Month, *n.Reset, *n.Pace, *n.Headroom, *n.Usable)
	if n.Provider != "" {
		out += " provider=" + n.Provider + " hint=" + n.Hint
	}
	if n.Reason != "" {
		out += " reason=" + n.Reason
	}
	return out
}

func isMoveKind(kind string) bool {
	return kind == placementKindMove || kind == placementKindFallback
}

func displayName(name, fallback string) string {
	if name == "" || name == "unknown" {
		if fallback != "" {
			return fallback
		}
		return "unknown"
	}
	return name
}

func pacePtr(p *float64) string {
	if p == nil || *p < 0 {
		return "unknown"
	}
	return fmt.Sprintf("%.4f", *p)
}

// line renders the summary as the single greppable router: place line body.
// The caller prefixes it with router: place and the session fields.
func (s placementSummary) line() string {
	var b strings.Builder
	b.WriteString("owner=")
	b.WriteString(s.Owner)
	if isMoveKind(s.Kind) {
		b.WriteString(" move ")
		b.WriteString(displayName(s.Old, "unknown"))
		b.WriteString(" -> ")
		b.WriteString(displayName(s.New, s.Selected.ID))
		b.WriteString(" old_pace=")
		b.WriteString(pacePtr(s.OldPace))
		b.WriteString(" new_pace=")
		b.WriteString(pacePtr(s.NewPace))
		b.WriteString(" reason=")
		b.WriteString(s.MoveReason)
		b.WriteString(";")
	}
	b.WriteString(" candidates=[")
	for i, c := range s.Candidates {
		if i > 0 {
			b.WriteString("; ")
		}
		b.WriteString(c.String())
	}
	b.WriteString("] selected=")
	b.WriteString(s.Selected.String())
	b.WriteString(" reason=")
	b.WriteString(s.Reason)
	return b.String()
}

// encode renders the summary for the internal response header. The value is a
// compact JSON object with no newline; the entry is its only reader.
func (s placementSummary) encode() string {
	b, err := json.Marshal(s)
	if err != nil {
		return ""
	}
	return string(b)
}

// decodePlacement reads a placement summary from the internal response header.
func decodePlacement(raw string) (placementSummary, bool) {
	if raw == "" {
		return placementSummary{}, false
	}
	var s placementSummary
	if err := json.Unmarshal([]byte(raw), &s); err != nil {
		return placementSummary{}, false
	}
	if s.Owner == "" || s.Kind == "" {
		return placementSummary{}, false
	}
	return s, true
}
