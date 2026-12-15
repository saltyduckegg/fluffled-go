package relay

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// A non-OpenDesign provider without its own usage snapshot uses its own
// provider status, not another provider's node-level snapshot, staleness,
// headroom or monthly usage. It stays selectable at the floor weight and does
// not turn a pool with a usable no-snapshot account into a false refusal.
func TestNoSnapshotProviderUsesOwnStatusAndNeutralWeight(t *testing.T) {
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	reset := now.Add(10 * 24 * time.Hour).UTC().Format(time.RFC3339)
	noSnapshot := `{"name":"backup-go","usable":true,"ok":false,"fresh":false,"headroom":0,"windows":{"monthly":{"percent":0,"resetsAt":"0001-01-01T00:00:00Z"}}}`

	cases := []struct {
		name        string
		nodeStatus  health.Status
		nodeStale   bool
		primaryJSON string
	}{
		{
			name:        "healthy top-level",
			nodeStatus:  health.Status{MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.80, At: now},
			primaryJSON: `{"name":"opencode-go","usable":true,"ok":true,"headroom":0.80,"fresh":true,"reason":"","windows":{"monthly":{"percent":5,"resetsAt":"` + reset + `"}}}`,
		},
		{
			name:        "exhausted top-level",
			nodeStatus:  health.Status{MonthlyPct: 0.99, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.01, At: now},
			primaryJSON: `{"name":"opencode-go","usable":false,"ok":true,"headroom":0.01,"fresh":true,"reason":"weekly_full","windows":{"monthly":{"percent":99,"resetsAt":"` + reset + `"}}}`,
		},
		{
			name:        "stale top-level",
			nodeStatus:  health.Status{MonthlyPct: 0.05, ResetAt: now.Add(20 * 24 * time.Hour), Headroom: 0.80, Stale: true, At: now},
			nodeStale:   true,
			primaryJSON: `{"name":"opencode-go","usable":true,"ok":true,"headroom":0.80,"fresh":false,"reason":"","windows":{"monthly":{"percent":5,"resetsAt":"` + reset + `"}}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := captureLog(t)
			raw := `[` + tc.primaryJSON + `,` + noSnapshot + `]`
			entry := statusEntry{
				s: tc.nodeStatus, key: "laptop", role: config.KindNode, serveLocal: true,
				stale: tc.nodeStale, at: time.Now(), providers: decodeProviderStatuses(json.RawMessage(raw)),
			}
			h := newProviderTestHub(now, func() float64 { return 0.999 })
			h.priority = []string{"laptop"}
			h.status = func(context.Context) (health.Status, bool) { return health.Status{}, false }

			accts := h.accountsForEntry("laptop", entry, now, false)
			var backup, primary *hubAccount
			for i := range accts {
				switch accts[i].Provider {
				case "backup-go":
					backup = &accts[i]
				case "opencode-go":
					primary = &accts[i]
				}
			}
			if backup == nil || primary == nil {
				t.Fatalf("provider accounts missing: %+v", accts)
			}
			if !backup.Usable || backup.Reason != "" {
				t.Fatalf("no-snapshot backup-go = usable=%v reason=%q; want usable with own status", backup.Usable, backup.Reason)
			}
			if !backup.usageUnknown {
				t.Fatalf("no-snapshot backup-go was treated as having known usage")
			}
			if backup.Status.Headroom != 0 || backup.Status.MonthlyPct != 0 || backup.Status.Stale ||
				!backup.Entry.s.ResetAt.IsZero() || backup.Entry.stale {
				t.Fatalf("no-snapshot backup-go inherited node-level usage: status=%+v entry.stale=%v", backup.Status, backup.Entry.stale)
			}

			h.cached["laptop"] = entry
			// Provider hint still targets the no-snapshot account.
			looked, _, ok := h.lookupAccount(context.Background(), "laptop", "backup-go")
			if !ok || !looked.Usable || looked.Reason != "" {
				t.Fatalf("lookupAccount(laptop, backup-go) = %+v ok=%v; want usable", looked, ok)
			}
			if cached := h.cachedAccountPace("laptop/backup-go"); cached >= 0 {
				t.Fatalf("cachedAccountPace(laptop/backup-go) = %v; want unknown (-1)", cached)
			}

			var selected placement
			switch tc.name {
			case "healthy top-level":
				if !primary.Usable || primary.Status.Headroom != 0.80 || primary.Status.MonthlyPct != 0.05 {
					t.Fatalf("healthy opencode-go = %+v; want own healthy snapshot", primary)
				}
				h.Rnd = func() float64 { return 0 }
				p, ok := h.selectNode(context.Background(), "", "sess-r5-healthy", "conv-r5-healthy")
				if !ok || p.Account != "laptop/opencode-go" {
					t.Fatalf("healthy selection = %+v ok=%v; want opencode-go at the heavier known-pace weight", p, ok)
				}
				if !strings.Contains(buf.String(), "selected laptop/opencode-go month=5%") ||
					!strings.Contains(buf.String(), "reason=weighted pace ") {
					t.Fatalf("known provider metrics missing from logs: %q", buf.String())
				}
				h.Rnd = func() float64 { return 0.999 }
				p, ok = h.selectNode(context.Background(), "", "sess-r5-backup", "conv-r5-backup")
				if !ok || p.Account != "laptop/backup-go" || p.Provider != "backup-go" {
					t.Fatalf("healthy selection with high draw = %+v ok=%v; want backup-go", p, ok)
				}
				if p.Weight != placementWeightFloor {
					t.Fatalf("no-snapshot backup-go weight = %v; want floor %v (not opencode-go headroom weight)", p.Weight, placementWeightFloor)
				}
				selected = p
			default:
				if primary.Usable {
					t.Fatalf("%s: opencode-go unexpectedly usable: %+v", tc.name, primary)
				}
				// backup-go is the only usable account; placement must select it
				// instead of refusing with pool-full 429 or stale 503.
				p, ok := h.selectNode(context.Background(), "", "sess-r5-only", "conv-r5-only")
				if !ok || p.Account != "laptop/backup-go" || p.Provider != "backup-go" {
					t.Fatalf("%s selection = %+v ok=%v; want backup-go", tc.name, p, ok)
				}
				if tc.name == "exhausted top-level" && (p.SawStale || p.SawEgress) {
					t.Fatalf("%s selection marked refusal stale=%v egress=%v", tc.name, p.SawStale, p.SawEgress)
				}
				selected = p
			}

			if !selected.UsageUnknown || selected.Pace >= 0 {
				t.Fatalf("backup-go selection = %+v; want unknown usage and no pace", selected)
			}
			logs := buf.String()
			for _, bad := range []string{"backup-go month=0%", "reset=0001-01-01", "pace=4.5000", "weighted pace 4.5000"} {
				if strings.Contains(logs, bad) {
					t.Fatalf("logs contain fabricated no-snapshot metric %q: %q", bad, logs)
				}
			}
			if !strings.Contains(logs, "laptop/backup-go month=unknown reset=unknown pace=unknown headroom=unknown") {
				t.Fatalf("logs missing unknown metrics for no-snapshot account: %q", logs)
			}
			if !strings.Contains(logs, "reason=unknown usage floor weight=0.0010") {
				t.Fatalf("logs missing unknown-usage selection reason: %q", logs)
			}

			summary := h.placementSummaryFor(placementKindFirst, selected, "")
			if summary.Selected.Month != nil || summary.Selected.Reset != nil ||
				summary.Selected.Pace != nil || summary.Selected.Headroom != nil {
				t.Fatalf("summary selected = %+v; fabricated metrics for no-snapshot account", summary.Selected)
			}
			if summary.Selected.Usable == nil || !*summary.Selected.Usable || summary.Selected.Provider != "backup-go" {
				t.Fatalf("summary selected = %+v; want usable backup-go provider", summary.Selected)
			}
			for _, c := range summary.Candidates {
				switch c.ID {
				case "laptop/backup-go":
					if c.Month != nil || c.Reset != nil || c.Pace != nil || c.Headroom != nil {
						t.Fatalf("candidate = %+v; fabricated metrics for no-snapshot account", c)
					}
					if c.Usable == nil || !*c.Usable {
						t.Fatalf("candidate = %+v; want usable no-snapshot account", c)
					}
				case "laptop/opencode-go":
					if c.Month == nil || c.Reset == nil || c.Pace == nil || c.Headroom == nil {
						t.Fatalf("candidate = %+v; known provider metrics missing", c)
					}
				}
			}
			line := summary.line()
			if strings.Contains(line, "reset=0001-01-01") || strings.Contains(line, "pace=4.5") ||
				strings.Contains(line, "month=0%") {
				t.Fatalf("summary line = %q; fabricated metrics for no-snapshot account", line)
			}
			encoded := summary.encode()
			if strings.Contains(encoded, `"reset":"0001-01-01"`) || strings.Contains(encoded, `"pace":4.5`) {
				t.Fatalf("summary JSON = %s; fabricated metrics for no-snapshot account", encoded)
			}
			ps := h.PlacementStatus()
			if ps == nil || strings.Contains(ps.Reason, "weighted pace") ||
				strings.Contains(ps.Reason, "4.5000") ||
				!strings.Contains(ps.Reason, "unknown usage floor weight=0.0010") {
				t.Fatalf("placement status = %+v; want unknown-usage floor reason without fabricated pace", ps)
			}
		})
	}
}
