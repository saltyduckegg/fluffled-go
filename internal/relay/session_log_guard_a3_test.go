package relay

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// A skipped candidate that is draining or unusable is logged with its own
// reason and usable flag, not as a usable candidate. Without this assertion a
// line that hard-codes usable=true for every candidate still passes.
func TestCandidateLinesCarrySkipReasons(t *testing.T) {
	buf := captureLog(t)
	now := time.Now()
	h := &Hub{
		ID:        "hub",
		KeyID:     "hub",
		targetPct: 0.90,
		status:    hubStatus(0.50, 0.50),
		affinity:  map[string]string{},
		cached: map[string]statusEntry{
			"drain": {s: health.Status{MonthlyPct: 0.10, ResetAt: now.Add(24 * time.Hour), Headroom: 0.90}, draining: true, at: now},
			"full":  {s: health.Status{MonthlyPct: 0.10, ResetAt: now.Add(24 * time.Hour), Headroom: 0.01}, at: now},
			"ok":    {s: health.Status{MonthlyPct: 0.40, ResetAt: now.Add(24 * time.Hour), Headroom: 0.90}, at: now},
		},
		priority: []string{"drain", "full", "ok"},
	}

	const session = "ses_reason_0011223344"
	got, ok := h.bestNodeExcept(context.Background(), "", session, "conv")
	if !ok || got != "ok" {
		t.Fatalf("placement = %q, %v; want ok", got, ok)
	}
	log := buf.String()
	for _, want := range []string{
		"place candidate drain month=10% reset=",
		"session=" + session + " conversation=conv reason=draining",
		"place candidate full month=10% reset=",
		"usable=false session=" + session + " conversation=conv reason=unusable",
		"place selected ok",
	} {
		if !strings.Contains(log, want) {
			t.Fatalf("log = %q; missing %q", log, want)
		}
	}
}
