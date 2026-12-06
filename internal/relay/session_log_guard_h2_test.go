package relay

import (
	"context"
	"strings"
	"testing"
	"time"
)

// A canceled caller that finds a usable keep target gets no keep outcome line:
// serveTarget abandons the turn, so the line would report a placement nobody
// received. The keep target itself is unchanged.
func TestTargetPlacementForCanceledKeepIsSilent(t *testing.T) {
	buf := captureLog(t)
	h := &Hub{
		ID: "hub", KeyID: "hub", targetPct: 0.90,
		status:   hubStatus(0.10, 0.90),
		affinity: map[string]string{"ses_cancel_keep_0011223344": "node-c"},
		cached:   map[string]statusEntry{"node-c": {s: statusAt(0.10, 0.90), at: time.Now()}},
		priority: []string{"node-c"},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	const session = "ses_cancel_keep_0011223344"
	p, ok := h.targetPlacementFor(ctx, placementKey(session, session, false), session, session, "")
	if !ok || p.Node != "node-c" {
		t.Fatalf("targetPlacementFor = %q, %v; want the keep target unchanged", p.Node, ok)
	}
	if strings.Contains(buf.String(), "place kept") {
		t.Fatalf("log = %q; a canceled caller logged a keep it did not receive", buf.String())
	}
}
