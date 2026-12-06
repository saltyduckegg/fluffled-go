package relay

import (
	"context"
	"strings"
	"testing"
)

// A canceled caller must not get a selection: selectNode reads the candidates,
// then sees the canceled context and returns without a "place selected" line.
// Without the guard the caller selects (and the move/keep paths remember it).
func TestSelectNodeCanceledReturnsNoSelection(t *testing.T) {
	buf := captureLog(t)
	h := &Hub{
		ID: "hub", KeyID: "hub", targetPct: 0.90,
		status:   hubStatus(0.10, 0.90),
		affinity: map[string]string{},
		cached:   map[string]statusEntry{},
		priority: []string{},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	const session = "ses_cancel_select_0011223344"
	p, ok := h.selectNode(ctx, "", session, "conv")
	if ok {
		t.Fatalf("selectNode returned %q on a canceled context; want no selection", p.Node)
	}
	log := buf.String()
	if strings.Contains(log, "place selected") {
		t.Fatalf("log = %q; a canceled caller logged a selection", log)
	}
	if !strings.Contains(log, "place candidate hub") {
		t.Fatalf("log = %q; want the candidate lines still logged", log)
	}
}
