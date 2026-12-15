package edge

import (
	"net/http"
	"testing"
	"time"
)

// A delayed older 429 must not shorten the edge's active block or regress its
// detection time; a newer 429 extends it and still advances the block
// generation, a repeated 429 advances the generation without shortening, and a
// block after recovery starts fresh.
func TestEdgeOpenDesignBlockEventsMonotonic(t *testing.T) {
	_ = captureLogs(t)
	p1 := newFakeUpstream(t, http.StatusOK, `{"provider":"open-design"}`)
	p2 := newFakeUpstream(t, http.StatusOK, `{"provider":"opencode-go"}`)
	e := newMultiProviderEdge(t, p1.srv.URL, p2.srv.URL, multiEdgeOptions{})
	p := e.providers[0]

	snapshot := func() (blocked bool, until, next, last time.Time, gen uint64) {
		t.Helper()
		e.provMu.Lock()
		defer e.provMu.Unlock()
		return p.odBlocked, p.odBlockedUntil, p.odNextProbeAt, p.odLastBlockedAt, p.odBlockGen
	}

	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	detected14 := base.Add(2 * time.Hour)
	until := e.markOpenDesignBlocked(p, detected14)
	wantUntil := detected14.Add(5 * time.Hour)
	blocked, blockedUntil, next, last, gen := snapshot()
	if !blocked || !until.Equal(wantUntil) || !blockedUntil.Equal(wantUntil) ||
		!next.Equal(wantUntil) || !last.Equal(detected14) || gen == 0 {
		t.Fatalf("state after 14:00 block = blocked:%v until:%s:%s next:%s last:%s gen:%d; want until %s",
			blocked, until, blockedUntil, next, last, gen, wantUntil)
	}

	// Delayed 12:00 event arrives while the 14:00 block is active.
	until = e.markOpenDesignBlocked(p, base)
	blocked, blockedUntil, next, last, genAfterDelayed := snapshot()
	if !blocked || !until.Equal(wantUntil) || !blockedUntil.Equal(wantUntil) ||
		!next.Equal(wantUntil) || !last.Equal(detected14) || genAfterDelayed != gen {
		t.Fatalf("state after delayed 12:00 event = blocked:%v until:%s:%s next:%s last:%s gen:%d; want unchanged gen %d and until %s",
			blocked, until, blockedUntil, next, last, genAfterDelayed, gen, wantUntil)
	}

	// Newer 14:30 event extends the block and advances the generation.
	detected1430 := base.Add(2*time.Hour + 30*time.Minute)
	until = e.markOpenDesignBlocked(p, detected1430)
	wantUntil = detected1430.Add(5 * time.Hour)
	blocked, blockedUntil, next, last, genAfterNewer := snapshot()
	if !blocked || !until.Equal(wantUntil) || !blockedUntil.Equal(wantUntil) ||
		!next.Equal(wantUntil) || !last.Equal(detected1430) || genAfterNewer <= genAfterDelayed {
		t.Fatalf("state after newer 14:30 event = blocked:%v until:%s:%s next:%s last:%s gen:%d; want until %s gen>%d",
			blocked, until, blockedUntil, next, last, genAfterNewer, wantUntil, genAfterDelayed)
	}

	// Repeated 429 at the same detection time keeps the deadline and last
	// blocked time but advances the generation so an in-flight probe is stale.
	until = e.markOpenDesignBlocked(p, detected1430)
	blocked, blockedUntil, next, last, genAfterRepeat := snapshot()
	if !blocked || !until.Equal(wantUntil) || !blockedUntil.Equal(wantUntil) ||
		!next.Equal(wantUntil) || !last.Equal(detected1430) || genAfterRepeat <= genAfterNewer {
		t.Fatalf("state after repeated 14:30 event = blocked:%v until:%s:%s next:%s last:%s gen:%d; want unchanged until %s gen>%d",
			blocked, until, blockedUntil, next, last, genAfterRepeat, wantUntil, genAfterNewer)
	}

	// Current-generation successful probe recovers; a later 429 starts fresh.
	recoveredAt := wantUntil
	e.applyProbeResult("open-design", genAfterRepeat, ProbeResult{
		Provider: "open-design", OK: true, StatusCode: http.StatusOK, At: recoveredAt,
	})
	blocked, blockedUntil, next, last, genAfterRecovery := snapshot()
	if blocked || !blockedUntil.IsZero() || !next.IsZero() || !p.odRecoveredAt.Equal(recoveredAt) {
		t.Fatalf("state after recovery = blocked:%v until:%s next:%s recovered:%s; want recovered",
			blocked, blockedUntil, next, p.odRecoveredAt)
	}
	_ = last

	freshDetected := recoveredAt.Add(time.Hour)
	until = e.markOpenDesignBlocked(p, freshDetected)
	wantFresh := freshDetected.Add(5 * time.Hour)
	blocked, blockedUntil, next, last, genAfterFresh := snapshot()
	if !blocked || !until.Equal(wantFresh) || !blockedUntil.Equal(wantFresh) ||
		!next.Equal(wantFresh) || !last.Equal(freshDetected) || genAfterFresh <= genAfterRecovery {
		t.Fatalf("state after fresh block = blocked:%v until:%s:%s next:%s last:%s gen:%d; want until %s gen>%d",
			blocked, until, blockedUntil, next, last, genAfterFresh, wantFresh, genAfterRecovery)
	}
}
