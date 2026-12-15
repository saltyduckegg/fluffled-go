package relay

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Out-of-order or repeated 429 events must not shorten an active OpenDesign
// block or let a delayed event resume recovery early; a newer 429 extends it,
// and a block after recovery starts fresh.
func TestOpenDesignBlockEventsMonotonic(t *testing.T) {
	_ = captureLog(t)
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	detected14 := base.Add(2 * time.Hour)
	now := detected14
	hub := newProviderTestHub(now, func() float64 { return 0 })
	hub.Now = func() time.Time { return now }

	hub.RecordOpenDesignBlock("laptop/open-design", detected14)
	wantUntil := detected14.Add(5 * time.Hour) // 19:00
	st := hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || !st[0].BlockedUntil.Equal(wantUntil) ||
		!st[0].NextProbeAt.Equal(wantUntil) || !st[0].LastBlockedAt.Equal(detected14) ||
		st[0].Revision != 1 || !st[0].UpdatedAt.Equal(detected14) {
		t.Fatalf("state after 14:00 block = %+v; want blocked until 19:00", st)
	}

	// A delayed event detected at 12:00 arrives after the 14:00 event. It must
	// be ignored without shortening the block or regressing the revision.
	now = base.Add(2*time.Hour + 5*time.Minute)
	hub.RecordOpenDesignBlock("laptop/open-design", base)
	st = hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || !st[0].BlockedUntil.Equal(wantUntil) ||
		!st[0].NextProbeAt.Equal(wantUntil) || !st[0].LastBlockedAt.Equal(detected14) ||
		st[0].Revision != 1 || !st[0].UpdatedAt.Equal(detected14) {
		t.Fatalf("state after delayed 12:00 event = %+v; want unchanged block until 19:00", st)
	}

	// A newer 429 at 14:30 extends the active block to 19:30.
	detected1430 := base.Add(2*time.Hour + 30*time.Minute)
	now = detected1430
	hub.RecordOpenDesignBlock("laptop/open-design", detected1430)
	wantUntil = detected1430.Add(5 * time.Hour) // 19:30
	st = hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || !st[0].BlockedUntil.Equal(wantUntil) ||
		!st[0].NextProbeAt.Equal(wantUntil) || !st[0].LastBlockedAt.Equal(detected1430) ||
		st[0].Revision != 2 || !st[0].UpdatedAt.Equal(detected1430) {
		t.Fatalf("state after newer 14:30 event = %+v; want extended block until 19:30", st)
	}

	// Successful recovery clears the block; a later 429 starts a fresh block.
	now = wantUntil
	claim, ok := hub.claimProbe("laptop/open-design", now)
	if !ok {
		t.Fatal("due account was not claimable for probe")
	}
	hub.applyProbeResult(claim, probeOutcome{OK: true, StatusCode: http.StatusOK}, now)
	st = hub.ProviderStateSnapshot()
	if len(st) != 1 || st[0].Blocked || !st[0].RecoveredAt.Equal(now) || !st[0].NextProbeAt.IsZero() {
		t.Fatalf("state after recovery = %+v; want recovered", st)
	}
	revAfterRecovery := st[0].Revision

	freshDetected := now.Add(time.Hour)
	now = freshDetected
	hub.RecordOpenDesignBlock("laptop/open-design", freshDetected)
	wantFresh := freshDetected.Add(5 * time.Hour)
	st = hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || !st[0].BlockedUntil.Equal(wantFresh) ||
		!st[0].NextProbeAt.Equal(wantFresh) || !st[0].LastBlockedAt.Equal(freshDetected) ||
		st[0].Revision != revAfterRecovery+1 {
		t.Fatalf("state after fresh block = %+v; want blocked until %s", st, wantFresh)
	}
}

// Merging a delayed older-event snapshot (even with a later UpdatedAt or a
// higher revision) must not shorten an active block, while a newer recovery
// revision still wins.
func TestOpenDesignMergePreservesActiveBlock(t *testing.T) {
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	detected14 := base.Add(2 * time.Hour)
	now := detected14.Add(5 * time.Minute)
	hub := newProviderTestHub(now, func() float64 { return 0 })
	hub.Now = func() time.Time { return now }
	hub.RecordOpenDesignBlock("laptop/open-design", detected14)
	wantUntil := detected14.Add(5 * time.Hour)

	delayed := openDesignAccountState{
		Account:       "laptop/open-design",
		Blocked:       true,
		BlockedUntil:  base.Add(5 * time.Hour), // 12:00 + 5h = 17:00
		NextProbeAt:   base.Add(5 * time.Hour),
		LastBlockedAt: base,
		Revision:      1,
		UpdatedAt:     now,
	}
	merged := hub.mergeProviderStates([]openDesignAccountState{delayed})
	if len(merged) != 1 || !merged[0].Blocked || !merged[0].BlockedUntil.Equal(wantUntil) ||
		!merged[0].NextProbeAt.Equal(wantUntil) || !merged[0].LastBlockedAt.Equal(detected14) ||
		merged[0].Revision != 1 {
		t.Fatalf("merged state with delayed same-revision snapshot = %+v; want block until 19:00 preserved", merged)
	}

	delayed.Revision = 5
	delayed.UpdatedAt = detected14.Add(time.Minute)
	merged = hub.mergeProviderStates([]openDesignAccountState{delayed})
	if len(merged) != 1 || !merged[0].Blocked || !merged[0].BlockedUntil.Equal(wantUntil) ||
		!merged[0].NextProbeAt.Equal(wantUntil) || !merged[0].LastBlockedAt.Equal(detected14) ||
		merged[0].Revision != 5 {
		t.Fatalf("merged state with delayed higher-revision snapshot = %+v; want block until 19:00 and revision 5 preserved", merged)
	}

	recovered := openDesignAccountState{
		Account:         "laptop/open-design",
		Blocked:         false,
		LastProbeResult: "success",
		LastProbeAt:     detected14.Add(5*time.Hour + 5*time.Minute),
		RecoveredAt:     detected14.Add(5*time.Hour + 5*time.Minute),
		Revision:        6,
		UpdatedAt:       detected14.Add(5*time.Hour + 5*time.Minute),
	}
	merged = hub.mergeProviderStates([]openDesignAccountState{recovered})
	if len(merged) != 1 || merged[0].Blocked || !merged[0].RecoveredAt.Equal(recovered.RecoveredAt) ||
		merged[0].Revision != 6 {
		t.Fatalf("merged state with newer recovery = %+v; want recovered revision 6", merged)
	}
}

// A peer sharing an older delayed-event snapshot must not shorten this hub's
// active block through the provider state sync endpoint.
func TestOpenDesignSyncDelayedSnapshotDoesNotShortenBlock(t *testing.T) {
	_ = captureLog(t)
	base := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	detected14 := base.Add(2 * time.Hour)
	now := detected14.Add(5 * time.Minute)
	hub := newProviderTestHub(now, func() float64 { return 0 })
	hub.Now = func() time.Time { return now }
	hub.RecordOpenDesignBlock("laptop/open-design", detected14)
	wantUntil := detected14.Add(5 * time.Hour)

	delayed := openDesignAccountState{
		Account:       "laptop/open-design",
		Blocked:       true,
		BlockedUntil:  base.Add(5 * time.Hour),
		NextProbeAt:   base.Add(5 * time.Hour),
		LastBlockedAt: base,
		Revision:      3,
		UpdatedAt:     now,
	}
	body, err := json.Marshal(providerStateEnvelope{States: []openDesignAccountState{delayed}})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/status?provider_state=1", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	hub.handleProviderStateSync(rec, req, "hub-b")
	if rec.Code != http.StatusOK {
		t.Fatalf("provider state sync status = %d", rec.Code)
	}
	var reply providerStateEnvelope
	if err := json.NewDecoder(rec.Body).Decode(&reply); err != nil {
		t.Fatalf("decode provider state reply: %v", err)
	}
	if len(reply.States) != 1 || !reply.States[0].Blocked ||
		!reply.States[0].BlockedUntil.Equal(wantUntil) ||
		!reply.States[0].NextProbeAt.Equal(wantUntil) ||
		!reply.States[0].LastBlockedAt.Equal(detected14) {
		t.Fatalf("sync reply = %+v; want active block until 19:00 preserved", reply.States)
	}
	st := hub.ProviderStateSnapshot()
	if len(st) != 1 || !st[0].Blocked || !st[0].BlockedUntil.Equal(wantUntil) ||
		!st[0].NextProbeAt.Equal(wantUntil) || !st[0].LastBlockedAt.Equal(detected14) {
		t.Fatalf("hub state after delayed sync = %+v; want active block until 19:00 preserved", st)
	}
}
