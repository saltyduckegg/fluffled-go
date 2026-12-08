package health

import (
	"testing"
	"time"
)

func status(pct float64, hoursLeft float64) Status {
	return Status{
		MonthlyPct: pct,
		ResetAt:    time.Now().Add(time.Duration(hoursLeft) * time.Hour),
		Headroom:   1 - pct,
		At:         time.Now(),
	}
}

func TestPaceIsQuotaOverTime(t *testing.T) {
	now := time.Now()
	s := Status{MonthlyPct: 0.5, ResetAt: now.Add(10 * 24 * time.Hour), Headroom: 0.5}
	// 0.9 - 0.5 = 0.4 over 10 days
	if got := Pace(s, 0.9, now); got < 0.0399 || got > 0.0401 {
		t.Fatalf("pace = %v, want 0.04", got)
	}
}

func TestPaceIsZeroPastTarget(t *testing.T) {
	now := time.Now()
	if got := Pace(Status{MonthlyPct: 0.95, ResetAt: now.Add(time.Hour)}, 0.9, now); got != 0 {
		t.Fatalf("pace = %v, want 0", got)
	}
}

func TestPaceRisesNearReset(t *testing.T) {
	now := time.Now()
	near := Pace(Status{MonthlyPct: 0.5, ResetAt: now.Add(24 * time.Hour)}, 0.9, now)
	far := Pace(Status{MonthlyPct: 0.5, ResetAt: now.Add(240 * time.Hour)}, 0.9, now)
	if near <= far {
		t.Fatalf("near %.3f should exceed far %.3f", near, far)
	}
}

func TestMoveIsMoreLikelyWhenPeerIsUrgent(t *testing.T) {
	p := DefaultPolicy()
	if ShouldMove(0.9, 0.1, false, true, p, 0) {
		t.Fatal("moved although the local node is the urgent one")
	}
	if !ShouldMove(0.05, 0.9, false, false, p, 0) {
		t.Fatal("did not move toward a much more urgent peer")
	}
}

func TestStayBonusBlocksSmallDifferences(t *testing.T) {
	p := DefaultPolicy()
	if ShouldMove(0.5, 0.55, false, false, p, 0) {
		t.Fatal("moved on a difference inside the stay bonus")
	}
}

func TestHomeBonusCounts(t *testing.T) {
	p := DefaultPolicy()
	// Same pace difference, peer is home vs peer is not. Pick a dice roll that
	// sits between the two probabilities.
	notHome := ShouldMove(0.5, 0.68, false, false, p, 0.25)
	home := ShouldMove(0.5, 0.68, true, false, p, 0.25)
	if notHome || !home {
		t.Fatalf("homeBonus had no effect: notHome=%v home=%v", notHome, home)
	}
}

func TestCacheExpires(t *testing.T) {
	c := NewCache(20 * time.Minute)
	now := time.Now()
	c.Put("a", Status{At: now})
	if _, ok := c.Get("a", now.Add(10*time.Minute)); !ok {
		t.Fatal("entry vanished inside the TTL")
	}
	if _, ok := c.Get("a", now.Add(21*time.Minute)); ok {
		t.Fatal("entry survived the TTL")
	}
}

// A stale snapshot or failed egress excludes an account even with headroom.
func TestUsableExcludesStaleAndEgressFailed(t *testing.T) {
	healthy := Status{Headroom: 0.90}
	if !Usable(healthy, 0.02) {
		t.Fatal("a healthy account is not usable")
	}
	stale := healthy
	stale.Stale = true
	if Usable(stale, 0.02) {
		t.Fatal("a stale account is usable")
	}
	failed := healthy
	failed.EgressFailed = true
	if Usable(failed, 0.02) {
		t.Fatal("an egress-failed account is usable")
	}
	if Usable(Status{Headroom: 0.01}, 0.02) {
		t.Fatal("an account without headroom is usable")
	}
}
