package egress

import (
	"sync"
	"testing"
	"time"
)

func TestTrackerCooldownTransitions(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	tr := New(3, 60*time.Second)
	tr.Now = func() time.Time { return now }

	if !tr.ServeLocal() {
		t.Fatal("a fresh tracker is not usable")
	}
	tr.Failure()
	tr.Failure()
	if !tr.ServeLocal() {
		t.Fatal("two failures before the threshold started a cooldown")
	}
	if s := tr.Snapshot(); !s.OK || s.ConsecutiveFailures != 2 || s.Cooling {
		t.Fatalf("snapshot after two failures = %+v", s)
	}

	tr.Failure()
	if tr.ServeLocal() {
		t.Fatal("the threshold failure did not start a cooldown")
	}
	s := tr.Snapshot()
	if s.OK || !s.Cooling || s.ConsecutiveFailures != 3 {
		t.Fatalf("snapshot while cooling = %+v", s)
	}
	if !s.CooldownUntil.Equal(now.Add(60 * time.Second)) {
		t.Fatalf("cooldown until %v; want %v", s.CooldownUntil, now.Add(60*time.Second))
	}
	if !s.LastFailureAt.Equal(now) {
		t.Fatalf("last failure = %v; want %v", s.LastFailureAt, now)
	}

	now = now.Add(59 * time.Second)
	if tr.ServeLocal() {
		t.Fatal("the account recovered before the cooldown expired")
	}

	now = now.Add(time.Second)
	if !tr.ServeLocal() {
		t.Fatal("cooldown expiry did not allow the half-open attempt")
	}
	if s := tr.Snapshot(); s.Cooling {
		t.Fatalf("snapshot after cooldown expiry = %+v; want not cooling", s)
	}

	// A failure on the half-open attempt re-enters the cooldown.
	tr.Failure()
	if tr.ServeLocal() {
		t.Fatal("a half-open failure did not re-enter the cooldown")
	}
	if !tr.Snapshot().Cooling {
		t.Fatal("snapshot did not report the re-entered cooldown")
	}

	now = now.Add(60 * time.Second)
	if !tr.ServeLocal() {
		t.Fatal("the second cooldown did not expire")
	}
	tr.Success()
	s = tr.Snapshot()
	if !s.OK || s.Cooling || s.ConsecutiveFailures != 0 {
		t.Fatalf("snapshot after success = %+v", s)
	}
	if !s.LastSuccessAt.Equal(now) {
		t.Fatalf("last success = %v; want %v", s.LastSuccessAt, now)
	}
	if !s.LastFailureAt.Equal(now.Add(-60 * time.Second)) {
		t.Fatalf("last failure was cleared by a success: %v", s.LastFailureAt)
	}

	// One failure after a success does not cool an account down.
	tr.Failure()
	if !tr.ServeLocal() {
		t.Fatal("one failure after success made the account unusable")
	}
}

func TestTrackerDefaults(t *testing.T) {
	tr := New(0, 0)
	for i := 0; i < DefaultThreshold; i++ {
		if !tr.ServeLocal() && i < DefaultThreshold-1 {
			t.Fatalf("default tracker cooled after %d failures", i+1)
		}
		tr.Failure()
	}
	if tr.ServeLocal() {
		t.Fatal("default tracker did not cool down at the default threshold")
	}
}

func TestNilTrackerIsHealthy(t *testing.T) {
	var tr *Tracker
	if !tr.ServeLocal() {
		t.Fatal("a nil tracker is not usable")
	}
	if s := tr.Snapshot(); !s.OK || s.Cooling {
		t.Fatalf("nil snapshot = %+v", s)
	}
}

// The tracker is shared by the edge, the refresher and /status. Parallel
// readers and writers must not panic or observe an inconsistent final state.
func TestTrackerIsSafeUnderConcurrentUse(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	tr := New(3, time.Minute)
	tr.Now = func() time.Time { return now }

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			tr.Failure()
		}()
		go func() {
			defer wg.Done()
			_ = tr.ServeLocal()
		}()
		go func() {
			defer wg.Done()
			s := tr.Snapshot()
			if s.ConsecutiveFailures < 0 {
				t.Errorf("negative failures: %+v", s)
			}
		}()
	}
	wg.Wait()

	// A success after the parallel phase clears the run and the cooldown.
	tr.Success()
	s := tr.Snapshot()
	if !s.OK || s.Cooling || s.ConsecutiveFailures != 0 {
		t.Fatalf("after success = %+v; want healthy and cleared", s)
	}
	if s.LastSuccessAt.IsZero() {
		t.Fatal("the concurrent run lost the success timestamp")
	}
}
