package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/status"
)

// The background refresher fetches on its own ticker, with no placement asking
// for status, records a failure, and stops on context cancellation.
func TestStatusRefreshRunsWithoutPlacement(t *testing.T) {
	store := &status.Store{}
	var calls int32
	fetch := func(context.Context) (meter.Snapshot, error) {
		atomic.AddInt32(&calls, 1)
		return meter.Snapshot{Monthly: meter.Window{Percent: 10}, FetchedAt: time.Now()}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		runStatusRefresh(ctx, 10*time.Millisecond, fetch, store)
		close(done)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt32(&calls) < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the refresher did not stop on context cancellation")
	}
	if got := atomic.LoadInt32(&calls); got < 2 {
		t.Fatalf("fetches = %d; want at least 2 with no placement", got)
	}
	if _, ok := store.Get(); !ok {
		t.Fatal("a successful refresh did not store the snapshot")
	}
}

// A failed fetch is recorded and the next tick still tries; a later success
// makes the snapshot available again.
func TestStatusRefreshRetriesAfterFailure(t *testing.T) {
	store := &status.Store{}
	var calls int32
	fetch := func(context.Context) (meter.Snapshot, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return meter.Snapshot{}, errors.New("lookup upstream: i/o timeout")
		}
		return meter.Snapshot{Monthly: meter.Window{Percent: 10}, FetchedAt: time.Now()}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		runStatusRefresh(ctx, 10*time.Millisecond, fetch, store)
		close(done)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := store.Get(); ok {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the refresher did not stop on context cancellation")
	}
	if got := atomic.LoadInt32(&calls); got < 2 {
		t.Fatalf("fetches = %d; want a retry after the failure", got)
	}
	if _, ok := store.Get(); !ok {
		t.Fatal("the successful retry was not stored")
	}
}

// After a background failure a placement returns the stale snapshot at once
// instead of waiting on another fetch; the refresher owns the retry, and a
// later success makes the account fresh and selectable again.
func TestLocalStatusDoesNotBlockAfterRecentFailure(t *testing.T) {
	store := &status.Store{}
	store.Set(meter.Snapshot{
		Rolling:   meter.Window{Percent: 10},
		Weekly:    meter.Window{Percent: 20},
		Monthly:   meter.Window{Percent: 30, ResetsAt: time.Now().Add(24 * time.Hour)},
		FetchedAt: time.Now().Add(-time.Hour),
	})
	store.Fail(errors.New("lookup upstream: i/o timeout"))

	var calls int32
	fetch := func(context.Context) (meter.Snapshot, error) {
		atomic.AddInt32(&calls, 1)
		return meter.Snapshot{
			Rolling:   meter.Window{Percent: 10},
			Weekly:    meter.Window{Percent: 20},
			Monthly:   meter.Window{Percent: 30, ResetsAt: time.Now().Add(24 * time.Hour)},
			FetchedAt: time.Now(),
		}, nil
	}
	local := newLocalStatus(fetch, store, time.Minute, 30*time.Millisecond, func() bool { return true })

	start := time.Now()
	got, ok := local(context.Background())
	if !ok {
		t.Fatal("a stored snapshot must stay visible after a failure")
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("a placement blocked for %s on a recent failure", elapsed)
	}
	if !got.Stale {
		t.Fatal("the old snapshot was reported fresh")
	}
	if health.Usable(got, 0.02) {
		t.Fatal("a stale account was usable")
	}
	if n := atomic.LoadInt32(&calls); n != 0 {
		t.Fatalf("on-demand fetches = %d; want 0 within the refresh interval", n)
	}

	// After the refresh interval the on-demand path fetches again; success
	// restores freshness and selectability without a restart.
	time.Sleep(50 * time.Millisecond)
	got, ok = local(context.Background())
	if !ok {
		t.Fatal("the refreshed snapshot was not visible")
	}
	if got.Stale || !health.Usable(got, 0.02) {
		t.Fatalf("status after success = %+v; want fresh and usable", got)
	}
	if n := atomic.LoadInt32(&calls); n != 1 {
		t.Fatalf("on-demand fetches = %d; want 1 after the interval", n)
	}
}
