package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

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
