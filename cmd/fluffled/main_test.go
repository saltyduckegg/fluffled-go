package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/compact"
	"github.com/saltyduckegg/fluffled-go/internal/config"
	"github.com/saltyduckegg/fluffled-go/internal/health"
	"github.com/saltyduckegg/fluffled-go/internal/meter"
	"github.com/saltyduckegg/fluffled-go/internal/status"
)

// The Go fallback is bound to the configured opencode-go provider, not the
// first/primary provider, and a hub without an opencode-go provider disables it
// instead of borrowing another provider's route or key.
func TestGoFallbackBindsToOpencodeProvider(t *testing.T) {
	dir := t.TempDir()
	mmKey := filepath.Join(dir, "minimax.txt")
	goKey := filepath.Join(dir, "opencode-go.key")
	if err := os.WriteFile(mmKey, []byte("mm-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(goKey, []byte("go-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var mmAuth []string
	mm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mmAuth = append(mmAuth, r.Header.Get("Authorization"))
		http.Error(w, "compact down", http.StatusInternalServerError)
	}))
	defer mm.Close()
	var goAuth, goSession, goModel, goPath string
	var goCalls int
	goSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		goCalls++
		goAuth = r.Header.Get("Authorization")
		goSession = r.Header.Get("X-Opencode-Session")
		goPath = r.URL.Path
		if goSession == "" {
			http.Error(w, `{"type":"error","error":{"type":"MissingSessionID"}}`, http.StatusBadRequest)
			return
		}
		var v struct {
			Model string `json:"model"`
		}
		_ = json.NewDecoder(r.Body).Decode(&v)
		goModel = v.Model
		fmt.Fprint(w, `{"choices":[{"finish_reason":"stop","message":{"content":"GO SUMMARY"}}]}`)
	}))
	defer goSrv.Close()

	writeCfg := func(t *testing.T, name, providers string) string {
		t.Helper()
		body := `{
			"id": "hub-a", "role": "hub", "listen": "127.0.0.1:0", "forward_listen": "0.0.0.0:0",
			"session_salt": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
			"providers": [` + providers + `],
			"compact": {
				"providers": [{"name":"minimax","base":"` + mm.URL + `/v1","model":"DeepSeek-Flash","key_file":"` + esc(mmKey) + `","quota_floor":0}],
				"go_fallback": {"enabled": true}
			}
		}`
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	miniEntry := `{"name":"minimax","base_url":"` + mm.URL + `","session_header":"X-Opencode-Session","auth_header":"Authorization","auth_scheme":"Bearer","key_file":"` + esc(mmKey) + `","model":"DeepSeek-Flash"}`
	goEntry := `{"name":"opencode-go","base_url":"` + goSrv.URL + `","path_prefix":"/inference/go/openai","session_header":"X-Opencode-Session","auth_header":"Authorization","auth_scheme":"Bearer","key_file":"` + esc(goKey) + `"}`
	odKey := filepath.Join(dir, "open-design.key")
	if err := os.WriteFile(odKey, []byte("od-key\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	odEntry := `{"name":"open-design","base_url":"https://amr-link.open-design.ai","session_header":"X-Opencode-Session","auth_header":"Authorization","auth_scheme":"Bearer","key_file":"` + esc(odKey) + `"}`

	cfg, err := config.Load(writeCfg(t, "hub.json", miniEntry+","+goEntry))
	if err != nil {
		t.Fatal(err)
	}
	comp, err := newCompactor(cfg, "hub-key")
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"model":"m","messages":[` +
		`{"role":"user","content":"a"},{"role":"user","content":"b"},{"role":"user","content":"c"},` +
		`{"role":"user","content":"d"},{"role":"user","content":"e"},{"role":"user","content":"f"},` +
		`{"role":"user","content":"g"},{"role":"user","content":"h"},{"role":"user","content":"i"},` +
		`{"role":"user","content":"j"}]}`)
	out, err := comp.Prepare(context.Background(), "conv", body, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), "GO SUMMARY") {
		t.Fatalf("result lacks the Go summary: %s", out)
	}
	if goCalls != 1 || goAuth != "Bearer go-key" || !strings.HasPrefix(goSession, "fluffle-compact-") ||
		goModel != "deepseek-v4.1-flash" || goPath != "/inference/go/openai/v1/chat/completions" {
		t.Fatalf("Go fallback = calls %d auth %q session %q model %q path %q", goCalls, goAuth, goSession, goModel, goPath)
	}
	for _, got := range mmAuth {
		if strings.Contains(got, "go-key") {
			t.Fatalf("the MiniMax upstream received the OpenCode key: %q", got)
		}
	}
	if st := comp.Status(); st.LastProvider != "go:deepseek-v4.1-flash" || !st.Fallback {
		t.Fatalf("status = %+v", st)
	}

	// No opencode-go provider: the fallback is disabled rather than pointed at
	// another provider's route or key.
	cfg2, err := config.Load(writeCfg(t, "hub-no-go.json", miniEntry+","+odEntry))
	if err != nil {
		t.Fatal(err)
	}
	comp2, err := newCompactor(cfg2, "hub-key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := comp2.Prepare(context.Background(), "conv2", body, true); !errors.Is(err, compact.ErrUnavailable) {
		t.Fatalf("no-openCode fallback err = %v; want ErrUnavailable", err)
	}
}

func esc(p string) string { return strings.ReplaceAll(p, `\`, `\\`) }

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
