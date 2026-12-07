package clientidentity

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/config"
)

func isolatedDeps(t *testing.T) Deps {
	t.Helper()
	home := t.TempDir()
	return Deps{
		LookPath:     func(string) (string, error) { return "", os.ErrNotExist },
		Getenv:       func(string) string { return "" },
		UserHomeDir:  func() (string, error) { return home, nil },
		ReadFile:     func(string) ([]byte, error) { return nil, os.ErrNotExist },
		ReadDir:      func(string) ([]os.DirEntry, error) { return nil, os.ErrNotExist },
		EvalSymlinks: func(path string) (string, error) { return path, nil },
		Now:          time.Now,
	}
}

func applyIdentity(r *Resolver) http.Header {
	h := http.Header{}
	h.Set("User-Agent", "opencode/evil/9.9.9/desktop")
	h.Set("X-Opencode-Client", "desktop")
	r.Apply(h)
	return h
}

func TestFixedIdentityUsesRealFormat(t *testing.T) {
	r := New(config.ClientIdentity{
		Mode:    "fixed",
		Version: "2.4.5",
		Build:   "latest",
	}, isolatedDeps(t))

	h := applyIdentity(r)
	if got := h.Get("User-Agent"); got != "opencode/latest/2.4.5/cli" {
		t.Fatalf("User-Agent = %q", got)
	}
	if got := h.Get("X-Opencode-Client"); got != "cli" {
		t.Fatalf("X-Opencode-Client = %q", got)
	}
	if strings.Contains(h.Get("User-Agent"), "9.9.9") {
		t.Fatal("original identity survived")
	}
}

func TestDefaultFallbackIsFixed(t *testing.T) {
	r := New(config.ClientIdentity{Mode: "auto"}, isolatedDeps(t))
	if !r.github {
		t.Fatal("isolated node should need a GitHub lookup")
	}
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.3/cli" {
		t.Fatalf("fallback User-Agent = %q", got)
	}
}

func TestDeployMetadataWins(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "client-identity.json")
	body := `{"version":"2.4.5","build":"beta","platform":"linux/arm64","client":"desktop"}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	deps := isolatedDeps(t)
	deps.ReadFile = os.ReadFile
	r := New(config.ClientIdentity{
		Mode:         "auto",
		MetadataPath: path,
	}, deps)
	if r.github {
		t.Fatal("metadata source should not consult GitHub")
	}
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/beta/2.4.5/desktop" {
		t.Fatalf("User-Agent = %q", got)
	}
}

func TestConfiguredVersionWinsOverMetadata(t *testing.T) {
	deps := isolatedDeps(t)
	deps.ReadFile = func(path string) ([]byte, error) {
		t.Fatalf("metadata file should not be read: %s", path)
		return nil, errors.New("unexpected")
	}
	r := New(config.ClientIdentity{
		Mode:         "auto",
		Version:      "v2.4.4",
		MetadataPath: "ignored.json",
	}, deps)
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.4/cli" {
		t.Fatalf("User-Agent = %q", got)
	}
}

func TestDesktopVersionFile(t *testing.T) {
	local := t.TempDir()
	path := filepath.Join(local, "Programs", "ai.opencode.desktop", "resources")
	if err := os.MkdirAll(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "opencode-cli.version"), []byte("2.4.4\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	deps := isolatedDeps(t)
	deps.Getenv = func(key string) string {
		if key == "LOCALAPPDATA" {
			return local
		}
		return ""
	}
	deps.ReadFile = os.ReadFile
	deps.ReadDir = os.ReadDir
	r := New(config.ClientIdentity{Mode: "auto"}, deps)
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.4/desktop" {
		t.Fatalf("User-Agent = %q", got)
	}
}

func TestManagedDesktopCLIDirectory(t *testing.T) {
	appData := t.TempDir()
	dir := filepath.Join(appData, "ai.opencode.desktop", "cli", "2.4.5-x64")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "opencode-cli.exe"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	deps := isolatedDeps(t)
	deps.Getenv = func(key string) string {
		if key == "APPDATA" {
			return appData
		}
		return ""
	}
	deps.ReadFile = os.ReadFile
	deps.ReadDir = os.ReadDir
	r := New(config.ClientIdentity{Mode: "auto"}, deps)
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.5/desktop" {
		t.Fatalf("User-Agent = %q", got)
	}
}

func TestPackageManifestInstall(t *testing.T) {
	appData := t.TempDir()
	dir := filepath.Join(appData, "npm", "node_modules", "opencode-ai")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "package.json"), []byte(`{"name":"opencode-ai","version":"2.4.2"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	deps := isolatedDeps(t)
	deps.Getenv = func(key string) string {
		if key == "APPDATA" {
			return appData
		}
		return ""
	}
	deps.ReadFile = os.ReadFile
	deps.ReadDir = os.ReadDir
	r := New(config.ClientIdentity{Mode: "auto"}, deps)
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.2/cli" {
		t.Fatalf("User-Agent = %q", got)
	}
}

func TestSidecarNextToBinary(t *testing.T) {
	dir := t.TempDir()
	bin := filepath.Join(dir, "opencode")
	if err := os.WriteFile(bin, []byte("x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "opencode-cli.version"), []byte("2.4.1"), 0o600); err != nil {
		t.Fatal(err)
	}

	deps := isolatedDeps(t)
	deps.LookPath = func(string) (string, error) { return bin, nil }
	deps.ReadFile = os.ReadFile
	r := New(config.ClientIdentity{Mode: "auto"}, deps)
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.1/cli" {
		t.Fatalf("User-Agent = %q", got)
	}
}

func TestGitHubLagAndFiltering(t *testing.T) {
	body := `[
		{"tag_name":"v2.4.5","draft":false,"prerelease":false},
		{"tag_name":"v2.4.4","draft":false,"prerelease":false},
		{"tag_name":"v2.4.3","draft":false,"prerelease":false},
		{"tag_name":"v2.4.2","draft":false,"prerelease":false},
		{"tag_name":"v2.4.6","draft":true,"prerelease":false},
		{"tag_name":"v2.4.7","draft":false,"prerelease":true},
		{"tag_name":"process-daemon-v0.6.0","draft":false,"prerelease":false}
	]`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()

	deps := isolatedDeps(t)
	deps.HTTPClient = srv.Client()
	deps.ReleasesURL = srv.URL
	r := New(config.ClientIdentity{Mode: "auto", Lag: 2}, deps)
	if !r.refreshIfDue(context.Background()) {
		t.Fatal("lookup did not run")
	}
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.3/cli" {
		t.Fatalf("User-Agent = %q", got)
	}
	if r.Current().Source != "github" {
		t.Fatalf("source = %q", r.Current().Source)
	}
}

func TestGitHubFailureUsesFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no", http.StatusInternalServerError)
	}))
	defer srv.Close()

	deps := isolatedDeps(t)
	deps.HTTPClient = srv.Client()
	deps.ReleasesURL = srv.URL
	r := New(config.ClientIdentity{
		Mode:            "auto",
		FallbackVersion: "9.9.9",
	}, deps)
	if r.refreshIfDue(context.Background()) {
		t.Fatal("a 500 response was accepted")
	}
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/9.9.9/cli" {
		t.Fatalf("User-Agent = %q", got)
	}
}

// Every path that can choose a version says in the log which version and where
// it came from: config, GitHub, and the fallback after a failed lookup.
func TestVersionLogsNameVersionAndSource(t *testing.T) {
	type logCapture struct {
		mu    sync.Mutex
		lines []string
	}
	capture := func(r *Resolver) *logCapture {
		logs := &logCapture{}
		r.logf = func(format string, args ...any) {
			logs.mu.Lock()
			defer logs.mu.Unlock()
			logs.lines = append(logs.lines, fmt.Sprintf(format, args...))
		}
		return logs
	}
	has := func(logs *logCapture, parts ...string) bool {
		logs.mu.Lock()
		defer logs.mu.Unlock()
		for _, line := range logs.lines {
			found := true
			for _, part := range parts {
				if !strings.Contains(line, part) {
					found = false
					break
				}
			}
			if found {
				return true
			}
		}
		return false
	}

	r := New(config.ClientIdentity{Mode: "auto", Version: "v2.4.4"}, isolatedDeps(t))
	logs := capture(r)
	r.Start(context.Background())
	if !has(logs, "2.4.4", "source config") {
		t.Fatalf("config log = %q", logs.lines)
	}

	r = New(config.ClientIdentity{Mode: "auto", FallbackVersion: "9.9.9"}, isolatedDeps(t))
	logs = capture(r)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r.Start(ctx)
	if !has(logs, "9.9.9", "fallback") {
		t.Fatal("fallback log did not name the version and its source")
	}

	body := `[{"tag_name":"v2.4.5"},{"tag_name":"v2.4.4"},{"tag_name":"v2.4.3"}]`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer srv.Close()
	deps := isolatedDeps(t)
	deps.HTTPClient = srv.Client()
	deps.ReleasesURL = srv.URL
	r = New(config.ClientIdentity{Mode: "auto", Lag: 2}, deps)
	logs = capture(r)
	if !r.refreshIfDue(context.Background()) {
		t.Fatal("lookup did not run")
	}
	if !has(logs, "2.4.3", "lag 2") {
		t.Fatalf("github log = %q", logs.lines)
	}

	fail := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no", http.StatusInternalServerError)
	}))
	defer fail.Close()
	deps = isolatedDeps(t)
	deps.HTTPClient = fail.Client()
	deps.ReleasesURL = fail.URL
	r = New(config.ClientIdentity{Mode: "auto", FallbackVersion: "9.9.9"}, deps)
	logs = capture(r)
	if r.refreshIfDue(context.Background()) {
		t.Fatal("a 500 response was accepted")
	}
	if !has(logs, "9.9.9", "GitHub lookup failed") {
		t.Fatalf("failure log = %q", logs.lines)
	}
}

func TestMalformedGitHubResponseUsesFallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"not":"a list"}`))
	}))
	defer srv.Close()

	deps := isolatedDeps(t)
	deps.HTTPClient = srv.Client()
	deps.ReleasesURL = srv.URL
	r := New(config.ClientIdentity{Mode: "auto"}, deps)
	if r.refreshIfDue(context.Background()) {
		t.Fatal("malformed JSON was accepted")
	}
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.3/cli" {
		t.Fatalf("User-Agent = %q", got)
	}
}

func TestCacheHonorsRefreshWindow(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte(`[{"tag_name":"v2.4.5"},{"tag_name":"v2.4.4"},{"tag_name":"v2.4.3"}]`))
	}))
	defer srv.Close()

	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	deps := isolatedDeps(t)
	deps.HTTPClient = srv.Client()
	deps.ReleasesURL = srv.URL
	deps.Now = func() time.Time { return now }
	r := New(config.ClientIdentity{Mode: "auto", Lag: 2, RefreshHours: 24}, deps)

	if !r.refreshIfDue(context.Background()) {
		t.Fatal("first lookup failed")
	}
	if !r.refreshIfDue(context.Background()) {
		// within the window it is a no-op, not a failure
	}
	if hits.Load() != 1 {
		t.Fatalf("hits within cache = %d", hits.Load())
	}
	now = now.Add(25 * time.Hour)
	if !r.refreshIfDue(context.Background()) {
		t.Fatal("refresh after TTL failed")
	}
	if hits.Load() != 2 {
		t.Fatalf("hits after TTL = %d", hits.Load())
	}
}

func TestApplyDoesNotBlockOnLookup(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		_, _ = w.Write([]byte(`[{"tag_name":"v2.4.5"},{"tag_name":"v2.4.4"},{"tag_name":"v2.4.3"}]`))
	}))
	defer srv.Close()

	deps := isolatedDeps(t)
	deps.HTTPClient = srv.Client()
	deps.ReleasesURL = srv.URL
	r := New(config.ClientIdentity{Mode: "auto"}, deps)
	done := make(chan struct{})
	go func() {
		r.refreshIfDue(context.Background())
		close(done)
	}()
	<-started

	applied := make(chan struct{})
	go func() {
		applyIdentity(r)
		close(applied)
	}()
	select {
	case <-applied:
	case <-time.After(time.Second):
		t.Fatal("Apply blocked on a GitHub lookup")
	}
	close(release)
	<-done
}

func TestConcurrentReadsAndRefresh(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`[{"tag_name":"v2.4.5"},{"tag_name":"v2.4.4"},{"tag_name":"v2.4.3"}]`))
	}))
	defer srv.Close()

	deps := isolatedDeps(t)
	deps.HTTPClient = srv.Client()
	deps.ReleasesURL = srv.URL
	r := New(config.ClientIdentity{Mode: "auto"}, deps)

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			applyIdentity(r)
			r.Current()
			r.refreshIfDue(context.Background())
		}()
	}
	wg.Wait()
	if got := applyIdentity(r).Get("User-Agent"); got != "opencode/latest/2.4.3/cli" {
		t.Fatalf("User-Agent = %q", got)
	}
}

func TestParseStableTag(t *testing.T) {
	cases := []struct {
		tag  string
		want string
		ok   bool
	}{
		{"v2.4.5", "2.4.5", true},
		{"2.4.5", "", false},
		{"v2.4.5-rc1", "", false},
		{"v2.4.5+meta", "", false},
		{"process-daemon-v0.6.0", "", false},
		{"v2.4", "", false},
	}
	for _, tc := range cases {
		got, ok := parseStableTag(tc.tag)
		if ok != tc.ok {
			t.Fatalf("%q: ok=%v want %v", tc.tag, ok, tc.ok)
		}
		if ok && got.version != tc.want {
			t.Fatalf("%q: version=%q want %q", tc.tag, got.version, tc.want)
		}
	}
}

func TestOffModeLeavesHeadersAlone(t *testing.T) {
	r := New(config.ClientIdentity{Mode: "off"}, isolatedDeps(t))
	h := applyIdentity(r)
	if got := h.Get("User-Agent"); got != "opencode/evil/9.9.9/desktop" {
		t.Fatalf("User-Agent = %q", got)
	}
	if got := h.Get("X-Opencode-Client"); got != "desktop" {
		t.Fatalf("X-Opencode-Client = %q", got)
	}
}
