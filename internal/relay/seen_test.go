package relay

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

// TestOpenSeenAffinityCreatesFile covers a missing state file: a fresh header is
// written with owner-only permissions and the set starts empty and healthy.
func TestOpenSeenAffinityCreatesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if s.Known("x") {
		t.Fatal("a fresh set knows an affinity it never saw")
	}
	if s.Degraded() {
		t.Fatal("a fresh set is degraded")
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %o; want 0600", info.Mode().Perm())
	}
	lines := readSeenLines(t, path)
	if len(lines) != 1 {
		t.Fatalf("lines = %d; want only the header", len(lines))
	}
	var hdr seenHeader
	if err := json.Unmarshal([]byte(lines[0]), &hdr); err != nil {
		t.Fatalf("header %q: %v", lines[0], err)
	}
	if hdr.Version != seenVersion || hdr.Salt != seenSaltFingerprint(testSalt) {
		t.Fatalf("header = %+v; want version %d and the salt fingerprint", hdr, seenVersion)
	}
	if len(hdr.Salt) != 16 {
		t.Fatalf("salt fingerprint %q is not 16 hex chars", hdr.Salt)
	}
}

// TestOpenSeenAffinityCorruptDegrades covers an unusable file: it is preserved
// beside the state file, the process keeps running, and every affinity not yet
// placed is treated as moved.
func TestOpenSeenAffinityCorruptDegrades(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "session-state.jsonl")
	if err := os.WriteFile(path, []byte("not json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Degraded() {
		t.Fatal("a corrupt file did not degrade the set")
	}
	copies, err := filepath.Glob(path + ".corrupt-*")
	if err != nil {
		t.Fatal(err)
	}
	if len(copies) != 1 {
		t.Fatalf("corrupt copies = %v; want one preserved file", copies)
	}
	if b, err := os.ReadFile(copies[0]); err != nil || string(b) != "not json\n" {
		t.Fatalf("preserved file = %q, %v; want the original bytes", b, err)
	}
	if lines := readSeenLines(t, path); len(lines) != 1 {
		t.Fatalf("fresh file lines = %v; want only a header", lines)
	}
	if s.Known("anything") {
		// Known is pure membership; the router consults Degraded separately.
		t.Fatal("a degraded set reported an affinity as known")
	}
}

// TestOpenSeenAffinitySkipsBadLines covers a malformed data line: valid entries
// are kept and the file is compacted, but the run is degraded because the lost
// line may have held a known affinity.
func TestOpenSeenAffinitySkipsBadLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	hasher := &SeenAffinity{seed: testSalt}
	first, second := hasher.hash("s1"), hasher.hash("s2")
	content := fmt.Sprintf("{\"v\":1,\"salt\":%q}\n{\"h\":%q}\n{\"h\":%q}\n{\"h\":\"zz\"}\n",
		seenSaltFingerprint(testSalt), first, second)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Degraded() {
		t.Fatal("a malformed data line did not degrade the set")
	}
	if !s.Known("s1") || !s.Known("s2") {
		t.Fatal("valid affinities were lost")
	}
	lines := readSeenLines(t, path)
	if len(lines) != 3 {
		t.Fatalf("compacted lines = %v; want a header and two entries", lines)
	}
	// Reopening the compacted file keeps both entries.
	again, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Known("s1") || !again.Known("s2") || again.Degraded() {
		t.Fatal("the compacted file did not load cleanly")
	}
}

// TestSeenAffinityBound covers the in-memory bound: the oldest hash is evicted
// so the set never exceeds seenCap.
func TestSeenAffinityBound(t *testing.T) {
	s := &SeenAffinity{seed: testSalt, ids: map[string]bool{}}
	for i := 0; i < seenCap+2; i++ {
		s.Observe(fmt.Sprintf("affinity-%d", i))
	}
	if len(s.order) != seenCap {
		t.Fatalf("order = %d; want %d", len(s.order), seenCap)
	}
	if s.Known("affinity-0") || s.Known("affinity-1") {
		t.Fatal("the oldest affinities were not evicted")
	}
	if !s.Known(fmt.Sprintf("affinity-%d", seenCap+1)) {
		t.Fatal("the newest affinity was evicted")
	}
}

// TestSeenAffinityLoadCompactsOverCap covers the file bound: a file holding more
// than seenCap entries keeps only the newest ones and is rewritten.
func TestSeenAffinityLoadCompactsOverCap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	hasher := &SeenAffinity{seed: testSalt}
	var b strings.Builder
	fmt.Fprintf(&b, "{\"v\":1,\"salt\":%q}\n", seenSaltFingerprint(testSalt))
	for i := 0; i < seenCap+10; i++ {
		fmt.Fprintf(&b, "{\"h\":%q}\n", hasher.hash(fmt.Sprintf("f-%d", i)))
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if s.Degraded() {
		t.Fatal("an over-cap file degraded the set")
	}
	if len(s.order) != seenCap {
		t.Fatalf("loaded entries = %d; want %d", len(s.order), seenCap)
	}
	if s.Known("f-0") || s.Known("f-9") {
		t.Fatal("the oldest loaded affinities were not dropped")
	}
	if !s.Known(fmt.Sprintf("f-%d", seenCap+9)) {
		t.Fatal("the newest loaded affinity was dropped")
	}
	if lines := readSeenLines(t, path); len(lines) != seenCap+1 {
		t.Fatalf("rewritten lines = %d; want a header and %d entries", len(lines), seenCap)
	}
}

// TestSeenAffinityAtomicWrite covers append and rewrite: no temporary file is
// left behind, the main file reparses, a planted temporary file is ignored, and
// an oversized file is treated as corrupt.
func TestSeenAffinityAtomicWrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	s.Observe("s1")
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("leftover %s.tmp after a successful append", path)
	}
	if lines := readSeenLines(t, path); len(lines) != 2 {
		t.Fatalf("lines = %v; want a header and one entry", lines)
	}

	// A temporary file from a crashed rewrite must not be loaded.
	planted := (&SeenAffinity{seed: testSalt}).hash("planted")
	tmp := fmt.Sprintf("{\"v\":1,\"salt\":%q}\n{\"h\":%q}\n", seenSaltFingerprint(testSalt), planted)
	if err := os.WriteFile(path+".tmp", []byte(tmp), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Known("planted") {
		t.Fatal("a planted .tmp file was loaded")
	}
	if !loaded.Known("s1") {
		t.Fatal("the main file did not load")
	}

	// A file over the load bound is corrupt, not parsed.
	huge := filepath.Join(t.TempDir(), "session-state.jsonl")
	if err := os.WriteFile(huge, bytes.Repeat([]byte("a"), seenMaxBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	big, err := OpenSeenAffinity(huge, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !big.Degraded() {
		t.Fatal("an oversized file did not degrade the set")
	}
	if copies, _ := filepath.Glob(huge + ".corrupt-*"); len(copies) != 1 {
		t.Fatalf("oversized corrupt copies = %v; want one preserved file", copies)
	}
}

// TestSeenAffinityHashesIDs covers the on-disk privacy and fixed width: a huge
// id never appears raw and every data line has the same shape.
func TestSeenAffinityHashesIDs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("x", 4096)
	s.Observe(id)

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(id)) {
		t.Fatal("the raw affinity id was written to the state file")
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines = %d; want a header and one entry", len(lines))
	}
	if !regexp.MustCompile(`^\{"h":"[0-9a-f]{32}"\}$`).MatchString(lines[1]) {
		t.Fatalf("data line = %q; want a fixed-width hash", lines[1])
	}
	if len(lines[1]) != len(`{"h":""}`)+32 {
		t.Fatalf("data line length = %d; want a fixed width", len(lines[1]))
	}
}

// TestSeenAffinityNormalizesUnterminatedTail covers a final line that lost its
// newline (a short append or a crash): it is kept, the file is rewritten, and
// the next append starts on its own line instead of gluing onto it.
func TestSeenAffinityNormalizesUnterminatedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	hasher := &SeenAffinity{seed: testSalt}
	a, b := hasher.hash("a"), hasher.hash("b")
	content := fmt.Sprintf("{\"v\":1,\"salt\":%q}\n{\"h\":%q}\n{\"h\":%q}",
		seenSaltFingerprint(testSalt), a, b)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if s.Degraded() || !s.Known("a") || !s.Known("b") {
		t.Fatal("an unterminated final line lost entries or degraded the set")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 || raw[len(raw)-1] != '\n' {
		t.Fatal("the state file was not normalized to end with a newline")
	}

	s.Observe("c")
	again, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Known("a") || !again.Known("b") || !again.Known("c") {
		t.Fatal("the append after an unterminated tail was lost")
	}
	if again.Degraded() {
		t.Fatal("a normalized file degraded the set")
	}
}

// TestSeenAffinityRetriesFailedAppend covers a failed append: it marks the set
// dirty, and the next Observe rewrites the whole set so the missed hash is
// durable.
func TestSeenAffinityRetriesFailedAppend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	s.Observe("a")

	// Force the append to fail on both platforms and for a root process: a
	// directory at the state file's path cannot be opened for writing, while
	// mode bits are ignored by root on Linux.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	s.Observe("b")
	if !s.dirty {
		t.Fatal("a failed append did not mark the set dirty")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	// A repeat of the same affinity must still repair the set.
	s.Observe("b")
	if s.dirty {
		t.Fatal("the next Observe did not rewrite the set")
	}
	again, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Known("a") || !again.Known("b") {
		t.Fatal("a failed append was never caught up on disk")
	}
	if again.Degraded() {
		t.Fatal("a repaired file degraded the set")
	}
}

// TestSeenAffinityFailedAppendWritesDirtyMarker covers a runtime write failure
// that outlives the process: the failed append records the dirty marker, a later
// successful rewrite clears it, and the reopened set is healthy and complete.
func TestSeenAffinityFailedAppendWritesDirtyMarker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	s.Observe("a")

	// A directory at the state file's path fails the append on both platforms
	// and for a root process.
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	s.Observe("b")
	marker := path + ".dirty"
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("a failed append did not write %s: %v", marker, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	// The next Observe rewrites the whole set, so both entries are durable.
	s.Observe("b")
	if s.dirty {
		t.Fatal("the next Observe did not rewrite the set")
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("a successful rewrite left %s behind (%v)", marker, err)
	}
	again, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if again.Degraded() {
		t.Fatal("the repaired file reopened degraded")
	}
	if !again.Known("a") || !again.Known("b") {
		t.Fatal("the repaired file lost an affinity")
	}
}

// TestSeenAffinityRecreatesDeletedFile covers a state file deleted while the
// node runs: the next append rewrites the header with the full set instead of
// leaving a headerless file.
func TestSeenAffinityRecreatesDeletedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	s.Observe("a")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	s.Observe("b")

	if lines := readSeenLines(t, path); len(lines) != 3 {
		t.Fatalf("lines = %v; want a header and two entries", lines)
	}
	again, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Known("a") || !again.Known("b") {
		t.Fatal("the recreated file lost an affinity")
	}
	if again.Degraded() {
		t.Fatal("the recreated file degraded the set")
	}
}

// TestOpenSeenAffinityFirstEnableWritesMarker covers a first enable: there is
// neither a state file nor a marker, so the set is fresh and healthy and the
// empty marker records that the feature was enabled.
func TestOpenSeenAffinityFirstEnableWritesMarker(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "session-state.jsonl")
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if s.Degraded() {
		t.Fatal("a first enable is degraded")
	}
	if lines := readSeenLines(t, path); len(lines) != 1 {
		t.Fatalf("lines = %v; want only a fresh header", lines)
	}
	marker := path + ".enabled"
	info, err := os.Stat(marker)
	if err != nil {
		t.Fatalf("first enable did not write %s: %v", marker, err)
	}
	if info.Size() != 0 {
		t.Fatalf("marker size = %d; want an empty file", info.Size())
	}
	if s.Known("fresh") {
		t.Fatal("a fresh set knows an affinity it never saw")
	}
}

// TestSeenAffinityMarkerWriteFailureDegrades covers a marker that cannot be
// written: the run degrades so a later lost state file is not mistaken for a
// first enable and first-placed raw.
func TestSeenAffinityMarkerWriteFailureDegrades(t *testing.T) {
	orig := writeMarker
	defer func() { writeMarker = orig }()
	writeMarker = func(string, []byte, os.FileMode) error {
		return errors.New("injected marker write failure")
	}

	t.Run("first enable", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "session-state.jsonl")
		s, err := OpenSeenAffinity(path, testSalt)
		if err != nil {
			t.Fatal(err)
		}
		if !s.Degraded() {
			t.Fatal("a failed marker write on first enable did not degrade the set")
		}
	})

	t.Run("upgrade with a valid file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "session-state.jsonl")
		hasher := &SeenAffinity{seed: testSalt}
		content := fmt.Sprintf("{\"v\":1,\"salt\":%q}\n{\"h\":%q}\n",
			seenSaltFingerprint(testSalt), hasher.hash("s1"))
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		s, err := OpenSeenAffinity(path, testSalt)
		if err != nil {
			t.Fatal(err)
		}
		if !s.Degraded() {
			t.Fatal("a failed marker write on the upgrade path did not degrade the set")
		}
		if !s.Known("s1") {
			t.Fatal("the valid entry was lost")
		}
	})
}

// TestOpenSeenAffinityLostFileDegrades covers a state file deleted after the
// feature was enabled: the marker remains, so the reopen is degraded and starts
// a fresh header instead of mistaking the loss for a first enable.
func TestOpenSeenAffinityLostFileDegrades(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "session-state.jsonl")
	first, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	first.Observe("placed")
	if _, err := os.Stat(path + ".enabled"); err != nil {
		t.Fatalf("first enable did not write the marker: %v", err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}

	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Degraded() {
		t.Fatal("a state file lost after enable did not degrade the set")
	}
	if s.Known("placed") {
		t.Fatal("a lost set still knows an affinity from before the loss")
	}
	if lines := readSeenLines(t, path); len(lines) != 1 {
		t.Fatalf("lines = %v; want a fresh header", lines)
	}
	if _, err := os.Stat(path + ".enabled"); err != nil {
		t.Fatalf("the marker was removed: %v", err)
	}
}

// TestOpenSeenAffinityEmptyFileDegrades covers a state file truncated to zero
// bytes after enable: it is a lost set, not a first enable.
func TestOpenSeenAffinityEmptyFileDegrades(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	if _, err := OpenSeenAffinity(path, testSalt); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Degraded() {
		t.Fatal("an empty state file with the marker did not degrade the set")
	}
}

// TestOpenSeenAffinityDirtyMarkerDegrades covers a dirty marker left by a run
// that placed an affinity it could not persist: the reopen is degraded, rewrites
// the loaded set and clears the marker, and a further reopen is healthy.
func TestOpenSeenAffinityDirtyMarkerDegrades(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	first, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	first.Observe("placed")

	marker := path + ".dirty"
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Degraded() {
		t.Fatal("a dirty marker did not degrade the set")
	}
	if !s.Known("placed") {
		t.Fatal("the valid entry was lost")
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("after a successful rewrite %s still exists (%v)", marker, err)
	}
	again, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if again.Degraded() {
		t.Fatal("a run that cleared the dirty marker reopened degraded")
	}
	if !again.Known("placed") {
		t.Fatal("the forced rewrite lost an entry")
	}
}

// TestOpenSeenAffinityDirtyRewriteFailureKeepsMarker covers a forced rewrite
// that fails: the run stays degraded and the dirty marker survives, so the next
// start still fails closed.
func TestOpenSeenAffinityDirtyRewriteFailureKeepsMarker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	first, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	first.Observe("placed")
	marker := path + ".dirty"
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// A directory at the temporary path makes the forced rewrite fail.
	blocker := path + ".tmp"
	if err := os.Mkdir(blocker, 0o700); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !s.Degraded() {
		t.Fatal("a dirty marker did not degrade the set")
	}
	if !s.dirty {
		t.Fatal("a failed forced rewrite did not keep the set dirty")
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("a failed forced rewrite removed the dirty marker: %v", err)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}

	// The dirty retry clears both the in-memory flag and the marker.
	s.Observe("placed")
	if s.dirty {
		t.Fatal("the dirty retry did not rewrite the set")
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("a successful retry left %s behind (%v)", marker, err)
	}
}

// TestOpenSeenAffinityUnusablePathReturnsError covers a path that cannot be
// used at startup: a missing parent directory or a directory at the path.
func TestOpenSeenAffinityUnusablePathReturnsError(t *testing.T) {
	dir := t.TempDir()
	if s, err := OpenSeenAffinity(filepath.Join(dir, "missing", "session-state.jsonl"), testSalt); err == nil {
		t.Fatalf("OpenSeenAffinity with a missing parent = %v, nil; want an error", s)
	}
	asDir := filepath.Join(dir, "state-dir")
	if err := os.Mkdir(asDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if s, err := OpenSeenAffinity(asDir, testSalt); err == nil {
		t.Fatalf("OpenSeenAffinity on a directory = %v, nil; want an error", s)
	}
}

// TestNewDegradedSeenAffinity covers the in-memory fallback: it is non-nil,
// degraded, keeps this run's placements in memory only, and never reports an
// unobserved affinity as known.
func TestNewDegradedSeenAffinity(t *testing.T) {
	s := NewDegradedSeenAffinity()
	if s == nil {
		t.Fatal("NewDegradedSeenAffinity returned nil")
	}
	if s.path != "" {
		t.Fatalf("path = %q; want in-memory only", s.path)
	}
	if !s.Degraded() {
		t.Fatal("the fallback set is not degraded")
	}
	if s.Known("unseen") {
		t.Fatal("the fallback set knows an affinity it never saw")
	}
	s.Observe("placed")
	if !s.Known("placed") {
		t.Fatal("the fallback set did not keep an observed affinity in memory")
	}
}

// readSeenLines returns the non-empty lines of a state file.
func readSeenLines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		if strings.TrimSpace(line) != "" {
			out = append(out, line)
		}
	}
	return out
}

// TestSeenAffinityConversationsPersist covers the version-2 conversation set: a
// conversation the set recorded is known after a reload, one it never recorded
// is not, so a restarted node first-places a new conversation instead of moving
// it.
func TestSeenAffinityConversationsPersist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	s.Observe("a1")
	s.ObserveConversation("a1", "c1")
	if s.ConversationsUnknown() {
		t.Fatal("a healthy version-2 set reports conversations unknown")
	}
	if !s.KnownConversation("a1", "c1") {
		t.Fatal("a recorded conversation is not known")
	}
	if s.KnownConversation("a1", "c2") {
		t.Fatal("a conversation the set never recorded is reported known")
	}

	again, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Known("a1") {
		t.Fatal("the affinity did not survive the reload")
	}
	if !again.KnownConversation("a1", "c1") {
		t.Fatal("the conversation did not survive the reload")
	}
	if again.KnownConversation("a1", "c2") {
		t.Fatal("an unrecorded conversation survived the reload")
	}
}

// TestSeenAffinityVersion1FileReportsConversationsUnknown covers the upgrade
// from the affinity-only file: it holds no conversations, so the run cannot
// claim a conversation was never placed.
func TestSeenAffinityVersion1FileReportsConversationsUnknown(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session-state.jsonl")
	hash := (&SeenAffinity{seed: testSalt}).hash("a1")
	body := fmt.Sprintf("{\"v\":1,\"salt\":%q}\n{\"h\":%q}\n", seenSaltFingerprint(testSalt), hash)
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSeenAffinity(path, testSalt)
	if err != nil {
		t.Fatal(err)
	}
	if !s.ConversationsUnknown() {
		t.Fatal("a version-1 file did not report conversations unknown")
	}
	if !s.Known("a1") {
		t.Fatal("the version-1 affinity was not loaded")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "\"v\":2") {
		t.Fatalf("the version-1 file was not upgraded: %s", string(raw))
	}
}
