package relay

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

// seenCap bounds the persisted set of affinity ids. It is twice the in-memory
// session table, so an affinity whose record was evicted at affinityCap is
// still known after a restart.
const seenCap = 2 * affinityCap

// seenMaxBytes is the largest state file that is loaded. A larger file is
// treated as corrupt rather than parsed.
const seenMaxBytes = 8 << 20

// seenVersion is the on-disk format version. Version 2 adds the conversations
// placed under an affinity, so a record rebuilt after a restart can tell a
// conversation the client created since the restart from one that was served
// before it.
const seenVersion = 2

// seenConvCap bounds the persisted conversation set. A session has many
// conversations (every subagent has its own id), so the bound is four times the
// affinity bound; the file size cap still applies.
const seenConvCap = 4 * seenCap

// writeMarker creates the enabled marker. It is a variable so a test can force
// the write to fail without depending on platform permissions.
var writeMarker = os.WriteFile

// seenHeader is the first line of a state file. Salt is a fingerprint of the
// node's session_salt, never the salt itself.
type seenHeader struct {
	Version int    `json:"v"`
	Salt    string `json:"salt"`
}

// seenLine is one entry in a state file: an affinity ("h") or a conversation
// placed under one ("c"). Both hold a salted hash, so the file never names a
// session and every line has the same width.
type seenLine struct {
	Hash         string `json:"h,omitempty"`
	Conversation string `json:"c,omitempty"`
}

// SeenAffinity remembers, across a restart and a session-table eviction, which
// affinities this node has already placed. A known affinity with no live
// per-conversation record is a move: the owner hub summarizes it or refuses,
// instead of a new account receiving the raw prefix.
//
// The set is FIFO and bounded: insert order only, no refresh on use, so an
// affinity whose session record was evicted is always still inside the larger
// persisted set.
type SeenAffinity struct {
	path         string // empty means in-memory only for this run
	salt         string // fingerprint of the node's session_salt
	seed         string // the session_salt itself; never written
	mu           sync.Mutex
	ids          map[string]bool // affinity hash -> present
	order        []string        // affinity hashes, oldest first
	convs        map[string]bool // conversation hash -> present
	convOrder    []string        // conversation hashes, oldest first
	convsUnknown bool            // a v1 file was loaded: it holds no conversations
	lines        int             // data lines in the file, for compaction
	degraded     bool
	// dirty is set when an append failed or a load-time normalization could
	// not be written. The next Observe rewrites the whole set instead of
	// appending, so a missed hash is caught up and a partial tail cannot
	// swallow the entry after it. A dirty marker beside the state file
	// records the same state on disk, so a process that stops before the next
	// rewrite is not mistaken for a healthy but stale file.
	dirty bool
}

// OpenSeenAffinity loads the persisted affinity set at path, creating the file
// with a header when it is missing or empty. It returns an error only for I/O
// that makes the path unusable (permission, bad directory); a damaged file is
// preserved and the set is marked degraded, so every affinity not yet placed is
// treated as moved for the rest of this process. A malformed data line is
// compacted away and also degrades the run, because the hash it held is lost.
//
// A marker file beside the state file records that the feature was enabled. A
// missing or empty state file with the marker present was lost after enable, so
// the run is degraded; without the marker it is a first enable and the marker is
// created. A separate dirty marker records that a previous run placed an
// affinity it could not persist: this run is degraded and rewrites the file, so a
// stale but valid file is never loaded as healthy. Callers that cannot open a
// usable path (an error is returned) should use NewDegradedSeenAffinity so a lost
// set never first-places raw.
func OpenSeenAffinity(path, sessionSalt string) (*SeenAffinity, error) {
	if path == "" {
		return nil, errors.New("session state file path is empty")
	}
	s := &SeenAffinity{
		path:  path,
		salt:  seenSaltFingerprint(sessionSalt),
		seed:  sessionSalt,
		ids:   map[string]bool{},
		convs: map[string]bool{},
	}
	// Read the dirty marker before loading: a successful load-time rewrite
	// clears it, but this run must still fail closed because a previous write
	// was lost.
	dirty := s.dirtyMarkerPresent()
	info, err := os.Stat(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if err := s.startFresh(); err != nil {
			return nil, err
		}
		s.recoverDirty(dirty)
		return s, nil
	}
	if info.Size() > seenMaxBytes {
		s.corrupt(fmt.Sprintf("%d bytes is larger than %d", info.Size(), seenMaxBytes))
		s.recoverDirty(dirty)
		return s, nil
	}
	if info.IsDir() {
		return nil, fmt.Errorf("%s is a directory", path)
	}
	if info.Size() == 0 {
		if err := s.startFresh(); err != nil {
			return nil, err
		}
		s.recoverDirty(dirty)
		return s, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		log.Printf("session state: read %s: %v; keeping the set in memory only", path, err)
		s.path = ""
		s.degraded = true
		return s, nil
	}
	s.load(data)
	s.ensureMarker()
	s.recoverDirty(dirty)
	return s, nil
}

// NewDegradedSeenAffinity returns an in-memory set for a node whose state path
// could not be opened. It remembers the affinities placed this run, but every
// affinity not yet placed is treated as moved, so a lost set never first-places
// raw. It never touches the disk.
func NewDegradedSeenAffinity() *SeenAffinity {
	return &SeenAffinity{
		ids:      map[string]bool{},
		convs:    map[string]bool{},
		degraded: true,
	}
}

// startFresh writes a fresh header after a missing or empty state file. With the
// enabled marker present the file was lost after the feature was enabled, so the
// run is degraded; without it this is a first enable and the marker is created.
func (s *SeenAffinity) startFresh() error {
	lost := s.markerPresent()
	if err := s.rewriteLocked(); err != nil {
		return err
	}
	if lost {
		log.Printf("session state: %s is missing or empty but %s exists; the set was lost; every affinity not yet placed is treated as moved this run", s.path, s.markerPath())
		s.degraded = true
		return nil
	}
	s.ensureMarker()
	return nil
}

// markerPath is the empty marker beside the state file that records the feature
// was enabled, so a file lost after that is a lost set rather than a first
// enable.
func (s *SeenAffinity) markerPath() string {
	return s.path + ".enabled"
}

// dirtyPath is the empty marker beside the state file that records a write the
// previous run could not persist, so this run fails closed even when the file
// on disk is valid but stale.
func (s *SeenAffinity) dirtyPath() string {
	return s.path + ".dirty"
}

// dirtyMarkerPresent reports whether a previous run recorded an unpersisted
// write. A stat error other than "not exist" counts as present, so an unreadable
// marker fails closed.
func (s *SeenAffinity) dirtyMarkerPresent() bool {
	if s.path == "" {
		return false
	}
	_, err := os.Stat(s.dirtyPath())
	if err == nil {
		return true
	}
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	log.Printf("session state: stat %s: %v; treating the marker as present", s.dirtyPath(), err)
	return true
}

// recoverDirty applies a dirty marker that was present before loading: a
// previous run placed an affinity it could not persist, so this run treats
// every affinity not yet placed as moved and rewrites the file now. The rewrite
// removes the marker only when it succeeds; on failure the set stays dirty so
// the next Observe retries and the marker survives for the next start.
func (s *SeenAffinity) recoverDirty(dirty bool) {
	if !dirty || s.path == "" {
		return
	}
	log.Printf("session state: %s exists; a write from a previous run was lost; every affinity not yet placed is treated as moved this run", s.dirtyPath())
	s.degraded = true
	if err := s.rewriteLocked(); err != nil {
		log.Printf("session state: rewrite %s: %v; keeping %s", s.path, err, s.dirtyPath())
		s.dirty = true
	}
}

// markDirtyLocked records that the file no longer holds every placed affinity,
// so a process that stops before the next successful rewrite starts degraded.
// A write failure is logged and the in-memory dirty retry still applies; the
// next healthy start may then miss the lost write, as before. The caller must
// hold s.mu or be the single-threaded opener.
func (s *SeenAffinity) markDirtyLocked() {
	if s.path == "" {
		return
	}
	if err := writeMarker(s.dirtyPath(), nil, 0o600); err != nil {
		log.Printf("session state: write %s: %v; a write lost before the next successful rewrite will not be detected at startup", s.dirtyPath(), err)
	}
}

// markerPresent reports whether the enabled marker exists. A stat error other
// than "not exist" counts as present, so an unreadable marker fails closed.
func (s *SeenAffinity) markerPresent() bool {
	if s.path == "" {
		return false
	}
	_, err := os.Stat(s.markerPath())
	if err == nil {
		return true
	}
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	log.Printf("session state: stat %s: %v; treating the marker as present", s.markerPath(), err)
	return true
}

// ensureMarker creates the empty marker when it is missing. A write failure is
// logged, does not fail startup, and degrades the run: without the marker a
// later lost state file could be mistaken for a first enable and first-placed
// raw.
func (s *SeenAffinity) ensureMarker() {
	if s.path == "" || s.markerPresent() {
		return
	}
	if err := writeMarker(s.markerPath(), nil, 0o600); err != nil {
		log.Printf("session state: write %s: %v; a lost state file may look like a first enable; every affinity not yet placed is treated as moved this run", s.markerPath(), err)
		s.degraded = true
	}
}

// load parses a state file. A malformed data line is skipped and compacted,
// and the run is degraded because the hash it held is lost; a missing,
// unreadable or wrong-version header, or a salt from another process, preserves
// the file and starts a fresh, degraded set.
func (s *SeenAffinity) load(data []byte) {
	lines := strings.Split(string(data), "\n")
	i := 0
	for i < len(lines) && strings.TrimSpace(lines[i]) == "" {
		i++
	}
	if i == len(lines) {
		s.corrupt("no header")
		return
	}
	var hdr seenHeader
	// Version 1 predates the conversation set: it lists affinities only, so a
	// conversation that was served before the upgrade is indistinguishable from
	// a new one. Such a file is upgraded and this run keeps the version-1
	// behaviour (a rebuilt record always moves), so the upgrade never
	// first-places a conversation an older process had served.
	upgrade := false
	if err := json.Unmarshal([]byte(strings.TrimSpace(lines[i])), &hdr); err != nil ||
		(hdr.Version != seenVersion && hdr.Version != 1) {
		s.corrupt("missing or unparseable header")
		return
	}
	if hdr.Version == 1 {
		upgrade = true
		s.convsUnknown = true
		log.Printf("session state: %s is version 1 (affinities only); recording conversations from this run on", s.path)
	}
	if hdr.Salt != s.salt {
		log.Printf("session state: session_salt changed since %s; starting a fresh set; every affinity not yet placed is treated as moved this run", s.path)
		s.degraded = true
		if err := s.rewriteLocked(); err != nil {
			log.Printf("session state: write %s: %v; keeping the set in memory only", s.path, err)
			s.path = ""
		}
		return
	}

	dataLines, skipped, duplicates := 0, 0, 0
	for _, line := range lines[i+1:] {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		dataLines++
		var d seenLine
		if err := json.Unmarshal([]byte(trimmed), &d); err != nil {
			skipped++
			continue
		}
		switch {
		case d.Hash != "" && d.Conversation == "":
			if !validSeenHash(d.Hash) {
				skipped++
				continue
			}
			if s.ids[d.Hash] {
				duplicates++
				continue
			}
			s.ids[d.Hash] = true
			s.order = append(s.order, d.Hash)
		case d.Conversation != "" && d.Hash == "":
			if !validSeenHash(d.Conversation) {
				skipped++
				continue
			}
			if s.convs[d.Conversation] {
				duplicates++
				continue
			}
			s.convs[d.Conversation] = true
			s.convOrder = append(s.convOrder, d.Conversation)
		default:
			skipped++
		}
	}

	overCap := false
	if len(s.order) > seenCap {
		drop := len(s.order) - seenCap
		for _, h := range s.order[:drop] {
			delete(s.ids, h)
		}
		s.order = s.order[drop:]
		overCap = true
	}
	if len(s.convOrder) > seenConvCap {
		drop := len(s.convOrder) - seenConvCap
		for _, h := range s.convOrder[:drop] {
			delete(s.convs, h)
		}
		s.convOrder = s.convOrder[drop:]
		overCap = true
	}
	s.lines = dataLines
	// A final line without the newline separator could be a short append. It
	// is complete here, so keep it, but rewrite the file so the next append
	// starts on its own line instead of gluing onto it.
	unterminated := len(data) > 0 && data[len(data)-1] != '\n'
	if unterminated {
		log.Printf("session state: %s: last line has no trailing newline; rewriting", s.path)
	} else if skipped > 0 || duplicates > 0 || overCap {
		log.Printf("session state: %s: skipped %d malformed and %d duplicate line(s); compacting", s.path, skipped, duplicates)
	}
	// A skipped line is lost data: the hash it held may be a known affinity, so
	// every affinity not yet placed is treated as moved for this run. Duplicates
	// and over-cap drops are expected normalization, not damage.
	if skipped > 0 {
		log.Printf("session state: %s: lost %d malformed data line(s); every affinity not yet placed is treated as moved this run", s.path, skipped)
		s.degraded = true
	}
	if skipped > 0 || duplicates > 0 || overCap || unterminated || upgrade {
		if err := s.rewriteLocked(); err != nil {
			log.Printf("session state: compact %s: %v", s.path, err)
			// The file still holds the damage. Appending would extend an
			// unterminated line or skip the normalization, so the next
			// Observe must try a full rewrite instead of an append.
			s.dirty = true
		}
	}
}

// corrupt preserves an unusable file beside the path and starts a fresh set.
// A rename or write failure leaves this run with an in-memory set only; it
// stays degraded either way, so no raw first placement is sent.
func (s *SeenAffinity) corrupt(reason string) {
	target := fmt.Sprintf("%s.corrupt-%d", s.path, time.Now().Unix())
	if err := os.Rename(s.path, target); err != nil {
		log.Printf("session state: %s is unusable (%s) and cannot be preserved: %v; keeping the set in memory only for this run", s.path, reason, err)
		s.path = ""
		s.degraded = true
		return
	}
	log.Printf("session state: %s is unusable (%s); preserved as %s; every affinity not yet placed is treated as moved this run", s.path, reason, target)
	s.degraded = true
	s.ids = map[string]bool{}
	s.order = nil
	s.convs = map[string]bool{}
	s.convOrder = nil
	s.lines = 0
	if err := s.rewriteLocked(); err != nil {
		log.Printf("session state: write %s: %v; keeping the set in memory only", s.path, err)
		s.path = ""
	}
	s.ensureMarker()
}

// Degraded reports whether the previous set was lost, so an affinity that is
// not known yet may still have been placed before.
func (s *SeenAffinity) Degraded() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.degraded
}

// Known reports whether key (an affinity, or a conversation when the request
// has no affinity) has already been placed.
func (s *SeenAffinity) Known(key string) bool {
	if s == nil || key == "" {
		return false
	}
	h := s.hash(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ids[h]
}

// Observe records that an affinity has just been placed. The hash is appended
// and fsynced before the placement is returned, so a crash after an account saw
// the prefix cannot lose it. A write failure is logged; the in-memory set still
// applies and the next Observe rewrites the set, so a missed hash and any
// partial line are caught up. The failure also writes a dirty marker beside the
// state file, so a process that stops before that rewrite starts degraded
// instead of loading the stale file as healthy.
func (s *SeenAffinity) Observe(key string) {
	if s == nil || key == "" {
		return
	}
	h := s.hash(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	fresh := !s.ids[h]
	if fresh {
		s.ids[h] = true
		s.order = append(s.order, h)
		if len(s.order) > seenCap {
			oldest := s.order[0]
			s.order = s.order[1:]
			delete(s.ids, oldest)
		}
	}
	if s.path == "" {
		return
	}
	// An earlier append failed: write the whole set now so the missed hash is
	// durable and any partial line is replaced instead of extended. The retry
	// runs for a repeat of the same affinity too, not only for a new one.
	if s.dirty {
		if err := s.rewriteLocked(); err != nil {
			log.Printf("session state: rewrite %s: %v", s.path, err)
			s.markDirtyLocked()
		}
		return
	}
	if !fresh {
		return
	}
	rewrote, err := s.appendLocked(seenLine{Hash: h})
	if err != nil {
		log.Printf("session state: append %s: %v", s.path, err)
		s.dirty = true
		s.markDirtyLocked()
		return
	}
	if rewrote {
		return
	}
	s.lines++
	if s.lines > seenCap+seenConvCap {
		if err := s.rewriteLocked(); err != nil {
			log.Printf("session state: compact %s: %v", s.path, err)
			s.dirty = true
			s.markDirtyLocked()
		}
	}
}

// ConversationsUnknown reports whether the loaded file predates the conversation
// set (version 1) or the set could not be written, so the absence of a
// conversation proves nothing this run and every restored conversation stays a
// move.
func (s *SeenAffinity) ConversationsUnknown() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.convsUnknown || s.path == ""
}

// KnownConversation reports whether conversation was placed under key before.
// A conversation the set does not hold has never been placed by this node, even
// when the key (an affinity) is known, so a record rebuilt after a restart may
// first-place it.
func (s *SeenAffinity) KnownConversation(key, conversation string) bool {
	if s == nil || key == "" || conversation == "" {
		return false
	}
	h := s.conversationHash(key, conversation)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.convs[h]
}

// ObserveConversation records that conversation was placed under key. It runs
// beside Observe for the affinity, with the same durability and dirty-marker
// handling.
func (s *SeenAffinity) ObserveConversation(key, conversation string) {
	if s == nil || key == "" || conversation == "" {
		return
	}
	h := s.conversationHash(key, conversation)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.convs == nil {
		s.convs = map[string]bool{}
	}
	fresh := !s.convs[h]
	if fresh {
		s.convs[h] = true
		s.convOrder = append(s.convOrder, h)
		if len(s.convOrder) > seenConvCap {
			oldest := s.convOrder[0]
			s.convOrder = s.convOrder[1:]
			delete(s.convs, oldest)
		}
	}
	if s.path == "" {
		return
	}
	if s.dirty {
		if err := s.rewriteLocked(); err != nil {
			log.Printf("session state: rewrite %s: %v", s.path, err)
			s.markDirtyLocked()
		}
		return
	}
	if !fresh {
		return
	}
	rewrote, err := s.appendLocked(seenLine{Conversation: h})
	if err != nil {
		log.Printf("session state: append %s: %v", s.path, err)
		s.dirty = true
		s.markDirtyLocked()
		return
	}
	if rewrote {
		return
	}
	s.lines++
	if s.lines > seenCap+seenConvCap {
		if err := s.rewriteLocked(); err != nil {
			log.Printf("session state: compact %s: %v", s.path, err)
			s.dirty = true
			s.markDirtyLocked()
		}
	}
}

// hash returns the on-disk form of key, salted so the file names no session.
func (s *SeenAffinity) hash(key string) string {
	sum := sha256.Sum256([]byte("fluffle-seen-affinity\x00" + s.seed + "\x00" + key))
	return hex.EncodeToString(sum[:16])
}

// conversationHash returns the on-disk form of one conversation under a key. The
// conversation domain prefix keeps an affinity hash and a conversation hash from
// ever colliding.
func (s *SeenAffinity) conversationHash(key, conversation string) string {
	sum := sha256.Sum256([]byte("fluffle-seen-conversation\x00" + s.seed + "\x00" + key + "\x00" + conversation))
	return hex.EncodeToString(sum[:16])
}

// appendLocked adds one data line to the file. The caller must hold s.mu. A
// file that was deleted or truncated while the node runs, or whose last line
// lost its newline (an external truncation, or a load-time normalization that
// could not be written), is rewritten in full: an append would leave the file
// headerless or glue two entries onto one line. rewrote reports that the whole
// set was written instead of one line.
func (s *SeenAffinity) appendLocked(line seenLine) (rewrote bool, err error) {
	f, err := os.OpenFile(s.path, os.O_RDWR|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return false, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return false, err
	}
	if info.Size() == 0 {
		_ = f.Close()
		if err := s.rewriteLocked(); err != nil {
			return false, err
		}
		return true, nil
	}
	last := make([]byte, 1)
	if _, err := f.ReadAt(last, info.Size()-1); err != nil {
		_ = f.Close()
		return false, err
	}
	if last[0] != '\n' {
		_ = f.Close()
		if err := s.rewriteLocked(); err != nil {
			return false, err
		}
		return true, nil
	}
	data, err := json.Marshal(line)
	if err != nil {
		_ = f.Close()
		return false, err
	}
	if _, err := f.Write(append(data, '\n')); err != nil {
		_ = f.Close()
		return false, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return false, err
	}
	return false, f.Close()
}

// rewriteLocked replaces the file with the header and the retained entries. It
// writes a temporary file beside the state file and renames it into place, so a
// reader never sees a truncated header. A successful rewrite also removes the
// dirty marker, since the full set is then durable. The caller must hold s.mu.
func (s *SeenAffinity) rewriteLocked() error {
	if s.path == "" {
		return nil
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	fail := func(err error) error {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	bw := bufio.NewWriter(f)
	header, err := json.Marshal(seenHeader{Version: seenVersion, Salt: s.salt})
	if err != nil {
		return fail(err)
	}
	if _, err := bw.Write(append(header, '\n')); err != nil {
		return fail(err)
	}
	for _, h := range s.order {
		line, err := json.Marshal(seenLine{Hash: h})
		if err != nil {
			return fail(err)
		}
		if _, err := bw.Write(append(line, '\n')); err != nil {
			return fail(err)
		}
	}
	for _, h := range s.convOrder {
		line, err := json.Marshal(seenLine{Conversation: h})
		if err != nil {
			return fail(err)
		}
		if _, err := bw.Write(append(line, '\n')); err != nil {
			return fail(err)
		}
	}
	if err := bw.Flush(); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	s.lines = len(s.order) + len(s.convOrder)
	s.dirty = false
	// The full set is durable, so any earlier lost write is now covered. A
	// marker left behind only makes the next start degrade and rewrite once
	// more; it never hides a lost write.
	if err := os.Remove(s.dirtyPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		log.Printf("session state: remove %s: %v; the next start will rewrite once more", s.dirtyPath(), err)
	}
	return nil
}

// seenSaltFingerprint names the node's session_salt in the file header without
// writing the salt itself.
func seenSaltFingerprint(sessionSalt string) string {
	sum := sha256.Sum256([]byte(sessionSalt))
	return hex.EncodeToString(sum[:8])
}

// validSeenHash reports whether h is the fixed-width form this file stores.
func validSeenHash(h string) bool {
	if len(h) != 32 {
		return false
	}
	for i := 0; i < len(h); i++ {
		c := h[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
