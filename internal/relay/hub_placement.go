package relay

import (
	"bufio"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sync"
)

const (
	hubPlacementCap      = 2 * affinityCap
	hubPlacementMaxBytes = 8 << 20
	hubPlacementVersion  = 1
)

type placementJournalHeader struct {
	Version int    `json:"v"`
	Scope   string `json:"scope"`
}

type placementJournalRow struct {
	Conversation string `json:"conversation"`
	Account      string `json:"account,omitempty"`
	Route        string `json:"route,omitempty"`
	Delete       bool   `json:"delete,omitempty"`
}

type placementJournalEntry struct {
	account  string
	route    string
	revision uint64
}

// HubPlacementJournal records which account could have received a conversation.
// An empty account on a retained row means only a summarized request may proceed.
// The journal stores HMACs, never session ids, key ids or conversation payloads.
type HubPlacementJournal struct {
	mu       sync.Mutex
	path     string
	seed     string
	file     os.FileInfo
	head     hash.Hash
	size     int64
	rows     int
	limit    int
	order    []string
	entries  map[string]placementJournalEntry
	revision uint64
	err      error
}

// OpenHubPlacementJournal opens one hub's state. An unhealthy journal is kept
// installed so a damaged or unavailable file cannot silently reenable raw placement.
func OpenHubPlacementJournal(path, hubID, salt string) *HubPlacementJournal {
	return openHubPlacementJournal(path, hubID, salt, hubPlacementCap)
}

func openHubPlacementJournal(path, hubID, salt string, limit int) *HubPlacementJournal {
	j := &HubPlacementJournal{
		path: path, seed: salt + "\x00" + hubID, limit: limit,
		entries: make(map[string]placementJournalEntry),
	}
	if err := j.open(); err != nil {
		j.fail(err)
	}
	return j
}

func (j *HubPlacementJournal) digest(domain, value string) string {
	hash := hmac.New(sha256.New, []byte(j.seed))
	_, _ = io.WriteString(hash, domain+"\x00"+value)
	return hex.EncodeToString(hash.Sum(nil))
}

func (j *HubPlacementJournal) account(id, fingerprint string, provider ...string) string {
	prov := ""
	if len(provider) > 0 {
		prov = provider[0]
	}
	if !validPlacementDigest(fingerprint) {
		if id == "" {
			return ""
		}
		// The peer announced no account fingerprint (a build before placement
		// evidence). Name the route instead: the same peer on the same route is
		// provable, and a peer that starts announcing a fingerprint gets a
		// different digest, so its first turn after the upgrade is summarized.
		if prov != "" {
			return j.digest("account-unverified", id+"/"+prov)
		}
		return j.digest("account-unverified", id)
	}
	if prov != "" {
		return j.digest("account", id+"/"+prov+"\x00"+fingerprint)
	}
	return j.digest("account", id+"\x00"+fingerprint)
}

func (j *HubPlacementJournal) header() placementJournalHeader {
	return placementJournalHeader{Version: hubPlacementVersion, Scope: j.digest("journal", "")}
}

func (j *HubPlacementJournal) newHead() hash.Hash {
	head := hmac.New(sha256.New, []byte(j.seed))
	_, _ = io.WriteString(head, "placement journal head\x00")
	return head
}

func validPlacementDigest(s string) bool {
	_, err := hex.DecodeString(s)
	return len(s) == 2*sha256.Size && err == nil
}

func (j *HubPlacementJournal) open() error {
	f, err := os.Open(j.path)
	if errors.Is(err, os.ErrNotExist) {
		marker, err := os.OpenFile(j.path+".enabled", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return fmt.Errorf("initialize placement marker: %w", err)
		}
		if err := syncClose(marker); err != nil {
			return err
		}
		return j.rewrite()
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := os.Stat(j.path + ".enabled"); err != nil {
		return fmt.Errorf("read placement marker: %w", err)
	}
	fi, err := f.Stat()
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() || fi.Size() < 1 || fi.Size() > hubPlacementMaxBytes {
		return errors.New("placement journal has an invalid file size or type")
	}
	var last [1]byte
	if _, err := f.ReadAt(last[:], fi.Size()-1); err != nil || last[0] != '\n' {
		return errors.New("placement journal has an incomplete final record")
	}
	head := j.newHead()
	s := bufio.NewScanner(io.TeeReader(io.LimitReader(f, hubPlacementMaxBytes+1), head))
	s.Buffer(make([]byte, 512), 512)
	var header placementJournalHeader
	if !s.Scan() || json.Unmarshal(s.Bytes(), &header) != nil || header != j.header() {
		return errors.New("invalid placement journal header or scope")
	}
	for s.Scan() {
		var row placementJournalRow
		if json.Unmarshal(s.Bytes(), &row) != nil || !validPlacementDigest(row.Conversation) ||
			(row.Account == "") != (row.Route == "") ||
			(row.Account != "" && (!validPlacementDigest(row.Account) || !validPlacementDigest(row.Route))) ||
			(row.Delete && row.Account != "") {
			return errors.New("invalid placement journal row")
		}
		j.apply(row)
		j.rows++
	}
	if err := s.Err(); err != nil {
		return err
	}
	if err := j.verifyHead(head); err != nil {
		return err
	}
	j.file, j.size, j.head = fi, fi.Size(), head
	return nil
}

func (j *HubPlacementJournal) verifyHead(head hash.Hash) error {
	f, err := os.Open(j.path + ".head")
	if err != nil {
		return fmt.Errorf("open placement journal head: %w", err)
	}
	defer f.Close()
	stored, err := io.ReadAll(io.LimitReader(f, int64(head.Size()+1)))
	if err != nil {
		return err
	}
	if !hmac.Equal(stored, head.Sum(nil)) {
		return errors.New("placement journal does not match its committed head")
	}
	return nil
}

func (j *HubPlacementJournal) commitHead(head hash.Hash) error {
	f, err := os.CreateTemp(filepath.Dir(j.path), ".hub-placement-head-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, writeErr := f.Write(head.Sum(nil))
	if err := errors.Join(writeErr, syncClose(f)); err != nil {
		return err
	}
	return os.Rename(f.Name(), j.path+".head")
}

func syncClose(f *os.File) error {
	return errors.Join(f.Sync(), f.Close())
}

func (j *HubPlacementJournal) apply(row placementJournalRow) {
	if row.Delete {
		delete(j.entries, row.Conversation)
		for i, id := range j.order {
			if id == row.Conversation {
				j.order = append(j.order[:i], j.order[i+1:]...)
				break
			}
		}
		return
	}
	j.revision++
	if _, found := j.entries[row.Conversation]; !found {
		if len(j.order) == j.limit {
			delete(j.entries, j.order[0])
			j.order = j.order[1:]
		}
		j.order = append(j.order, row.Conversation)
	}
	j.entries[row.Conversation] = placementJournalEntry{account: row.Account, route: row.Route, revision: j.revision}
}

func (j *HubPlacementJournal) rewrite() error {
	f, err := os.CreateTemp(filepath.Dir(j.path), ".hub-placement-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	head := j.newHead()
	enc := json.NewEncoder(io.MultiWriter(f, head))
	err = enc.Encode(j.header())
	for _, id := range j.order {
		if err != nil {
			break
		}
		entry := j.entries[id]
		err = enc.Encode(placementJournalRow{Conversation: id, Account: entry.account, Route: entry.route})
	}
	if closeErr := syncClose(f); err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	if err := os.Rename(f.Name(), j.path); err != nil {
		return err
	}
	if err := j.commitHead(head); err != nil {
		return err
	}
	fi, err := os.Stat(j.path)
	if err != nil {
		return err
	}
	j.file, j.size, j.rows, j.head = fi, fi.Size(), len(j.order), head
	return nil
}

func (j *HubPlacementJournal) append(row placementJournalRow) error {
	if err := j.checkMarkers(); err != nil {
		return err
	}
	f, err := os.OpenFile(j.path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	fi, err := f.Stat()
	if err != nil || !j.matchesFile(fi) {
		_ = f.Close()
		return errors.New("placement journal changed outside the hub")
	}
	data, err := json.Marshal(row)
	if err != nil {
		_ = f.Close()
		return err
	}
	data = append(data, '\n')
	n, writeErr := f.Write(data)
	if err := errors.Join(writeErr, syncClose(f)); err != nil {
		return err
	}
	j.size += int64(n)
	j.rows++
	j.apply(row)
	if j.rows > 2*j.limit {
		return j.rewrite()
	}
	_, _ = j.head.Write(data)
	return j.commitHead(j.head)
}

func (j *HubPlacementJournal) matchesFile(info os.FileInfo) bool {
	return os.SameFile(j.file, info) && info.Size() == j.size
}

func (j *HubPlacementJournal) checkExistingFile() error {
	if err := j.checkMarkers(); err != nil {
		return err
	}
	info, err := os.Stat(j.path)
	if err != nil {
		return err
	}
	if !j.matchesFile(info) {
		return errors.New("placement journal changed outside the hub")
	}
	return nil
}

func (j *HubPlacementJournal) checkMarkers() error {
	if _, err := os.Stat(j.path + ".enabled"); err != nil {
		return err
	}
	return j.verifyHead(j.head)
}

func (j *HubPlacementJournal) fail(err error) {
	j.err = err
	log.Printf("hub placement state unavailable: %v", err)
}

func (j *HubPlacementJournal) healthy() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.err == nil
}

func (j *HubPlacementJournal) lookup(key string) (placementJournalEntry, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	rec, found := j.entries[j.digest("conversation", key)]
	return rec, found
}

// Snapshot reports the journal's health and bounded record count for status.
func (j *HubPlacementJournal) Snapshot() (entries, capacity int, healthy bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.entries), j.limit, j.err == nil
}

var (
	errPlacementState = errors.New("hub placement state unavailable")
	errPlacementMove  = errors.New("conversation must be summarized before placement")
)

// reserve persists possible exposure before dispatch. Other attempts can only
// reuse the same authenticated account, explicitly ask for a summarized move,
// or declare a direct (rate-limit) switch that keeps the conversation's current
// representation. For a proven pre-dispatch refusal the caller may undo this
// attempt's reservation.
func (j *HubPlacementJournal) reserve(key, target, fingerprint string, moved, first, direct bool, provider ...string) (func(), error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil || key == "" {
		return nil, errPlacementState
	}
	prov := ""
	if len(provider) > 0 {
		prov = provider[0]
	}
	id := j.digest("conversation", key)
	old, found := j.entries[id]
	account := j.account(target, fingerprint, prov)
	// A row with no account is no evidence: it was written for a peer that
	// announced no account fingerprint. The attempt names the account now, and
	// the append below rewrites the row, so it is not a change to refuse.
	if !moved && !direct && ((!found && !first) || (found && old.account != "" && (account == "" || old.account != account))) {
		return nil, errPlacementMove
	}
	if moved {
		account = ""
	}
	route := ""
	if account != "" {
		route = j.digest("route", target)
	}
	if found && old.account == account {
		if err := j.checkExistingFile(); err != nil {
			j.fail(err)
			return nil, errPlacementState
		}
		j.revision++
		old.revision = j.revision
		j.entries[id] = old
		return func() {}, nil
	}
	if err := j.append(placementJournalRow{Conversation: id, Account: account, Route: route}); err != nil {
		j.fail(err)
		return nil, errPlacementState
	}
	revision := j.entries[id].revision
	return func() {
		j.mu.Lock()
		defer j.mu.Unlock()
		if j.err != nil || j.entries[id].revision != revision {
			return
		}
		if err := j.append(placementJournalRow{Conversation: id, Account: old.account, Route: old.route, Delete: !found}); err != nil {
			j.fail(err)
		}
	}, nil
}

type firstPlacementContext struct{}

// restoredAccount returns a recorded route only while the current credential
// on that route matches what was recorded. A reconnect replaces the link and
// its identity together.
func (h *Hub) restoredAccount(entry placementJournalEntry) (string, bool) {
	if entry.account == "" {
		return "", false
	}
	j := h.PlacementJournal
	self := h.SelfID()
	if entry.route == j.digest("route", self) {
		return self, entry.account == j.account(self, h.edge.AccountFingerprint())
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, l := range h.links {
		if entry.route == j.digest("route", id) {
			return id, entry.account == j.account(id, l.accountFP)
		}
	}
	return "", false
}

// restoredPlacementAccount resolves a journal account digest for both legacy
// node-level accounts and provider accounts (node + provider).
func (h *Hub) restoredPlacementAccount(ctx context.Context, entry placementJournalEntry) (string, bool) {
	if account, same := h.restoredAccount(entry); same {
		return account, true
	}
	j := h.PlacementJournal
	if j == nil || entry.account == "" {
		return "", false
	}
	self := h.SelfID()
	if entry.route == j.digest("route", self) {
		if e, ok := h.entryOf(ctx, ""); ok && h.edge != nil {
			fp := h.edge.AccountFingerprint()
			for _, acct := range h.accountsForEntry("", e, h.now()) {
				if acct.Provider == "" {
					continue
				}
				if entry.account == j.account(self, fp, acct.Provider) {
					return acct.AccountID, true
				}
			}
		}
	}
	h.mu.Lock()
	type fpLink struct {
		id  string
		fp  string
		tr  http.RoundTripper
		hub bool
	}
	links := make([]fpLink, 0, len(h.links))
	for id, l := range h.links {
		if l != nil {
			links = append(links, fpLink{id: id, fp: l.accountFP})
		}
	}
	h.mu.Unlock()
	for _, l := range links {
		if entry.route != j.digest("route", l.id) {
			continue
		}
		e, ok := h.entryOf(ctx, l.id)
		if !ok {
			continue
		}
		for _, acct := range h.accountsForEntry(l.id, e, h.now()) {
			if acct.Provider == "" {
				continue
			}
			if entry.account == j.account(l.id, l.fp, acct.Provider) {
				return acct.AccountID, true
			}
		}
	}
	return "", false
}

func (h *Hub) reservePlacement(w http.ResponseWriter, ctx context.Context, session, conversation, target, provider, fingerprint string, moved, direct bool) (func(), bool) {
	if ctx.Err() != nil {
		return nil, false
	}
	if h.PlacementJournal == nil {
		return func() {}, true
	}
	first, _ := ctx.Value(firstPlacementContext{}).(bool)
	undo, err := h.PlacementJournal.reserve(movedKey(session, conversation), target, fingerprint, moved, first, direct, provider)
	switch {
	case errors.Is(err, errPlacementMove):
		refuseMoved(w, "hub placement changed; retry the conversation")
	case err != nil:
		refuseMoved(w, "hub placement state unavailable")
	}
	return undo, err == nil
}
