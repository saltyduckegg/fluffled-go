// Package status serves a local read-only view of a node's allowance.
package status

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/meter"
)

// Store holds the most recent snapshot and the last error, if any.
type Store struct {
	mu      sync.RWMutex
	snap    meter.Snapshot
	ok      bool
	lastErr string
}

func (s *Store) Set(snap meter.Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.snap, s.ok, s.lastErr = snap, true, ""
}

func (s *Store) Fail(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.lastErr = err.Error()
	}
}

func (s *Store) Get() (meter.Snapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap, s.ok
}

type view struct {
	Key       string         `json:"key"`
	OK        bool           `json:"ok"`
	Error     string         `json:"error,omitempty"`
	Headroom  float64        `json:"headroom"`
	Binding   string         `json:"binding"`
	AgeSecond int64          `json:"ageSeconds"`
	Windows   meter.Snapshot `json:"windows"`
}

// Handler returns the status endpoint.
func Handler(keyID string, st *Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		snap, ok := st.Get()
		v := view{Key: keyID, OK: ok}
		if ok {
			v.Headroom = snap.Headroom()
			v.Binding = snap.Binding()
			v.AgeSecond = int64(time.Since(snap.FetchedAt).Seconds())
			v.Windows = snap
		}
		if !ok {
			st.mu.RLock()
			v.Error = st.lastErr
			st.mu.RUnlock()
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
}
