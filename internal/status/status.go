// Package status serves a local read-only view of a node's allowance.
package status

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/lizz/Trinitydeepseek1017/internal/meter"
)

// Spend is what this process has counted since it started, from the per-request
// usage objects. It complements the polled snapshot with second-level detail.
type Spend struct {
	Requests  int     `json:"requests"`
	Allowance float64 `json:"allowance"`
	ListCost  float64 `json:"listCost"`
	Input     int     `json:"input"`
	Output    int     `json:"output"`
	Reasoning int     `json:"reasoning"`
	CacheRead int     `json:"cacheRead"`
	LastAt    string  `json:"lastAt"`
}

// Store holds the latest polled snapshot, the running spend and the last error.
type Store struct {
	mu      sync.RWMutex
	snap    meter.Snapshot
	ok      bool
	lastErr string
	spend   Spend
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

// AddReport folds one request's usage into the running spend.
func (s *Store) AddReport(r meter.Report) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.spend.Requests++
	s.spend.Allowance += r.Allowance
	s.spend.ListCost += r.ListCost
	s.spend.Input += r.Input
	s.spend.Output += r.Output
	s.spend.Reasoning += r.Reasoning
	s.spend.CacheRead += r.CacheRead
	s.spend.LastAt = time.Now().Format(time.RFC3339)
}

type view struct {
	Key       string         `json:"key"`
	OK        bool           `json:"ok"`
	Error     string         `json:"error,omitempty"`
	Headroom  float64        `json:"headroom"`
	Binding   string         `json:"binding"`
	AgeSecond int64          `json:"ageSeconds"`
	Windows   meter.Snapshot `json:"windows"`
	Spend     Spend          `json:"spend"`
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

		st.mu.RLock()
		v.Error = st.lastErr
		v.Spend = st.spend
		st.mu.RUnlock()

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
}
