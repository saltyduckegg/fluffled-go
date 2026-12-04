package relay

import (
	"bytes"
	"log"
	"net/http"
	"sync"

	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
)

// Spiller hands a request to the hub when this node is out of headroom.
//
// Once a session has spilled it stays spilled, because moving it back would
// throw away the prompt cache on the hub node. It only comes home at a cold
// point: the context has collapsed (a compaction), which invalidates that cache
// anyway, and the local key has plenty of room again.
type Spiller struct {
	tr         *http.Transport
	spillBelow float64
	headroom   func() (float64, bool)

	mu         sync.Mutex
	spilled    map[string]bool
	lastTokens map[string]int
}

func NewSpiller(sess *tunnel.Session, spillBelow float64, headroom func() (float64, bool)) *Spiller {
	return &Spiller{
		tr:         sess.Transport(),
		spillBelow: spillBelow,
		headroom:   headroom,
		spilled:    map[string]bool{},
		lastTokens: map[string]int{},
	}
}

// ShouldSpill reports whether this request should go to the hub.
func (s *Spiller) ShouldSpill(session string, ctxTokens int) bool {
	if session == "" {
		session = "-"
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	prev := s.lastTokens[session]
	s.lastTokens[session] = ctxTokens
	cold := prev > 0 && ctxTokens < prev/2

	hr, known := s.headroom()
	live := known && hr >= s.spillBelow

	if s.spilled[session] {
		if cold && live && hr > 0.5 {
			s.spilled[session] = false
			log.Printf("spill: session %s is cold, coming home", short(session))
			return false
		}
		return true
	}

	if !known {
		return false
	}
	if hr < s.spillBelow {
		s.spilled[session] = true
		log.Printf("spill: session %s leaves home (headroom %.2f)", short(session), hr)
		return true
	}
	return false
}

// Spill sends the request to the hub and streams the answer back.
func (s *Spiller) Spill(w http.ResponseWriter, r *http.Request, body []byte) bool {
	req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://hub"+r.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return true
	}
	copyHeader(req.Header, r.Header)
	req.Header.Set(edge.HeaderRelay, "1")
	req.Header.Del(edge.HeaderForwarded)
	req.Header.Del("Authorization")

	resp, err := s.tr.RoundTrip(req)
	if err != nil {
		log.Printf("spill: hub unreachable: %v", err)
		http.Error(w, "hub unreachable", http.StatusBadGateway)
		return true
	}

	log.Printf("spill: hub answered %d", resp.StatusCode)
	writeResponse(w, resp)
	return true
}

func short(s string) string {
	if len(s) <= 8 {
		return s
	}
	return s[:8]
}
