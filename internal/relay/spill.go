package relay

import (
	"bytes"
	"log"
	"net/http"

	"github.com/lizz/Trinitydeepseek1017/internal/edge"
	"github.com/lizz/Trinitydeepseek1017/internal/tunnel"
)

// Spiller hands a request to the hub when this node is out of headroom.
type Spiller struct {
	tr         *http.Transport
	spillBelow float64
	headroom   func() (float64, bool)
}

func NewSpiller(sess *tunnel.Session, spillBelow float64, headroom func() (float64, bool)) *Spiller {
	return &Spiller{tr: sess.Transport(), spillBelow: spillBelow, headroom: headroom}
}

// ShouldSpill reports whether local headroom has dropped under the threshold.
// It returns false while the allowance is still unknown, so a node never spills
// before it has measured anything.
func (s *Spiller) ShouldSpill() bool {
	hr, ok := s.headroom()
	return ok && hr < s.spillBelow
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
