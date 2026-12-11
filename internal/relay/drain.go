package relay

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/saltyduckegg/fluffled-go/internal/edge"
)

// hubDrain is guarded by Hub.mu, including admission and completed requests.
type hubDrain struct {
	draining bool
	active   int
	deadline time.Time
	emptyAt  time.Time
}

type drainResponseKey struct{}

// An HTTP/1 connection serves one request at a time. Its handler and its
// post-response state change run on the same server goroutine.
type drainResponse struct {
	pending  bool
	hijacked bool
}

// TrackDrainResponses keeps admitted HTTP/1 requests in flight until net/http
// finishes writing the response or the connection fails. Install it before
// starting the server.
func (h *Hub) TrackDrainResponses(server *http.Server) {
	var connections sync.Map // net.Conn -> *drainResponse
	previousContext, previousState := server.ConnContext, server.ConnState
	server.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		if previousContext != nil {
			ctx = previousContext(ctx, conn)
		}
		response := new(drainResponse)
		connections.Store(conn, response)
		return context.WithValue(ctx, drainResponseKey{}, response)
	}
	server.ConnState = func(conn net.Conn, state http.ConnState) {
		var value any
		switch state {
		case http.StateIdle:
			value, _ = connections.Load(conn)
		case http.StateClosed, http.StateHijacked:
			value, _ = connections.LoadAndDelete(conn)
		}
		if response, ok := value.(*drainResponse); ok {
			response.hijacked = state == http.StateHijacked
			if response.pending {
				response.pending = false
				h.finishInference()
			}
		}
		if previousState != nil {
			previousState(conn, state)
		}
	}
}

func (h *Hub) finishInferenceResponse(r *http.Request) {
	if response, ok := r.Context().Value(drainResponseKey{}).(*drainResponse); ok && !response.hijacked {
		response.pending = true
		return
	}
	h.finishInference()
}

// DrainStatus describes whether this hub can be restarted without cutting a
// request short. A timed-out attempt is visible even if the last request ends
// after its deadline.
type DrainStatus struct {
	State    string     `json:"state"`
	InFlight int        `json:"inFlight"`
	Deadline *time.Time `json:"deadline,omitempty"`
}

// SetDraining changes the legacy drain flag. Enabling it steers new sessions
// away. Disabling it also reopens admission after a quiesce.
func (h *Hub) SetDraining(enabled bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.drain.draining = enabled
	if !enabled {
		h.drain.deadline = time.Time{}
		h.drain.emptyAt = time.Time{}
	}
}

// Draining reports whether new placements should avoid this hub.
func (h *Hub) Draining() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.drain.draining
}

// steeringNewSessions is the legacy soft drain. In quiesce, every request
// still running has passed admission and may finish its placement.
func (h *Hub) steeringNewSessions() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.drain.draining && h.drain.deadline.IsZero()
}

// BeginQuiesce closes admission and starts a bounded wait for the already
// admitted requests. Repeating it preserves the original deadline.
func (h *Hub) BeginQuiesce(timeout time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.drain.deadline.IsZero() {
		return
	}
	now := time.Now()
	h.drain.draining = true
	h.drain.deadline = now.Add(timeout)
	if h.drain.active == 0 {
		h.drain.emptyAt = now
	}
}

// DrainSnapshot returns the state of the current drain attempt.
func (h *Hub) DrainSnapshot() DrainStatus {
	h.mu.Lock()
	defer h.mu.Unlock()
	d := h.drain
	status := DrainStatus{State: "accepting", InFlight: d.active}
	switch {
	case !d.deadline.IsZero():
		status.Deadline = &d.deadline
		switch {
		case !d.emptyAt.IsZero() && !d.emptyAt.After(d.deadline):
			status.State = "ready"
		case !time.Now().Before(d.deadline):
			status.State = "timed_out"
		default:
			status.State = "quiescing"
		}
	case d.draining:
		status.State = "draining"
	}
	return status
}

// ServeHTTP handles the hub's local inference endpoint. Status and management
// endpoints are attached to separate mux routes.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/healthz" {
		if !h.admitInference(w, false) {
			return
		}
		defer h.finishInferenceResponse(r)
	}
	h.edge.ServeHTTP(w, r)
}

func (h *Hub) admitInference(w http.ResponseWriter, relayed bool) bool {
	h.mu.Lock()
	blocked := !h.drain.deadline.IsZero()
	if !blocked {
		h.drain.active++
	}
	h.mu.Unlock()
	if !blocked {
		return true
	}
	w.Header().Set("Retry-After", "30")
	if relayed {
		w.Header().Set(edge.HeaderNotServed, "1")
	}
	http.Error(w, "hub is quiescing", http.StatusServiceUnavailable)
	return false
}

func (h *Hub) finishInference() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.drain.active--
	if h.drain.active == 0 && !h.drain.deadline.IsZero() {
		h.drain.emptyAt = time.Now()
	}
}
