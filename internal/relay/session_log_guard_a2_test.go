package relay

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/edge"
	"github.com/saltyduckegg/fluffled-go/internal/health"
)

// The answered line names the affinity and, for a subagent, the conversation.
// Without this assertion a call site that dropped the conversation still passes.
func TestAnsweredLineCarriesTheConversation(t *testing.T) {
	buf := captureLog(t)
	link := &HubLink{ID: "hub-a", Healthy: true, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{edge.HeaderServedBy: []string{"node-c"}},
			Body:       io.NopCloser(strings.NewReader("ok")),
		}, nil
	})}
	r := NewNodeRouter("laptop", []*HubLink{link}, 0.90, health.DefaultPolicy(), nil)
	r.SessionHeader = "X-Opencode-Session"
	const affinity = "ses_parent_0011223344"
	const child = "ses_child_9988776655"
	r.sessions[affinity] = &sessionRecord{OwnerHub: "hub-a", HomeHub: "hub-a", Boot: r.boot, Epoch: 1}

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("X-Opencode-Session", affinity)
	req.Header.Set("X-Opencode-Session-Id", child)
	if !r.Forward(httptest.NewRecorder(), req, []byte(`{}`), "hub-a") {
		t.Fatal("Forward did not handle the request")
	}
	want := "router: session=" + affinity + " conversation=" + child + " laptop -> hub-a -> node-c answered 200"
	if !strings.Contains(buf.String(), want) {
		t.Fatalf("log = %q; want %q", buf.String(), want)
	}
}
