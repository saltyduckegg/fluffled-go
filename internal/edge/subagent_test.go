package edge

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/saltyduckegg/fluffled-go/internal/config"
)

func TestSubagentDetection(t *testing.T) {
	cases := []struct {
		name   string
		header http.Header
		want   bool
	}{
		{"main", http.Header{"X-Opencode-Session-Id": []string{"ses_main"}}, false},
		{"same parent", http.Header{
			"X-Opencode-Session-Id":        []string{"ses_main"},
			"X-Opencode-Parent-Session-Id": []string{"ses_main"},
		}, false},
		{"child", http.Header{
			"X-Opencode-Session-Id":        []string{"ses_child"},
			"X-Opencode-Parent-Session-Id": []string{"ses_main"},
		}, true},
		{"legacy parent header", http.Header{
			"X-Opencode-Session-Id": []string{"ses_child"},
			"X-Parent-Session-Id":   []string{"ses_main"},
		}, true},
		{"no true session id", http.Header{
			"X-Opencode-Parent-Session-Id": []string{"ses_main"},
		}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := Subagent(c.header); got != c.want {
				t.Fatalf("Subagent = %v; want %v", got, c.want)
			}
		})
	}
}

func TestSubagentFlagReachesTheRouter(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer up.Close()

	fwd := &recordingFwd{}
	e, err := New(&config.Config{
		KeyID:       "n",
		Provider:    config.Provider{BaseURL: up.URL, SessionHeader: "X-Opencode-Session"},
		SessionSalt: testSalt,
	}, "k")
	if err != nil {
		t.Fatal(err)
	}
	e.Fwd = fwd

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("X-Opencode-Session", "ses_parent")
	req.Header.Set("X-Opencode-Session-Id", "ses_child")
	req.Header.Set("X-Opencode-Parent-Session-Id", "ses_parent")
	e.ServeHTTP(httptest.NewRecorder(), req)

	if fwd.affinity != "ses_parent" {
		t.Fatalf("affinity = %q; want ses_parent", fwd.affinity)
	}
	if fwd.conversation != "ses_child" {
		t.Fatalf("conversation = %q; want ses_child", fwd.conversation)
	}
	if !fwd.subagent {
		t.Fatal("the router did not see the subagent flag")
	}
}
