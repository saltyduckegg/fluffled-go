package edge

import (
	"context"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lizz/Trinitydeepseek1017/internal/config"
)

const testSalt = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"

type recordingFwd struct {
	moved  bool
	called bool
	header string
}

func (f *recordingFwd) Target(string, int) (string, bool)       { return "hub", f.moved }
func (f *recordingFwd) Failover(context.Context, string) string { return "" }
func (f *recordingFwd) Forward(w http.ResponseWriter, r *http.Request, body []byte, peer string) bool {
	f.called = true
	f.header = r.Header.Get(HeaderMoved)
	w.WriteHeader(http.StatusOK)
	return true
}

func TestMoveIsMarkedForTheHub(t *testing.T) {
	for _, moved := range []bool{false, true} {
		fwd := &recordingFwd{moved: moved}
		e, err := New(&config.Config{
			KeyID:       "node-1",
			Upstream:    "http://127.0.0.1:1",
			PathPrefix:  "/v1",
			SessionSalt: testSalt,
		}, "k")
		if err != nil {
			t.Fatal(err)
		}
		e.Fwd = fwd

		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("X-Opencode-Session", "sess-1")
		e.ServeHTTP(httptest.NewRecorder(), req)

		if !fwd.called {
			t.Fatalf("moved=%v: request was not forwarded", moved)
		}
		want := ""
		if moved {
			want = "1"
		}
		if fwd.header != want {
			t.Fatalf("moved=%v: header %q, want %q", moved, fwd.header, want)
		}
	}
}

func newTestEdge(t *testing.T, keyID string) *Edge {
	t.Helper()
	salt, err := hex.DecodeString("00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	return &Edge{cfg: &config.Config{KeyID: keyID}, salt: salt}
}

func TestLocalSessionIsUnchanged(t *testing.T) {
	e := newTestEdge(t, "node-1")
	if got := e.upstreamSession("sess-abc", false); got != "sess-abc" {
		t.Fatalf("local session changed: %q", got)
	}
}

func TestRelayedSessionIsDerived(t *testing.T) {
	e := newTestEdge(t, "node-1")
	got := e.upstreamSession("sess-abc", true)
	if got == "sess-abc" {
		t.Fatal("relayed session was not re-identified")
	}
	if len(got) != 36 {
		t.Fatalf("derived id is not a uuid: %q", got)
	}
	if again := e.upstreamSession("sess-abc", true); again != got {
		t.Fatalf("not stable: %q != %q", again, got)
	}
}

func TestRelayedSessionDependsOnKey(t *testing.T) {
	a := newTestEdge(t, "node-1").upstreamSession("sess-abc", true)
	b := newTestEdge(t, "node-2").upstreamSession("sess-abc", true)
	if a == b {
		t.Fatal("two keys derive the same id")
	}
}

func TestEmptySessionStaysEmpty(t *testing.T) {
	e := newTestEdge(t, "node-1")
	if got := e.upstreamSession("", true); got != "" {
		t.Fatalf("empty session became %q", got)
	}
}
