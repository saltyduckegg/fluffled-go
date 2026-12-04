package edge

import (
	"encoding/hex"
	"testing"

	"github.com/lizz/Trinitydeepseek1017/internal/config"
)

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
