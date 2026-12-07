package session

import (
	"encoding/hex"
	"regexp"
	"testing"
)

func testSalt(t *testing.T) []byte {
	t.Helper()
	b, err := hex.DecodeString("00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// A derived id has the shape a real OpenCode client creates: ses_ plus 12
// lowercase hex characters and 14 base62 characters, 30 bytes in all.
var sessionIDShape = regexp.MustCompile(`^ses_[0-9a-f]{12}[0-9A-Za-z]{14}$`)

func TestDeriveIsStable(t *testing.T) {
	salt := testSalt(t)
	a := Derive(salt, "sess-1", "node-1")
	b := Derive(salt, "sess-1", "node-1")
	if a != b {
		t.Fatalf("not deterministic: %s != %s", a, b)
	}
	if !sessionIDShape.MatchString(a) {
		t.Fatalf("not an OpenCode-shaped id: %q", a)
	}
	if len(a) != 30 {
		t.Fatalf("id length = %d, want 30: %q", len(a), a)
	}
}

func TestDeriveSeparatesKeys(t *testing.T) {
	salt := testSalt(t)
	if Derive(salt, "sess-1", "node-1") == Derive(salt, "sess-1", "node-2") {
		t.Fatal("two keys share an id")
	}
}

func TestDeriveSeparatesSessions(t *testing.T) {
	salt := testSalt(t)
	if Derive(salt, "sess-1", "node-1") == Derive(salt, "sess-2", "node-1") {
		t.Fatal("two sessions share an id")
	}
}

func TestDeriveDependsOnSalt(t *testing.T) {
	salt := testSalt(t)
	other, _ := hex.DecodeString("ffeeddccbbaa99887766554433221100ffeeddccbbaa99887766554433221100")
	if Derive(salt, "sess-1", "node-1") == Derive(other, "sess-1", "node-1") {
		t.Fatal("the salt is not used")
	}
}

func TestDeriveEmptyStaysEmpty(t *testing.T) {
	if got := Derive(testSalt(t), "", "node-1"); got != "" {
		t.Fatalf("empty session became %q", got)
	}
}

func TestParseSaltRejectsShort(t *testing.T) {
	if _, err := ParseSalt("0011"); err == nil {
		t.Fatal("accepted a salt that is too short")
	}
}
