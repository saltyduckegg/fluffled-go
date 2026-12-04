package session

import (
	"encoding/hex"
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

func TestDeriveIsStable(t *testing.T) {
	salt := testSalt(t)
	a := Derive(salt, "sess-1", "node-1")
	b := Derive(salt, "sess-1", "node-1")
	if a != b {
		t.Fatalf("not deterministic: %s != %s", a, b)
	}
	if len(a) != 36 {
		t.Fatalf("not a uuid: %q", a)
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

func TestDeriveLooksLikeV4(t *testing.T) {
	id := Derive(testSalt(t), "sess-1", "node-1")
	if id[14] != '4' {
		t.Fatalf("version nibble is %q, want 4: %s", id[14], id)
	}
}

func TestParseSaltRejectsShort(t *testing.T) {
	if _, err := ParseSalt("0011"); err == nil {
		t.Fatal("accepted a salt that is too short")
	}
}
