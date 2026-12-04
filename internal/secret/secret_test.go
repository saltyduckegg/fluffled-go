package secret

import (
	"errors"
	"strings"
	"testing"
)

func TestRoundTrip(t *testing.T) {
	blob, err := Encrypt("oc_sk_test_key\n", "correct horse battery staple")
	if err != nil {
		t.Fatal(err)
	}
	if !Encrypted(blob) {
		t.Fatal("blob is not marked encrypted")
	}
	if strings.Contains(string(blob), "oc_sk_test_key") {
		t.Fatal("plaintext leaked into the blob")
	}
	got, err := Decrypt(blob, "correct horse battery staple")
	if err != nil {
		t.Fatal(err)
	}
	if got != "oc_sk_test_key\n" {
		t.Fatalf("round trip = %q", got)
	}
}

func TestWrongPassphrase(t *testing.T) {
	blob, err := Encrypt("k", "one")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Decrypt(blob, "two"); !errors.Is(err, ErrPassphrase) {
		t.Fatalf("err = %v, want ErrPassphrase", err)
	}
}

func TestTamperedBlob(t *testing.T) {
	blob, err := Encrypt("k", "p")
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte near the end, inside the sealed data.
	blob[len(blob)-3] ^= 0x01
	if _, err := Decrypt(blob, "p"); err == nil {
		t.Fatal("tampered blob opened")
	}
}

func TestPlainIsNotEncrypted(t *testing.T) {
	if Encrypted([]byte("oc_sk_plain\n")) {
		t.Fatal("plain key detected as encrypted")
	}
	if Encrypted([]byte("trinity-key-v2\n{}")) {
		t.Fatal("unknown magic detected as encrypted")
	}
}
