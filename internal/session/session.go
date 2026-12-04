// Package session derives the upstream session id for a (session, key) pair.
//
// OpenCode Go routes and caches per x-opencode-session, so the id has to be
// stable for as long as a session stays on one key. Two different keys must get
// two different ids, otherwise the upstream cache would be shared across
// accounts.
package session

import (
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"strings"
)

// Parse turns a canonical UUID string into its 16 bytes.
func Parse(s string) ([16]byte, error) {
	var out [16]byte
	clean := strings.ReplaceAll(strings.TrimSpace(s), "-", "")
	if len(clean) != 32 {
		return out, fmt.Errorf("not a uuid: %q", s)
	}
	b, err := hex.DecodeString(clean)
	if err != nil {
		return out, err
	}
	copy(out[:], b)
	return out, nil
}

// V5 builds a name-based UUID (RFC 4122 version 5) from a namespace and a name.
// It is deterministic: the same inputs always give the same id.
func V5(ns [16]byte, name string) string {
	h := sha1.New()
	h.Write(ns[:])
	h.Write([]byte(name))
	sum := h.Sum(nil)

	var u [16]byte
	copy(u[:], sum[:16])
	u[6] = (u[6] & 0x0f) | 0x50 // version 5
	u[8] = (u[8] & 0x3f) | 0x80 // RFC 4122 variant
	return format(u)
}

// For returns the upstream id of a session on a key.
func For(ns [16]byte, sessionID, keyID string) string {
	return V5(ns, sessionID+":"+keyID)
}

func format(u [16]byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])
}
