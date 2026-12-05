// Package session derives the upstream session id for forwarded traffic.
//
// The node that owns a session's cache keeps the session id the client sent. A
// session that is relayed to another node is given an id derived for that key,
// so two accounts never see the same session id and cannot be linked by it.
//
// The derived id is an HMAC-SHA256 of (session, key) under a per-node salt,
// rendered as a plain version-4 UUID. It is stable for a given salt, key and
// session, and reveals nothing about the original.
package session

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// ParseSalt decodes the hex salt from configuration.
func ParseSalt(s string) ([]byte, error) {
	b, err := hex.DecodeString(strings.TrimSpace(s))
	if err != nil {
		return nil, fmt.Errorf("session_salt is not hex: %w", err)
	}
	if len(b) < 16 {
		return nil, fmt.Errorf("session_salt must be at least 16 bytes, got %d", len(b))
	}
	return b, nil
}

// Derive returns the upstream id for a session relayed to this key.
func Derive(salt []byte, sessionID, keyID string) string {
	mac := hmac.New(sha256.New, salt)
	mac.Write([]byte(sessionID))
	mac.Write([]byte{0})
	mac.Write([]byte(keyID))
	sum := mac.Sum(nil)

	var u [16]byte
	copy(u[:], sum[:16])
	u[6] = (u[6] & 0x0f) | 0x40 // version 4: indistinguishable from a random id
	u[8] = (u[8] & 0x3f) | 0x80 // RFC 4122 variant
	return format(u)
}

func format(u [16]byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])
}
