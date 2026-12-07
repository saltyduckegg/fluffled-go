// Package session derives the upstream session id for forwarded traffic.
//
// The node that owns a session's cache keeps the session id the client sent. A
// session that is relayed to another node is given an id derived for that key,
// so two accounts never see the same session id and cannot be linked by it.
//
// The derived id is an HMAC-SHA256 of (session, key) under a per-node salt,
// rendered in the same shape as an id a real OpenCode client creates:
//
//	ses_ + 12 lowercase hex characters + 14 base62 characters
//
// OpenCode's identifier is 26 characters: the first 12 encode a descending
// timestamp in hex, the last 14 are random bytes mapped onto [0-9A-Za-z]. The
// hex part here is derived from the HMAC rather than the clock so the id stays
// stable for a given salt, key and session; it is still a plain session id to
// the upstream, and reveals nothing about the original.
package session

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

// Session id shape. Kept in step with OpenCode's packages/schema identifier:
// 26 characters after the "ses_" prefix, a 12-character hex time part and a
// 14-character base62 random part.
const (
	Prefix       = "ses_"
	idLength     = 26
	hexLength    = 12
	randomLength = idLength - hexLength
	alphabet     = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	hexDigits    = "0123456789abcdef"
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
	if sessionID == "" {
		return ""
	}
	mac := hmac.New(sha256.New, salt)
	mac.Write([]byte(sessionID))
	mac.Write([]byte{0})
	mac.Write([]byte(keyID))
	sum := mac.Sum(nil)

	var b strings.Builder
	b.Grow(len(Prefix) + idLength)
	b.WriteString(Prefix)

	// The hex part is a stable stand-in for the descending timestamp a real
	// client encodes there: same length and alphabet, no clock involved.
	for _, v := range sum[:hexLength/2] {
		b.WriteByte(hexDigits[v>>4])
		b.WriteByte(hexDigits[v&0x0f])
	}
	// The tail is the base62 part a real client fills with random bytes.
	for _, v := range sum[hexLength/2 : hexLength/2+randomLength] {
		b.WriteByte(alphabet[int(v)%len(alphabet)])
	}
	return b.String()
}
